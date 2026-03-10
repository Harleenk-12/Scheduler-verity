import json
import logging
import os
import re
import sys

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import threading
import time
from typing import Dict

from ai_service_common_utils.aidf_service_proxies.update_aiservice_status import (
    GlobalHelper,
    update_ai_service_status,
)
from ai_service_common_utils.execution_logger import get_execution_logger
from ai_service_common_utils.execution_logger.utils import transform_keys_payload
from flask import Flask, Response, request

from src.config_service.config_runner import quick_fetch
from src.constants import AppConfig
from src.environment import Config
from src.Log_Ingestion import LogHandler
from src.minio_uploader import MinioClient
from src.pipeline_starter import start_pipeline_instance
from src.rabbitmq_consumer import RabbitMQConsumerService
from src.scheduler.core.app_controller import AppController

# from src.vision_batch.app_controller import AppController
from src.rabbitmq_publisher_exchange import RabbitMQPublisher

sys.path.append("../")
app = Flask(__name__)
log_handler = LogHandler()
# validator = SchemaValidator()

app_logger = logging.getLogger(__name__)

DEFAULT_KPIS = {
    "execution_time": 0,
    "exchanges_subscribed": 0,
    "frames_annotated": 0,
    "frames_uploaded": 0,
    "HIL-Send": 0,
    "HIL-Received": 0,
    "HIL-Pending": 0,
}

# ── Global registry to track running controllers per app_id ──────────────────
_controller_registry: Dict[str, AppController] = {}
_registry_lock = threading.Lock()

pipeline_url = getattr(Config, "PIPELINE_INSTANCE_URL", None)
_pipeline_started = False
_pipeline_lock = threading.Lock()


# ─────────────────────────────────────────────────────────────────────────────
# Autostart bootstrap (same as reference)
# ─────────────────────────────────────────────────────────────────────────────


def _pid_is_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def acquire_lock(lock_path: str) -> bool:
    my_pid = os.getpid()
    if os.path.exists(lock_path):
        try:
            with open(lock_path, "r") as f:
                old_pid = int(f.read().strip() or "0")
            if _pid_is_alive(old_pid):
                return False
            os.remove(lock_path)
        except Exception:
            pass

    try:
        with open(lock_path, "x") as f:
            f.write(str(my_pid))
        return True
    except FileExistsError:
        return False


def _pipeline_bootstrap(url: str):
    global _pipeline_started
    with _pipeline_lock:
        if _pipeline_started:
            return
        _pipeline_started = True

    try:
        time.sleep(60)
        result = start_pipeline_instance(url=url)
        app_logger.debug(f"[PIPELINE_START] {json.dumps(result, indent=2)}")
    except Exception as e:
        app_logger.debug(f"[PIPELINE_START][ERROR] {e}")


def start_autostart_once():
    if not pipeline_url:
        return

    lock_path = "/tmp/vision_batch_autostart.lock"  # NOSONAR
    if not acquire_lock(lock_path):
        return

    threading.Thread(
        target=_pipeline_bootstrap,
        kwargs={"url": pipeline_url},
        daemon=True,
    ).start()


# ─────────────────────────────────────────────────────────────────────────────
# Main Service Class
# ─────────────────────────────────────────────────────────────────────────────


class VisionBatchService:
    def setup_config(self, trace_id, input_payload: dict):
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        manifest_file_path = os.path.join(base_dir, "scripts", "manifest.xml")

        with open(manifest_file_path, "r") as file:
            manifest_content = file.read()

        name_pattern = r"<Name>(.*?)</Name>"
        ai_service_name = re.search(name_pattern, manifest_content).group(1)
        input_payload["aiservicename"] = ai_service_name

        GlobalHelper.set_values(
            config_class=Config,
            env=input_payload.get("ENV"),
            module_name=ai_service_name,
        )

        update_ai_service_status(trace_id, "INPROGRESS")

        folder_keys = [
            {"key": "workspacename", "order": 1},
            {"key": "projectname", "order": 2},
            {"key": "environmentname", "order": 3},
            {"key": "pipelinetype", "order": 4},
        ]
        file_keys = [
            {"key": "executionid", "order": 1, "fallback": "$trace_id.execution_id"},
            {"key": "aiservicename", "order": 2},
            {"key": "aiserviceversion", "order": 3},
        ]

        formatted_payload = transform_keys_payload(
            input_payload, folder_keys, file_keys
        )

        try:
            if Config.STORAGE_LOGGER_RESOURCE:
                logger = get_execution_logger(
                    formatted_payload=formatted_payload,
                    resource_type=Config.STORAGE_LOGGER_RESOURCE,
                    connection_string=getattr(
                        Config, "STORAGE_LOGGER_CONNECTION_STRING", ""
                    ),
                    base_container=getattr(
                        Config, "STORAGE_LOGGER_BASE_CONTAINER_STRING", ""
                    ),
                )
            else:
                raise ValueError("Storage logger not configured")
        except Exception:
            logger = logging.getLogger("VisionBatchLocal")
            logger.setLevel(logging.INFO)

            if not logger.handlers:
                handler = logging.StreamHandler()
                formatter = logging.Formatter(
                    "%(asctime)s | %(levelname)s | %(message)s"
                )
                handler.setFormatter(formatter)
                logger.addHandler(handler)
        return logger

    def parse_request(self):
        input_payload = request.get_json()
        if not input_payload:
            return self._make_response("Failed", 400, "No input payload provided"), 400

        app_id = input_payload.get("app_id")
        trace_id = input_payload.get("trace_id")
        command = input_payload.get("command")
        device_id = input_payload.get("device_id")  # Required but not used for routing

        if not app_id or not command:
            return self._make_response("Failed", 400, "Missing app_id or command"), 400

        return input_payload, app_id, trace_id, command, device_id

    # def load_business_config(self, app_id, logger):
    #     config = quick_fetch(app_id, logger, print_output=False)
    #     # Remove these lines:
    #     # err_msg = validator.validate_config(config)
    #     # if err_msg:
    #     #     raise ValueError(err_msg)
    #     if not config:
    #         raise ValueError("Unable to fetch business config")
    #     return config

    def setup_services(self, logger, trace_id, device_config):
        """
        Initialize RabbitMQ publisher, consumer, and MinIO client.

        NOTE:
        Vision AI Batch runs as a global service, so infrastructure
        configuration comes from environment settings (Config)
        instead of business/device configuration.
        """

        app_config = AppConfig()

        # ─────────────────────────────────────────────
        # RabbitMQ Publisher (alerts / logs)
        # ─────────────────────────────────────────────
        rmq_alert_pub = RabbitMQPublisher(
            host=Config.RABBITMQ_HOST,
            username=Config.RABBITMQ_DEFAULT_USER,
            password=Config.RABBITMQ_DEFAULT_PASS,
            logger=logger,
            handler=log_handler,
            exchange_name=app_config.rabbitmq_alert_exchange_name,
            routing_key=app_config.rabbitmq_alert_routing_key,
        )

        # ─────────────────────────────────────────────
        # RabbitMQ Consumer (used by BatchProcessor)
        # ─────────────────────────────────────────────
        rmq_con = RabbitMQConsumerService(
            host=Config.RABBITMQ_HOST,
            username=Config.RABBITMQ_DEFAULT_USER,
            password=Config.RABBITMQ_DEFAULT_PASS,
            logger=logger,
            handler=log_handler,
            trace_id=trace_id,
            rabbitmq_port=getattr(Config, "RABBITMQ_PORT", 5672),
        )

        # ─────────────────────────────────────────────
        # MinIO Client
        # ─────────────────────────────────────────────
        minio_endpoint = f"{Config.MINIO_HOST}:{getattr(Config, 'MINIO_PORT', 9000)}"

        minio_client = MinioClient(
            endpoint=minio_endpoint,
            bucket=app_config.minio_bucket,
            access_key=Config.MINIO_ROOT_USER,
            secret_key=Config.MINIO_ROOT_PASS,
            logger=logger,
            log_handler=log_handler,
        )

        return rmq_alert_pub, rmq_con, minio_client

    def _make_response(
        self,
        execution_status: str,
        status_code: int,
        message: str,
        service_output=None,
        output_kpis=None,
    ) -> dict:
        return {
            "execution_status": execution_status,
            "status_code": status_code,
            "message": message,
            "error_code": None if execution_status == "success" else status_code,
            "error_message": None if execution_status == "success" else message,
            "service_output": service_output or {},
            "output_kpis": output_kpis or DEFAULT_KPIS,
        }

    def start_scheduler(
        self,
        app_id,
        device_config,
        trace_id,
        logger,
        input_payload,
        rmq_alert_pub,
        rmq_con,
        minio_client,
    ):
        """Start the APScheduler for this app_id."""
        start_time = time.time()

        with _registry_lock:
            if app_id in _controller_registry:
                existing = _controller_registry[app_id]
                if existing.status() == "running":
                    msg = f"Scheduler for app_id={app_id} is already running"
                    return self._make_response("Failed", 400, msg), 400

        try:
            controller = AppController(
                device_config=device_config,
                log_handler=log_handler,
                logger=logger,
                input_payload=input_payload,
                rmq_alert_pub=rmq_alert_pub,
                rmq_con=rmq_con,
                minio_client=minio_client,
                app_id=app_id,
            )

            controller.start()

            with _registry_lock:
                _controller_registry[app_id] = controller

            execution_time = time.time() - start_time
            next_runs = controller.get_next_runs()

            service_output = {
                "scheduler_status": "running",
                "schedule_mode": controller.schedule_mode,
                "next_scheduled_runs": next_runs,
            }

            output_kpis = {
                **DEFAULT_KPIS,
                "execution_time": execution_time,
            }

            result = self._make_response(
                "success",
                200,
                "Scheduler started successfully",
                service_output,
                output_kpis,
            )

            update_ai_service_status(trace_id, "SUCCESS", result)
            return result, 200

        except Exception as e:
            logger.exception(f"Failed to start scheduler: {e}")
            execution_time = time.time() - start_time
            return (
                self._make_response(
                    "Failed",
                    500,
                    str(e),
                    output_kpis={"execution_time": execution_time},
                ),
                500,
            )

    def stop_scheduler(self, app_id, logger):
        """Stop the APScheduler for this app_id."""
        start_time = time.time()

        with _registry_lock:
            controller = _controller_registry.get(app_id)

        if not controller:
            msg = f"No scheduler found for app_id={app_id}"
            return self._make_response("Failed", 400, msg), 400

        if controller.status() == "stopped":
            msg = f"Scheduler for app_id={app_id} is already stopped"
            return self._make_response("Failed", 400, msg), 400

        try:
            controller.stop()

            with _registry_lock:
                del _controller_registry[app_id]

            execution_time = time.time() - start_time
            metrics = controller.get_metrics()

            service_output = {
                "scheduler_status": "stopped",
            }

            output_kpis = {
                **DEFAULT_KPIS,
                "execution_time": execution_time,
                "frames_annotated": metrics["frames_annotated"],
                "frames_uploaded": metrics["frames_uploaded"],
            }

            return (
                self._make_response(
                    "success",
                    200,
                    "Scheduler stopped successfully",
                    service_output,
                    output_kpis,
                ),
                200,
            )

        except Exception as e:
            logger.exception(f"Failed to stop scheduler: {e}")
            execution_time = time.time() - start_time
            return (
                self._make_response(
                    "Failed",
                    500,
                    str(e),
                    output_kpis={"execution_time": execution_time},
                ),
                500,
            )

    def get_status(self, app_id, logger):
        """Get current status of the scheduler."""
        start_time = time.time()

        with _registry_lock:
            controller = _controller_registry.get(app_id)

        if not controller:
            msg = f"No scheduler found for app_id={app_id}"
            return self._make_response("Failed", 404, msg), 404

        try:
            execution_time = time.time() - start_time
            metrics = controller.get_metrics()
            next_runs = controller.get_next_runs()

            service_output = {
                "scheduler_status": controller.status(),
                "next_scheduled_runs": (
                    next_runs if controller.status() == "running" else []
                ),
            }

            output_kpis = {
                **DEFAULT_KPIS,
                "execution_time": execution_time,
                "frames_annotated": metrics["frames_annotated"],
                "frames_uploaded": metrics["frames_uploaded"],
                "windows_executed": metrics["windows_executed"],
            }

            return (
                self._make_response(
                    "success",
                    200,
                    "Service status retrieved",
                    service_output,
                    output_kpis,
                ),
                200,
            )

        except Exception as e:
            logger.exception(f"Failed to get status: {e}")
            execution_time = time.time() - start_time
            return (
                self._make_response(
                    "Failed",
                    500,
                    str(e),
                    output_kpis={"execution_time": execution_time},
                ),
                500,
            )

    def execution(self) -> tuple[dict, int]:
        """Main execution entry point."""
        logger = None
        trace_id = None
        start_time = time.time()

        try:
            parsed = self.parse_request()
            if (
                isinstance(parsed[0], dict)
                and parsed[0].get("execution_status") == "Failed"
            ):
                return parsed

            input_payload, app_id, trace_id, command, device_id = parsed

            logger = self.setup_config(trace_id, input_payload)
            # business_config = self.load_business_config(app_id, logger)

            # Device config comes directly from runtime input
            device_config = {
                "device_id": "global_batch_config",
                "device_parameters": {
                    "Location_timezone": "UTC",
                    "App_config": {
                        "schedule_mode": "interval",
                        "interval_minutes": 1,
                        "max_runtime_seconds": 60,
                        "rabbitmq_host": Config.RABBITMQ_HOST,
                        "rabbitmq_port": getattr(Config, "RABBITMQ_PORT", 5672),
                        "rabbitmq_user": Config.RABBITMQ_DEFAULT_USER,
                        "rabbitmq_password": Config.RABBITMQ_DEFAULT_PASS,
                    },
                },
            }

            if command.lower() == "start":
                rmq_alert_pub, rmq_con, minio_client = self.setup_services(
                    logger, trace_id, device_config
                )
                return self.start_scheduler(
                    app_id,
                    device_config,
                    trace_id,
                    logger,
                    input_payload,
                    rmq_alert_pub,
                    rmq_con,
                    minio_client,
                )

            elif command.lower() == "stop":
                return self.stop_scheduler(app_id, logger)

            elif command.lower() == "status":
                return self.get_status(app_id, logger)

            else:
                return (
                    self._make_response("Failed", 400, f"Invalid command: {command}"),
                    400,
                )

        except Exception as e:
            if logger:
                logger.exception(f"Error during execution: {e}")

            execution_time = time.time() - start_time
            result = self._make_response(
                "Failed", 500, str(e), output_kpis={"execution_time": execution_time}
            )

            if trace_id:
                try:
                    update_ai_service_status(trace_id, "FAILED", result)
                except Exception:
                    pass

            return result, 500


# ─────────────────────────────────────────────────────────────────────────────
# Flask Routes
# ─────────────────────────────────────────────────────────────────────────────

start_autostart_once()


@app.route(
    "/api/<aiservices>/<centific>/verity/visionai/batch_annotation",
    methods=["POST"],
)
def handle_execute(aiservices: int, centific: int):
    service = VisionBatchService()
    result, status_code = service.execution()
    json_result = json.dumps(result)
    return Response(json_result, mimetype="application/json"), status_code


for rule in app.url_map.iter_rules():
    print("Endpoint :", rule.endpoint)
    print("URL      :", rule)
    print("Methods  :", ",".join(rule.methods))
    print("-" * 30)


# @app.route("/test/simple_start", methods=["POST"])
# def test_simple_start():
#     """
#     Lightweight scheduler test endpoint.
#     Bypasses AIDF + Verity config.
#     Only validates:
#         ✅ scheduler creation
#         ✅ APScheduler trigger
#         ✅ MinIO connection
#     """
#     import json
#     import logging
#     import traceback
#     from flask import Response

#     from src.environment import Config
#     from src.constants import AppConfig
#     from src.scheduler.core.app_controller import AppController
#     from src.rabbitmq_publisher_exchange import RabbitMQPublisher
#     from src.rabbitmq_consumer import RabbitMQConsumerService
#     from src.minio_uploader import MinioClient

#     logging.basicConfig(level=logging.INFO)
#     logger = logging.getLogger("VisionBatchTest")

#     try:
#         # ---------------------------------------------------
#         # Minimal scheduler config (NO Verity dependency)
#         # ---------------------------------------------------
#         device_config = {
#             "device_id": "global_batch_config",
#             "device_parameters": {
#                 "Location_timezone": "UTC",
#                 "App_config": {
#                     "schedule_mode": "interval",
#                     "interval_minutes": 1,
#                     "max_runtime_seconds": 60,
#                     "alert_type_map": "",
#                     "service_keywords": "",
#                     "rabbitmq_host": Config.RABBITMQ_HOST,
#                     "rabbitmq_port": Config.RABBITMQ_PORT,
#                     "rabbitmq_user": Config.RABBITMQ_DEFAULT_USER,
#                     "rabbitmq_password": Config.RABBITMQ_DEFAULT_PASS,
#                     "minio_bucket": Config.MINIO_BUCKET,
#                 },
#             },
#             "Alert_list": [],
#         }

#         # ---------------------------------------------------
#         # Services
#         # ---------------------------------------------------
#         app_config = AppConfig()

#         rmq_alert_pub = RabbitMQPublisher(
#             host=Config.RABBITMQ_HOST,
#             username=Config.RABBITMQ_DEFAULT_USER,
#             password=Config.RABBITMQ_DEFAULT_PASS,
#             logger=logger,
#             handler=None,
#             exchange_name=app_config.rabbitmq_alert_exchange_name,
#             routing_key=app_config.rabbitmq_alert_routing_key,
#         )

#         rmq_con = RabbitMQConsumerService(
#             host=Config.RABBITMQ_HOST,
#             username=Config.RABBITMQ_DEFAULT_USER,
#             password=Config.RABBITMQ_DEFAULT_PASS,
#             logger=logger,
#             handler=None,
#             trace_id="test_simple",
#         )

#         minio_client = MinioClient(
#             f"{Config.MINIO_HOST}:{Config.MINIO_PORT}",
#             Config.MINIO_BUCKET,
#             Config.MINIO_ROOT_USER,
#             Config.MINIO_ROOT_PASS,
#             logger,
#             None,
#         )

#         # ---------------------------------------------------
#         # Controller
#         # ---------------------------------------------------
#         controller = AppController(
#             device_config=device_config,
#             log_handler=None,
#             logger=logger,
#             input_payload={},
#             rmq_alert_pub=rmq_alert_pub,
#             rmq_con=rmq_con,
#             minio_client=minio_client,
#             app_id="test_batch_001",
#         )

#         controller.start()

#         response = {
#             "status": "success",
#             "scheduler_status": controller.status(),
#             "schedule_mode": controller.schedule_mode,
#             "next_runs": controller.get_next_runs(),
#         }

#         return Response(json.dumps(response), mimetype="application/json"), 200

#     except Exception as e:
#         return Response(
#             json.dumps(
#                 {
#                     "status": "error",
#                     "message": str(e),
#                     "traceback": traceback.format_exc(),
#                 }
#             ),
#             mimetype="application/json",
#         ), 500

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8006, debug=True)
