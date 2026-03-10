# -----------------------------------------------------------------------------
# Vision AI Batch Annotation – AIDF Adapter Layer
# -----------------------------------------------------------------------------

import time
from collections import OrderedDict
from typing import Dict, Any

from src.scheduler.core.app_controller import AppController
from src.VisionAI_Abstract_Class import VisionBatchProcessorInterface


class VisionaiBatchAnnotation(VisionBatchProcessorInterface):
    """
    Thin AIDF adapter.

    Responsibilities:
        ✔ start scheduler
        ✔ stop scheduler
        ✔ return AIDF formatted responses

    Processing logic lives in:
        BatchProcessor
    """

    def __init__(
        self,
        logger,
        log_handler,
        input_payload,
        app_id,
        rmq_alert_pub,
        rmq_con,
        minio_client,
    ):
        self.logger = logger
        self.log_handler = log_handler
        self.input_payload = input_payload
        self.app_id = app_id

        self.rmq_alert_pub = rmq_alert_pub
        self.rmq_con = rmq_con
        self.minio_client = minio_client

        self.controller: AppController | None = None

    # ------------------------------------------------------------------
    # START
    # ------------------------------------------------------------------

    def execute(self, device_config: Dict[str, Any]) -> Dict[str, Any]:

        start_time = time.time()

        if self.controller and self.controller.status() == "running":
            return self._response(
                "Failed",
                400,
                "Scheduler already running",
                execution_time=0,
            )

        self.controller = AppController(
            device_config=device_config,
            log_handler=self.log_handler,
            logger=self.logger,
            input_payload=self.input_payload,
            rmq_alert_pub=self.rmq_alert_pub,
            rmq_con=self.rmq_con,
            minio_client=self.minio_client,
            app_id=self.app_id,
        )

        self.controller.start()

        execution_time = time.time() - start_time

        return self._response(
            "success",
            200,
            "Scheduler started successfully",
            execution_time,
            service_output={
                "scheduler_status": "running",
                "schedule_mode": self.controller.schedule_mode,
                "next_scheduled_runs": self.controller.get_next_runs(),
            },
        )

    # ------------------------------------------------------------------
    # STOP
    # ------------------------------------------------------------------

    def stop(self) -> Dict[str, Any]:

        if not self.controller:
            return self._response(
                "Failed",
                400,
                "Scheduler not running",
                execution_time=0,
            )

        self.controller.stop()
        metrics = self.controller.get_metrics()

        return self._response(
            "success",
            200,
            "Scheduler stopped successfully",
            execution_time=0.2,
            output_kpis={
                "frames_annotated": metrics["frames_annotated"],
                "frames_uploaded": metrics["frames_uploaded"],
                "windows_executed": metrics["windows_executed"],
            },
        )

    # ------------------------------------------------------------------
    # STATUS
    # ------------------------------------------------------------------

    def status(self) -> Dict[str, Any]:

        if not self.controller:
            return self._response("Failed", 404, "Scheduler not initialized")

        metrics = self.controller.get_metrics()

        return self._response(
            "success",
            200,
            "Status retrieved",
            service_output={
                "scheduler_status": self.controller.status(),
                "next_scheduled_runs": self.controller.get_next_runs(),
            },
            output_kpis=metrics,
        )

    # ------------------------------------------------------------------
    # RESPONSE BUILDER
    # ------------------------------------------------------------------

    def _response(
        self,
        status,
        code,
        message,
        execution_time=0,
        service_output=None,
        output_kpis=None,
    ):
        return {
            "execution_status": status,
            "status_code": code,
            "message": message,
            "error_code": None if status == "success" else code,
            "error_message": None if status == "success" else message,
            "service_output": service_output or {},
            "output_kpis": {
                "execution_time": execution_time,
                "frames_annotated": 0,
                "frames_uploaded": 0,
                "windows_executed": 0,
                "HIL-Send": 0,
                "HIL-Received": 0,
                "HIL-Pending": 0,
                **(output_kpis or {}),
            },
        }