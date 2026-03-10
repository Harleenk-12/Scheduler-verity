
from __future__ import annotations

import base64
import json
import time
import urllib.request
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Dict, List, Optional

import cv2
import numpy as np

from src.minio_uploader import MinioClient
from src.rabbitmq_consumer import RabbitMQConsumerService

from threading import Lock

class BaseProcessor(ABC):

    @abstractmethod
    def handle(self, message: Dict) -> bool:
        pass

    @abstractmethod
    def run_window(self) -> Dict:
        pass


class BatchProcessor(BaseProcessor):
    """
    Handles Vision AI batch frame annotation across multiple RabbitMQ exchanges.

    Unlike Crowd Counting processors that handle one exchange,
    BatchProcessor dynamically discovers ALL active Vision AI exchanges
    and processes them in parallel during each scheduled window.
    """

    def __init__(
        self,
        device_config: Dict,
        log_handler,
        logger,
        input_payload: Dict,
        rmq_con: RabbitMQConsumerService,
        minio_client: MinioClient,
        app_id: str,
        max_runtime_seconds: int = 600,
    ):
        self.log_handler = log_handler
        self.logger = logger
        self.input_payload = input_payload
        self.minio_client = minio_client
        self.app_id = app_id
        self.rmq_con = rmq_con
        self.max_runtime_seconds = max_runtime_seconds
        self._metric_lock = Lock()

        # ── Extract config ─────────────────────────────────────────────────
        self.device = device_config
        self.device_params = self.device.get("device_parameters", {})
        app_config_dict = self.device_params.get("App_config", {})

        # RabbitMQ connection details
        self.rabbitmq_host = app_config_dict.get("rabbitmq_host", "localhost")
        self.rabbitmq_port = int(app_config_dict.get("rabbitmq_port", 15672))
        self.rabbitmq_user = app_config_dict.get("rabbitmq_user", "guest")
        self.rabbitmq_pass = app_config_dict.get("rabbitmq_password", "guest")

        # Alert type mapping (UUID → service folder name)
        self.alert_type_map = self._parse_map(
            app_config_dict.get("alert_type_map", "")
        )
        self.service_keywords = self._parse_map(
            app_config_dict.get("service_keywords", "crowd_counting:crowd_counting,perimeter_breach:perimeter_breach")
        )

        # ── Ensure MinIO bucket exists ─────────────────────────────────────
        try:
            bucket_success = self.minio_client.ensure_bucket()
            if not bucket_success:
                self.logger.error("MinIO bucket not available")
                raise RuntimeError("MinIO initialization failed")
        except Exception as e:
            self.logger.error("MinIO initialization failed: %s", e)
            raise RuntimeError("MinIO initialization failed") from e

        # ── Metrics ────────────────────────────────────────────────────────
        self.frames_annotated = 0
        self.frames_uploaded = 0
        self.executor = ThreadPoolExecutor(max_workers=4)

        self.logger.info("BatchProcessor initialized | app_id=%s", app_id)

    def handle(self, message: dict) -> bool:
        """
        Not used in BatchProcessor (uses make_handler() instead).
        
        This method is required by the Processor base class but not used.
        BatchProcessor creates per-exchange handlers via make_handler() instead.
        """
        # This method is intentionally not used in batch processing
        # Each exchange gets its own handler from make_handler()
        return True

    def _parse_map(self, map_str: str) -> dict:
        """Parse 'key:value,key:value' string into dict."""
        result = {}
        for pair in map_str.split(","):
            pair = pair.strip()
            if ":" in pair:
                k, v = pair.split(":", 1)
                result[k.strip().lower()] = v.strip()
        return result

    # ───────────────────────────────────────────────────────────────────────
    # Exchange Discovery (RabbitMQ Management API)
    # ───────────────────────────────────────────────────────────────────────

    def fetch_active_exchanges(self) -> List[Dict]:
        """
        Query RabbitMQ Management API and return all fanout exchanges
        matching Vision AI pattern (ending in _1).

        Returns:
            list: [{"name": "...", "service": "crowd_counting", "device_id": "..."}, ...]
        """
        try:
            url = f"http://{self.rabbitmq_host}:15672/api/exchanges/%2F"
            creds = base64.b64encode(
                f"{self.rabbitmq_user}:{self.rabbitmq_pass}".encode()
            ).decode()
            req = urllib.request.Request(url)
            req.add_header("Authorization", f"Basic {creds}")
            res = urllib.request.urlopen(req, timeout=10)
            exchanges = json.loads(res.read())
        except Exception as e:
            self.logger.error("Failed to fetch exchanges from RabbitMQ: %s", e)
            return []

        results = []
        for ex in exchanges:
            name: str = ex.get("name", "")
            etype: str = ex.get("type", "")

            # Only fanout exchanges ending in _1
            if etype != "fanout" or not name.endswith("_1"):
                continue

            # Skip built-ins
            if name.startswith("amq.") or name == "amq.fanout":
                continue

            service = self.resolve_service(name)

            # Extract device_id = everything before last two underscore segments
            parts = name.rsplit("_", 2)
            device_id = parts[0] if len(parts) == 3 else name

            results.append({
                "name": name,
                "service": service,
                "device_id": device_id,
            })

        self.logger.info(
            "Discovered %d active Vision AI exchange(s)", len(results)
        )
        return results

    def resolve_service(self, exchange_name: str) -> str:
        """
        Map exchange name to MinIO service folder.

        Resolution order:
        1. Keyword match (e.g. "crowd_counting" in name)
        2. alert_type_id UUID in self.alert_type_map
        3. Fallback to "unknown_service"
        """
        name_lower = exchange_name.lower()

        # Keyword match
        for keyword, service in self.service_keywords.items():
            if keyword in name_lower:
                return service

        # UUID match
        parts = exchange_name.rsplit("_", 2)
        if len(parts) == 3:
            alert_type_id = parts[1]
            if alert_type_id in self.alert_type_map:
                return self.alert_type_map[alert_type_id]

        # Fallback
        self.logger.warning(
            "Exchange '%s' has no service mapping -> 'unknown_service'",
            exchange_name,
        )
        return "unknown_service"

    # ───────────────────────────────────────────────────────────────────────
    # Frame Annotation Logic
    # ───────────────────────────────────────────────────────────────────────

    def annotate_frame(self, image: np.ndarray, objects: list) -> np.ndarray:
        """Draw bounding boxes and labels on OpenCV BGR image."""
        for obj in objects:
            bbox = obj.get("bbox")
            if not bbox:
                continue
            try:
                x = int(round(float(bbox["left"])))
                y = int(round(float(bbox["top"])))
                w = int(round(float(bbox["width"])))
                h = int(round(float(bbox["height"])))
            except (KeyError, ValueError, TypeError):
                continue

            cv2.rectangle(image, (x, y), (x + w, y + h), (0, 255, 0), 2)

            label = obj.get("label", "object")
            confidence = obj.get("confidence")
            tracker_id = obj.get("tracker_id")

            parts = [label]
            if isinstance(confidence, (int, float)):
                parts.append(f"{confidence:.2f}")
            if tracker_id is not None:
                parts.append(f"#{tracker_id}")
            text = "  ".join(parts)

            font, scale, thick = cv2.FONT_HERSHEY_SIMPLEX, 0.5, 2
            (tw, th), bl = cv2.getTextSize(text, font, scale, thick)
            chip_y = max(y - 4, th + bl + 2)

            cv2.rectangle(image, (x, chip_y - th - bl), (x + tw + 4, chip_y + bl), (0, 0, 0), cv2.FILLED)
            cv2.putText(image, text, (x + 2, chip_y), font, scale, (0, 255, 0), thick, cv2.LINE_AA)

        return image

    def parse_frame_time(self, raw: str | None) -> datetime:
        """Parse frame_readtime_utc; falls back to datetime.now()."""
        if not raw or raw.strip().upper().startswith("YYYY"):
            return datetime.now()
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f"):
            try:
                return datetime.strptime(raw.strip(), fmt)
            except ValueError:
                continue
        self.logger.warning("Could not parse frame_readtime_utc=%r", raw)
        return datetime.now()

    def build_minio_path(self, service: str, device_id: str, frame_number, ts: datetime) -> str:
        """
        Build MinIO object key.

        Structure:
            <service>/<device_id>/YYYY-MM-DD/HH-MM/frame_<N>.jpg

        Examples:
            crowd_counting/08cbcc54-.../2026-02-12/05-03/frame_42.jpg
            perimeter_breach/08cbcc54-.../2026-02-12/05-03/frame_17.jpg
        """
        return (
            f"{service}/"
            f"{device_id}/"
            f"{ts.strftime('%Y-%m-%d')}/"
            f"{ts.strftime('%H-%M')}/"
            f"frame_{frame_number}.jpg"
        )

    # ───────────────────────────────────────────────────────────────────────
    # Per-exchange handler factory
    # ───────────────────────────────────────────────────────────────────────

    def make_handler(self, exchange_info: dict):
        """
        Returns a message handler closure for a specific exchange.

        exchange_info = {
            "name":      "08cbcc54-..._5b0525da-..._1",
            "service":   "crowd_counting",
            "device_id": "08cbcc54-..."
        }
        """
        service = exchange_info["service"]
        ex_name = exchange_info["name"]
        fallback_device = exchange_info["device_id"]

        def handler(message: dict) -> None:
            self.executor.submit(
                self._process_message,
                message,
                exchange_info
            )
        return handler

    # ───────────────────────────────────────────────────────────────────────
    # Window Execution (called by AppController)
    # ───────────────────────────────────────────────────────────────────────

        # ───────────────────────────────────────────────────────────────────────
    # Message Processing (EXECUTOR WORKER)
    # ───────────────────────────────────────────────────────────────────────

    def _process_message(self, message: dict, exchange_info: dict) -> None:
        service = exchange_info["service"]
        ex_name = exchange_info["name"]
        fallback_device = exchange_info["device_id"]

        app_id = message.get("app_id", "unknown_app")
        device_id = message.get("device_id") or fallback_device
        frame_number = message.get("frame_number", "0")
        objects = message.get("objects", [])
        frame_base64 = message.get("frame_base64", "")
        frame_time = message.get("frame_readtime_utc", "")

        if not frame_base64:
            return

        ts = self.parse_frame_time(frame_time)

        try:
            # ---- Decode safely ----
            try:
                image_bytes = base64.b64decode(frame_base64)
            except Exception:
                self.logger.warning("Invalid base64 frame")
                return

            img_np = np.frombuffer(image_bytes, dtype=np.uint8)
            image = cv2.imdecode(img_np, cv2.IMREAD_COLOR)

            if image is None:
                return

            # ---- Annotate ----
            annotated = self.annotate_frame(image, objects)

            with self._metric_lock:
                self.frames_annotated += 1

            # ---- Upload ----
            minio_path = self.build_minio_path(
                service, device_id, frame_number, ts
            )

            success = self.minio_client.upload_frame(annotated, minio_path)

            if success:
                with self._metric_lock:
                    self.frames_uploaded += 1

        except Exception as exc:
            self.logger.exception(
                "Processing error service=%s exchange=%s: %s",
                service,
                ex_name,
                exc,
            )

    def run_window(self) -> dict:
        """
        Execute one scheduled batch window:
          1. Discover all active exchanges
          2. Start one consumer per exchange (parallel threads)
          3. Run for max_runtime_seconds
          4. Stop all consumers
          5. Return metrics

        Returns:
            dict: {"frames_annotated": N, "frames_uploaded": M, "elapsed_seconds": T}
        """
        start_time = time.time()
        self.logger.info("=== Batch window START ===")

        # Reset per-window metrics
        self.frames_annotated = 0
        self.frames_uploaded = 0

        # 1. Discover
        exchanges = self.fetch_active_exchanges()
        if not exchanges:
            self.logger.warning("No exchanges found - window will idle")

        # 2. Start consumers
        consumers: List[RabbitMQConsumerService] = []
        for ex_info in exchanges:
            consumer = RabbitMQConsumerService(
                host=self.rabbitmq_host,
                username=self.rabbitmq_user,
                password=self.rabbitmq_pass,
                logger=self.logger,
                handler=None,
                trace_id=f"{ex_info['service']}_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
                rabbitmq_port=self.rabbitmq_port,
            )
            consumer.set_exchange_n_callback(
                callback=self.make_handler(ex_info),
                exchange_name=ex_info["name"],
            )
            consumer.start()
            consumers.append(consumer)
            self.logger.info("Consumer started  exchange=%s  service=%s",
                             ex_info["name"], ex_info["service"])

        self.logger.info("%d consumer(s) running for %d seconds",
                         len(consumers), self.max_runtime_seconds)

        # 3. Wait
        deadline = time.time() + self.max_runtime_seconds
        try:
            while time.time() < deadline:
                time.sleep(1)
        finally:
            # 4. Stop all
            for consumer in consumers:
                try:
                    consumer.stop()
                except Exception as e:
                    self.logger.warning("Error stopping consumer: %s", e)

        elapsed = time.time() - start_time
        self.logger.info("=== Batch window END  elapsed=%.1fs ===", elapsed)

        return {
            "frames_annotated": self.frames_annotated,
            "frames_uploaded": self.frames_uploaded,
            "elapsed_seconds": elapsed,
            "exchanges_discovered": len(exchanges),
        }

    # ───────────────────────────────────────────────────────────────────────
    # Abstract method (for Processor base class compatibility)
    # ───────────────────────────────────────────────────────────────────────

    # @abstractmethod
    # def handle(self, message: dict) -> bool:
    #     """
    #     Not used in BatchProcessor (uses make_handler() instead).
        
    #     Kept for Processor base class compatibility.
    #     """
    #     pass