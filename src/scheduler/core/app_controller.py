from __future__ import annotations

import time
from datetime import datetime, timezone

trigger_time = datetime.now(timezone.utc)
from typing import Dict, List, Optional

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from src.scheduler.core.processor import BatchProcessor

from src.minio_uploader import MinioClient
from src.rabbitmq_consumer import RabbitMQConsumerService
from threading import Lock

class AppController:
    """
    Manages the Vision AI Batch service lifecycle.

    Responsibilities:
      - Initialize MinIO client and BatchProcessor
      - Build and manage APScheduler (cron or interval mode)
      - Handle start/stop/status commands from AIDF
      - Track frames processed across all scheduled windows
    """

    def __init__(
        self,
        device_config: dict,
        log_handler,
        logger,
        input_payload: dict,
        rmq_alert_pub,
        rmq_con: RabbitMQConsumerService,
        minio_client: MinioClient,
        app_id: str,
    ) -> None:
        self.device_config = device_config
        self.log_handler = log_handler
        self.logger = logger
        self.input_payload = input_payload
        self.rmq_alert_pub = rmq_alert_pub
        self.minio_client = minio_client
        self.app_id = app_id
        self.rmq_con = rmq_con

        # ── Extract config from device_config or input_payload ────────────
        device_params = device_config.get("device_parameters", {})
        app_config = device_params.get("App_config", {})

        # self.schedule_mode = app_config.get("schedule_mode", "cron")
        self.schedule_mode = str(app_config.get("schedule_mode", "cron")).strip().lower()
        # self.allowed_hours = self._parse_hours(app_config.get("allowed_hours", "5,12,21"))
        hours = app_config.get("allowed_hours", [5, 12, 21])

        if isinstance(hours, list):
            self.allowed_hours = set(hours)
        else:
            self.allowed_hours = self._parse_hours(hours)
        self.interval_minutes = int(app_config.get("interval_minutes", 1))
        self.max_runtime_seconds = int(app_config.get("max_runtime_seconds", 30))

        # ── Initialize BatchProcessor (handles frame annotation logic) ────
        self.processor = BatchProcessor(
            device_config=device_config,
            log_handler=log_handler,
            logger=logger,
            input_payload=input_payload,
            rmq_con=rmq_con,
            minio_client=minio_client,
            app_id=app_id,
            max_runtime_seconds=self.max_runtime_seconds,
        )

        # ── Scheduler state ────────────────────────────────────────────────
        self._scheduler: Optional[BackgroundScheduler] = None
        self._running: bool = False

        # ── Metrics ────────────────────────────────────────────────────────
        self.frames_annotated: int = 0
        self.frames_uploaded: int = 0
        self.windows_executed: int = 0

        self.logger.info(
            "AppController initialized | app_id=%s | schedule_mode=%s",
            app_id, self.schedule_mode
        )

    def _parse_hours(self, hours_str: str) -> set:
        """Parse comma-separated hour string into a set of integers."""
        try:
            return set(int(h.strip()) for h in hours_str.split(",") if h.strip().isdigit())
        except Exception as e:
            self.logger.warning("Failed to parse allowed_hours=%r: %s", hours_str, e)
            return {5, 12, 21}

    def _build_scheduler(self) -> BackgroundScheduler:
        """
        Create APScheduler with cron or interval trigger based on config.
        """
        scheduler = BackgroundScheduler(timezone="UTC")

        if self.schedule_mode == "interval":
            scheduler.add_job(
                func=self._run_batch_window,
                trigger=IntervalTrigger(minutes=self.interval_minutes),
                id="vision_batch_interval",
                name=f"Vision AI Batch – every {self.interval_minutes} min",
                max_instances=1,
                coalesce=True,
                misfire_grace_time=60,
            )
            self.logger.info(
                "Scheduled Vision AI Batch every %d minutes", self.interval_minutes
            )

        else:  # cron mode
            for hour in sorted(self.allowed_hours):
                scheduler.add_job(
                    func=self._run_batch_window,
                    trigger=CronTrigger(hour=hour, minute=0, second=0),
                    id=f"vision_batch_{hour:02d}00",
                    name=f"Vision AI Batch – {hour:02d}:00 UTC",
                    max_instances=1,
                    coalesce=True,
                    misfire_grace_time=300,
                )
                self.logger.info("Scheduled Vision AI Batch @ %02d:00 UTC", hour)

        return scheduler

    def _run_batch_window(self) -> None:
        """
        One scheduled execution window.

        Called by APScheduler at each trigger time.
        Delegates actual processing to BatchProcessor.
        """
        self.windows_executed += 1
        trigger_time = datetime.now()
        self.logger.info(
            "=== Scheduled window #%d START  %s ===",
            self.windows_executed,
            trigger_time.strftime("%Y-%m-%d %H:%M:%S"),
        )

        try:
            # BatchProcessor handles:
            #   - Exchange discovery
            #   - Starting N consumers in parallel
            #   - Frame annotation + MinIO upload
            #   - Stopping consumers after MAX_RUNTIME_SECONDS
            stats = self.processor.run_window()

            # Update metrics
            self.frames_annotated += stats.get("frames_annotated", 0)
            self.frames_uploaded += stats.get("frames_uploaded", 0)

            self.logger.info(
                "=== Scheduled window #%d END  (elapsed=%.1fs, frames=%d) ===",
                self.windows_executed,
                stats.get("elapsed_seconds", 0),
                stats.get("frames_annotated", 0),
            )

        except Exception as e:
            self.logger.exception("Batch window failed: %s", e)

    # ──────────────────────────────────────────────────────────────────────
    # AIDF Lifecycle Commands
    # ──────────────────────────────────────────────────────────────────────

    def start(self) -> None:
        """
        Starts the APScheduler if not already running.

        Raises:
            RuntimeError: If the scheduler fails to start.
        """
        if self._running:
            self.logger.info("Restart requested — rebuilding scheduler.")
            self.stop()

        try:
            # Ensure MinIO bucket exists
            if not self.minio_client.ensure_bucket():
                raise RuntimeError("MinIO bucket not available")

            # Build and start scheduler
            self._scheduler = self._build_scheduler()
            self._scheduler.start()
            self._running = True

            # Get next run times
            next_runs = [
                job.next_run_time.strftime("%Y-%m-%d %H:%M:%S UTC")
                for job in self._scheduler.get_jobs()
                if job.next_run_time
            ]

            self.logger.info(
                "APScheduler started | mode=%s | next_runs=%s",
                self.schedule_mode,
                next_runs,
            )

        except Exception as e:
            self.logger.error("Failed to start scheduler: %s", str(e))
            try:
                if self._scheduler:
                    self._scheduler.shutdown(wait=False)
            finally:
                self._scheduler = None
                self._running = False
            raise RuntimeError(f"Start failed: {e}")

    def stop(self) -> None:
        """
        Stops the APScheduler if currently running.

        Raises:
            RuntimeError: If an error occurs while stopping.
        """
        if not self._running:
            self.logger.info("Stop requested but scheduler is not running.")
            return

        self.logger.info("Stopping APScheduler...")
        try:
            if self._scheduler:
                self._scheduler.shutdown(wait=True)
            self.logger.info(
                "APScheduler stopped | total_windows=%d | total_frames=%d",
                self.windows_executed, self.frames_annotated,
            )
        except Exception as e:
            self.logger.error("Error while stopping scheduler: %s", str(e))
            raise RuntimeError(f"Stop failed: {e}")
        finally:
            self._scheduler = None
            self._running = False

    def status(self) -> str:
        """
        Returns the current running status.

        Returns:
            str: "running" if scheduler is active, otherwise "stopped".
        """
        return "running" if self._running else "stopped"

    def get_metrics(self) -> dict:
        """
        Returns current service metrics for AIDF output_kpis.

        Returns:
            dict: Metrics including frames_annotated, frames_uploaded, etc.
        """
        return {
            "frames_annotated": self.frames_annotated,
            "frames_uploaded": self.frames_uploaded,
            "windows_executed": self.windows_executed,
            "scheduler_status": self.status(),
        }

    def get_next_runs(self) -> List[str]:
        """
        Returns list of next scheduled run times (for service_output).

        Returns:
            list: ISO-formatted datetime strings of upcoming jobs.
        """
        if not self._scheduler or not self._running:
            return []

        return [
            job.next_run_time.strftime("%Y-%m-%d %H:%M:%S")
            for job in self._scheduler.get_jobs()
            if job.next_run_time
        ][:3]  # Return up to 3 next runs