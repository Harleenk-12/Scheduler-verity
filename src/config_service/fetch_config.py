# -----------------------------------------------------------------------------
# Centific AIDF Platform - Code Documentation
# -----------------------------------------------------------------------------
# Module        : Vision AI Batch Annotation
# Author        : Vishal Kumar / AI Assistant
# Created Date  : 12-02-2026
# Version       : 1
# -----------------------------------------------------------------------------
# Description   : Configuration service for Vision AI Batch annotation.
#                 Fetches scheduler config and alert type mappings from Verity API.
#                 Unlike device-specific services, this operates on ALL exchanges.
# -----------------------------------------------------------------------------

import copy
import traceback
from typing import Any, Dict, List, Optional

from src.config_service.utils.verity_client import fetch_config_from_verity
from src.constants import AppConfig


class ConfigurationService:
    RAW_CONFIG_NOT_LOADED_MSG = (
        "Raw config not loaded. Call get_configuration(app_id) first."
    )

    def __init__(self, logger):
        self._raw_config: Optional[Dict[str, Any]] = None
        self.app_config = AppConfig()
        self.logger = logger

    # ------------------------------------------------------------------
    # BOOL NORMALIZER
    # ------------------------------------------------------------------
    @staticmethod
    def _normalize_bool(value: Any, default: bool = True) -> bool:
        if value is None:
            return default
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            return value != 0
        if isinstance(value, str):
            v = value.strip().lower()
            if v in ("true", "1", "yes", "y", "t"):
                return True
            if v in ("false", "0", "no", "n", "f"):
                return False
        return default

    # ------------------------------------------------------------------
    # CONFIG ENTRIES
    # ------------------------------------------------------------------
    def _get_config_entries(self, config_key: str) -> List[Dict[str, Any]]:
        try:
            if not self._raw_config:
                raise RuntimeError(self.RAW_CONFIG_NOT_LOADED_MSG)

            entries = self._raw_config.get("config_entries", [])

            if isinstance(entries, dict):
                entries = [entries]
            if not isinstance(entries, list):
                raise ValueError("Invalid 'config_entries' format from Verity API")

            filtered: List[Dict[str, Any]] = []
            for entry in entries:
                if str(entry.get("config_key")) != str(config_key):
                    continue

                filtered.append(
                    {
                        "config_id": entry.get("config_id"),
                        "config_key": entry.get("config_key"),
                        "service_name": entry.get("service_name"),
                        "config_payload": entry.get("config_payload", []),
                        "is_active": entry.get("is_active", True),
                        "created_at": entry.get("created_at"),
                        "updated_at": entry.get("updated_at"),
                    }
                )

            return filtered

        except Exception as e:
            self.logger.error(
                f"Failed while fetching config entries for app_id = {config_key}: {str(e)}"
            )
            traceback.print_exc()
            raise

    # ------------------------------------------------------------------
    # LOAD RAW CONFIG
    # ------------------------------------------------------------------
    def _load_raw_config(self, app_id: str) -> None:
        try:
            raw = fetch_config_from_verity(app_id, self.logger)
            if isinstance(raw, Dict) and "service_output" in raw:
                self._raw_config = raw["service_output"]
            else:
                self._raw_config = raw

            if not isinstance(self._raw_config, dict):
                raise ValueError("Raw config is not a dictionary")

        except Exception as e:
            self.logger.error(
                f"Failed while loading raw config for app_id={app_id}: {str(e)}"
            )
            traceback.print_exc()
            raise

    @staticmethod
    def _normalize_payload_list(config_payload: Any) -> List[Dict[str, Any]]:
        if isinstance(config_payload, dict):
            return [config_payload]
        if isinstance(config_payload, list):
            return config_payload
        return []

    def _collect_all_payload_blocks(
        self, config_entries: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        all_payload_blocks: List[Dict[str, Any]] = []
        for config_entry in config_entries:
            payload_blocks = self._normalize_payload_list(
                config_entry.get("config_payload", [])
            )
            all_payload_blocks.extend(payload_blocks)
        return all_payload_blocks

    # ------------------------------------------------------------------
    # BUILD GLOBAL CONFIG (Vision AI Batch uses one global config)
    # ------------------------------------------------------------------
    def _build_batch_config(
        self, config_payloads: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """
        Build a single global config for the Vision AI Batch service.
        
        Unlike per-device services, Vision AI Batch operates on ALL exchanges
        automatically, so we extract scheduler settings and alert type mappings
        from the first payload block.
        """
        if not config_payloads:
            raise ValueError("No config payload blocks found")

        # Use first payload block as the global config
        global_config = config_payloads[0]

        # Extract scheduler settings
        schedule_mode = global_config.get("schedule_mode", "cron")
        # ---- NORMALIZE schedule_mode (ADD THIS BLOCK) ----
        schedule_mode = str(schedule_mode).strip().lower()
        if schedule_mode not in ("cron", "interval"):
            schedule_mode = "cron"
        # --------------------------------------------------

        allowed_hours = global_config.get("allowed_hours", "5,12,21")
        if isinstance(allowed_hours, str):
            allowed_hours = [
                int(h.strip()) for h in allowed_hours.split(",") if h.strip()
            ]
        interval_minutes = int(global_config.get("interval_minutes", 5))
        max_runtime_seconds = int(global_config.get("max_runtime_seconds", 600))

        # Extract alert type mapping
        # Format: "uuid1:service1,uuid2:service2"
        alert_type_map = global_config.get(
            "alert_type_map",
            "5b0525da-108b-482f-9d8d-31850ebac9f9:crowd_counting,"
            "6dc6ac49-e5fb-49b3-9b35-b6a8d6601592:perimeter_breach"
        )

        service_keywords = global_config.get(
            "service_keywords",
            "crowd_counting:crowd_counting,perimeter_breach:perimeter_breach"
        )

        # RabbitMQ settings
        rabbitmq_host = global_config.get("rabbitmq_host", "localhost")
        rabbitmq_port = int(global_config.get("rabbitmq_port", 15672))
        rabbitmq_user = global_config.get("rabbitmq_user", "guest")
        rabbitmq_password = global_config.get("rabbitmq_password", "guest")

        # MinIO settings (optional, usually from env)
        minio_bucket = global_config.get("minio_bucket", "annotated-frames")

        return {
            "schedule_mode": schedule_mode,
            "allowed_hours": allowed_hours,
            "interval_minutes": interval_minutes,
            "max_runtime_seconds": max_runtime_seconds,
            "alert_type_map": alert_type_map,
            "service_keywords": service_keywords,
            "rabbitmq_host": rabbitmq_host,
            "rabbitmq_port": rabbitmq_port,
            "rabbitmq_user": rabbitmq_user,
            "rabbitmq_password": rabbitmq_password,
            "minio_bucket": minio_bucket,
        }

    # ------------------------------------------------------------------
    # MAIN ENTRYPOINT
    # ------------------------------------------------------------------
    def get_configuration(self, app_id: str) -> Dict[str, Any]:
        """
        Fetch configuration for Vision AI Batch service.
        
        Returns a single global config instead of per-device configs,
        since the batch service automatically discovers and processes
        ALL active exchanges.
        
        Returns:
            {
                "app_id": "...",
                "devices": [
                    {
                        "device_id": "global_batch_config",
                        "device_parameters": {
                            "Location_timezone": "UTC",
                            "App_config": {
                                "schedule_mode": "interval",
                                "allowed_hours": "5,12,21",
                                "interval_minutes": 5,
                                "max_runtime_seconds": 600,
                                "alert_type_map": "...",
                                "service_keywords": "...",
                                "rabbitmq_host": "...",
                                "rabbitmq_port": 5672,
                                "rabbitmq_user": "...",
                                "rabbitmq_password": "...",
                                "minio_bucket": "vision-ai-annotated"
                            }
                        },
                        "Alert_list": []
                    }
                ]
            }
        """
        try:
            self._load_raw_config(app_id)

            config_entries = self._get_config_entries(app_id)
            if not config_entries:
                raise ValueError(f"No configuration found for app_id: {app_id}")

            all_payload_blocks = self._collect_all_payload_blocks(config_entries)
            if not all_payload_blocks:
                raise ValueError("No config payload blocks found")

            # Build single global config
            batch_config = self._build_batch_config(all_payload_blocks)

            # Return in standard format expected by app.py
            # (single "device" representing global batch config)
            return {
                "app_id": app_id,
                "devices": [
                    {
                        "device_id": "global_batch_config",
                        "device_parameters": {
                            "Location_timezone": "UTC",  # Always UTC for batch processing
                            "App_config": batch_config,
                        },
                        "Alert_list": [],  # Not used by batch service
                    }
                ],
            }

        except Exception as e:
            self.logger.error(
                f"Failed while collecting config for app_id={app_id}: {str(e)}"
            )
            traceback.print_exc()
            raise


# ------------------------------------------------------------------
# QUICK FETCH HELPER (for backward compatibility)
# ------------------------------------------------------------------
def quick_fetch(app_id: str, logger, print_output: bool = False) -> Dict[str, Any]:
    """
    Convenience function to fetch config in one call.
    
    Usage:
        from src.config_service.config_runner import quick_fetch
        config = quick_fetch("my_app_id", logger)
    """
    service = ConfigurationService(logger)
    config = service.get_configuration(app_id)
    
    if print_output:
        import json
        print(json.dumps(config, indent=2))
    
    return config