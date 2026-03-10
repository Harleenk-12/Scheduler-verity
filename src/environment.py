# -----------------------------------------------------------------------------
# Centific AIDF Platform - Code Documentation
# -----------------------------------------------------------------------------
# Epic ID       :
# Story ID      :
# Module        : Crowd Counting
# Author        : Vishal Kumar
# Created Date  : 09-10-2025
# Last Modified :
# Version       : 1
# -----------------------------------------------------------------------------
# Description   : Environment variable loader for the Vision AI Batch app.
#                 Supports LOCAL (.env / local_config.ini) and non-LOCAL
#                 (Azure App Config + Key Vault) environments.
# -----------------------------------------------------------------------------

from __future__ import annotations

import configparser
import os

from dotenv import load_dotenv

load_dotenv()

ENV = os.getenv("ENVIRONMENT", "LOCAL")

# ---------------------------------------------------------------------------
# Thin loader – falls back gracefully when loop_common_utils is absent
# ---------------------------------------------------------------------------

class _ConfigLoader:
    """
    Loads all settings from:
      • LOCAL  → local_config.ini  (checked in for dev convenience)
      • Other  → Azure App Config + Key Vault via loop_common_utils
    """

    def __init__(self):
        self.settings: dict = {}
        self._ini = configparser.ConfigParser()
        self._ini.optionxform = str

        # Connection strings returned by Key Vault (or .env overrides)
        self.rabbitmq_connection: str = ""
        self.minio_connection: str = ""
        self.config_connection: dict = {}
        self.autostart_connection: dict = {}

        if ENV != "LOCAL":
            self._load_from_app_config()
        else:
            self._load_from_ini()

        self._load_connections()

    # ------------------------------------------------------------------
    def _load_from_ini(self):
        ini_path = os.path.join(os.path.dirname(__file__), "local_config.ini")
        if os.path.exists(ini_path):
            self._ini.read(ini_path)
            for section in self._ini.sections():
                for key, val in self._ini.items(section):
                    self.settings[key] = val
        else:
            # Fallback: read everything from environment variables
            self.settings = dict(os.environ)

    def _load_from_app_config(self):
        try:
            from loop_common_utils.config_loader import get_config_keys  # type: ignore

            trim_prefixes = [
                "Common.Be.",
                "PaasInfra.Be.",
                "DataMarketPlace.Be.",
                "Datahub.Be.",
                "Modalfoundry.Be.",
            ]
            self._app_config_client = get_config_keys(trim_prefixes)
            # Mirror settings dict so get() works uniformly
            self.settings = self._app_config_client
        except ImportError:
            # Graceful degradation when running outside the platform
            self.settings = dict(os.environ)

    # ------------------------------------------------------------------
    def _load_connections(self):
        """
        Pull connection strings from Key Vault (non-LOCAL) or env vars (LOCAL).

        Expected formats
        ----------------
        RABBITMQ-CONN  →  "host:<host>;username:<user>;password:<pass>"
        MINIO-CONN     →  "host:<host>;accesskey:<key>;secretkey:<secret>"
        """
        if ENV != "LOCAL":
            try:
                from loop_common_utils.key_vault_config import KeyVaultFetcher  # type: ignore

                kv = KeyVaultFetcher()
                self.rabbitmq_connection = kv.get("RABBITMQ-CONN") or ""
                self.minio_connection = kv.get("MINIO-CONN") or ""
                self.config_connection = kv.get("CONFIG_SERVICE") or {}
                self.autostart_connection = kv.get("AUTOSTART-CONN") or {}
                return
            except (ImportError, Exception):
                pass  # Fall through to env-var parsing below

        # LOCAL / fallback: read from environment variables directly
        self.rabbitmq_connection = os.getenv("RABBITMQ_CONN", "host:localhost;username:minioadmin;password:minioadmin")
        self.minio_connection = os.getenv("MINIO_CONN", "host:localhost;accesskey:minioadmin;secretkey:minioadmin")
        self.config_connection = {
            "VERITY_CONFIG_BASE_URL": os.getenv("VERITY_CONFIG_BASE_URL", ""),
            "VERITY_CONFIG_ENDPOINT": os.getenv("VERITY_CONFIG_ENDPOINT", ""),
            "SYSTEM_EMAIL": os.getenv("SYSTEM_EMAIL", ""),
        }
        self.autostart_connection = {
            "SCHEDULER_URL": os.getenv("SCHEDULER_URL", ""),
            "ADMIN_USER_TOKEN": os.getenv("ADMIN_USER_TOKEN", ""),
        }

    # ------------------------------------------------------------------
    def get(self, key: str, default=None):
        if ENV != "LOCAL" and hasattr(self, "_app_config_client"):
            return self._app_config_client.get(key, default)
        return self.settings.get(key, default)

    @staticmethod
    def _parse_conn(conn_str: str, index: int) -> str:
        """Extract value from 'key:value;key:value;…' at position *index*."""
        try:
            return conn_str.split(";")[index].split(":", 1)[1]
        except (IndexError, ValueError):
            return ""


# ---------------------------------------------------------------------------
# Singleton loader
# ---------------------------------------------------------------------------
_loader = _ConfigLoader()


# ---------------------------------------------------------------------------
# Public Config – import this everywhere
# ---------------------------------------------------------------------------

class Config:
    """
    Flat namespace of all runtime configuration values.

    Usage
    -----
    >>> from env import Config
    >>> Config.RABBITMQ_HOST
    'localhost'
    """

    # RabbitMQ
    RABBITMQ_HOST: str = _ConfigLoader._parse_conn(_loader.rabbitmq_connection, 0)
    RABBITMQ_DEFAULT_USER: str = _ConfigLoader._parse_conn(_loader.rabbitmq_connection, 1)
    RABBITMQ_DEFAULT_PASS: str = _ConfigLoader._parse_conn(_loader.rabbitmq_connection, 2)
    RABBITMQ_PORT: int = int(os.getenv("RABBITMQ_PORT", "5672"))

    # MinIO
    MINIO_HOST: str = _ConfigLoader._parse_conn(_loader.minio_connection, 0)
    MINIO_ROOT_USER: str = _ConfigLoader._parse_conn(_loader.minio_connection, 1)
    MINIO_ROOT_PASS: str = _ConfigLoader._parse_conn(_loader.minio_connection, 2)
    MINIO_PORT: int = int(os.getenv("MINIO_PORT", "9000"))
    MINIO_BUCKET: str = os.getenv("MINIO_BUCKET", "annotated-frames")

    # Scheduler windows (hours, 24-h clock)
    ALLOWED_HOURS: set = {5, 12, 21}                    # 05:00, 12:00, 21:00
    MAX_RUNTIME_SECONDS: int = int(os.getenv("MAX_RUNTIME_SECONDS", "600"))
    VISION_AI_EXCHANGE: str = os.getenv("VISION_AI_EXCHANGE", "vision_ai_exchange")

    # Service / pipeline metadata
    PIPELINE_APP_ID: str = "Scheduler"
    VERITY_CONFIG_BASE_URL: str = _loader.config_connection.get("VERITY_CONFIG_BASE_URL", "")
    VERITY_CONFIG_ENDPOINT: str = _loader.config_connection.get("VERITY_CONFIG_ENDPOINT", "")
    SYSTEM_EMAIL: str = _loader.config_connection.get("SYSTEM_EMAIL", "")
    PIPELINE_INSTANCE_URL: str = _loader.autostart_connection.get("SCHEDULER_URL", "")
    ADMIN_USER_TOKEN: str = _loader.autostart_connection.get("ADMIN_USER_TOKEN", "")
    
    # ------------------------------------------------------------------
# AIDF Compatibility (required by ai_service_common_utils)
# ------------------------------------------------------------------

    INFRA_HOST_URL: str = os.getenv("INFRA_HOST_URL", "http://localhost")

# ------------------------------------------------------------------
# ELK / Observability
# ------------------------------------------------------------------

    ELK_INDEX_NAME: str = _loader.get("ELK_INDEX_NAME", "vision-ai-logs")

    ELKS_HOST_CONNECTION_STRING: str = _loader.get(
        "ELKS_HOST_CONNECTION_STRING", ""
    )

    MAX_THREAD_WORKERS: int = int(
        _loader.get("MAX_THREAD_WORKERS", "4")
    )

    STORAGE_LOGGER_RESOURCE: str = _loader.get(
        "STORAGE_LOGGER_RESOURCE", ""
    )

    # ------------------------------------------------------------------
    # Storage Logger (Required by AIDF Execution Logger)
    # ------------------------------------------------------------------

    STORAGE_LOGGER_CONNECTION_STRING: str = _loader.get(
        "STORAGE_LOGGER_CONNECTION_STRING",
        ""
    )

    STORAGE_LOGGER_BASE_CONTAINER_STRING: str = _loader.get(
        "STORAGE_LOGGER_BASE_CONTAINER_STRING",
        ""
    )
    # Parse ELK connection if present
    _elks_parts = ELKS_HOST_CONNECTION_STRING.split()

    if len(_elks_parts) == 3:
        ELKS_HOST, ELKS_USERNAME, ELKS_PASSWORD = _elks_parts
    else:
        ELKS_HOST, ELKS_USERNAME, ELKS_PASSWORD = "", "", ""

    # Logging
    LOG_LEVEL: str = _loader.get("LOG_LEVEL", "INFO")

    # Environment tag
    ENV: str = ENV

    @classmethod
    def load(cls):
        """
        No-op hook kept for backward compatibility.
        Config values are resolved at import time via the singleton loader.
        """
        pass

    @classmethod
    def summary(cls) -> str:
        """Return a safe (no secrets) summary string for startup logging."""
        return (
            f"ENV={cls.ENV} | "
            f"RabbitMQ={cls.RABBITMQ_HOST}:{cls.RABBITMQ_PORT} "
            f"exchange={cls.VISION_AI_EXCHANGE} | "
            f"MinIO={cls.MINIO_HOST}:{cls.MINIO_PORT} "
            f"bucket={cls.MINIO_BUCKET} | "
            f"AllowedHours={sorted(cls.ALLOWED_HOURS)}"
        )