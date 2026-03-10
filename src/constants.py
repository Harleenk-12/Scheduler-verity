from enum import Enum

from pydantic_settings import BaseSettings


class AppConfig(BaseSettings):
    """
    Application configuration with environment variable fallback.
    All configurations can be overridden via environment variables or .env file.
    """

    elk_index_name: str = "scheduler"
    rabbitmq_alert_exchange_name: str = "alerts_exchange"
    rabbitmq_alert_routing_key: str = "alerts.create"
    minio_bucket: str = "annotated-frames"
    activity_log_time: int = 60


class LoadConfig:
    def __init__(self):
        self.config = AppConfig()

    def get_config(self):
        return {
            "elk_index_name": self.config.elk_index_name,
            # "timezone": self.config.timezone
        }


class APPLICATION_DATABASE(Enum):
    insert_schema_name = "data_studio"
    filter_table_name = "ai_service_deploy_info"
    insert_table_name = "ai_data_catalog"
    workspace_id_table_name = "project_environments"
    workspace_table_name = "workspaces"
    project_table_name = "projects"
    environment_table_name = "workspace_environments"
    temp_no = 0.7
    limit = 50
    model_name = "gpt-4"
    t_duration = "00:03:00"
    max_columns = 20


class ELK_INDEX(Enum):
    ELK_INDEX_NAME = "scheduler"


class APP_CONSTANTS:
    """Application-wide constants that don't change across environments."""

    # Default values for database connection pool
    DEFAULT_DB_POOL_SIZE = 10
    DEFAULT_DB_MAX_OVERFLOW = 20
    DEFAULT_DB_POOL_TIMEOUT = 30
    DEFAULT_DB_POOL_RECYCLE = 3600

    # Default application settings
    DEFAULT_APP_HOST = "0.0.0.0"
    DEFAULT_APP_PORT = 5001
    DEFAULT_MAX_THREAD_WORKERS = 8

    # Default log level
    DEFAULT_LOG_LEVEL = "INFO"

    # JWT Defaults (algorithm and role name only, no secrets)
    DEFAULT_JWT_ALGORITHM = "RS256"
    DEFAULT_ROLE_NAME = "readonlyuser"

    # Database defaults
    DEFAULT_DB_HOST = "localhost"
    DEFAULT_DB_PORT = "5432"

    # Application settings (static across all environments)
    APPLICATION_NAME = "verity-app-services"
    APP_NAME = "verity-app-services"  # Service name (never changes)
    DEFAULT_TIMEZONE = "UTC"

    # Audit fields defaults
    DEFAULT_CREATED_BY_NAME = "system"
    DEFAULT_UPDATED_BY_NAME = "system"

    # CORS defaults (static across environments)
    DEFAULT_CORS_METHODS = ["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"]
    DEFAULT_CORS_HEADERS = [
        "Content-Type",
        "Authorization",
        "X-Requested-With",
        "Accept",
        "Origin",
    ]

    # API timeouts (static across environments)
    DEFAULT_ALERTS_API_TIMEOUT = 30  # seconds

    # Environment names as string constants
    ENVIRONMENT_LOCAL = "LOCAL"
    ENVIRONMENT_DEVELOPMENT = "DEVELOPMENT"
    ENVIRONMENT_PRODUCTION = "PRODUCTION"

    MISSING_SECRETS = "One or more required secrets are missing from the configuration."
    


# API Response Constants
class API_CONSTANTS:
    """Constants for API responses and status codes."""

    # Execution status values
    EXECUTION_STATUS_SUCCESS = "success"
    EXECUTION_STATUS_FAILURE = "failure"

    # Default messages
    DEFAULT_SUCCESS_MESSAGE = "Operation successful"
    DEFAULT_ERROR_MESSAGE = "Operation failed"
    ERROR_STATUS_MESSAGE = "Bad Request"
    SERVER_ERROR_MESSAGE = "Server Error"
    NOT_FOUND_MESSAGE = "Not Found"
    ALREADY_EXISTS_ERROR = "already exists"
    UNKNOWN_ERROR_MESSAGE = "Unknown Type"
    # HTTP Status Codes
    HTTP_OK = 200
    HTTP_CREATED = 201
    HTTP_BAD_REQUEST = 400
    HTTP_UNAUTHORIZED = 401
    HTTP_FORBIDDEN = 403
    HTTP_NOT_FOUND = 404
    HTTP_CONFLICT = 409
    HTTP_INTERNAL_SERVER_ERROR = 500
    HTTP_SERVICE_UNAVAILABLE = 503


class SECURITY_CONSTANTS:
    """Security-related constants."""

    # JWT Claims
    JWT_CLAIM_PREFERRED_USERNAME = "preferred_username"
    JWT_CLAIM_EMAIL = "email"
    JWT_CLAIM_AUD = "aud"
    JWT_CLAIM_ISS = "iss"
    JWT_CLAIM_EXP = "exp"

    # Authentication
    DEV_AUDIT_CONTEXT = "system"


class FILE_STORAGE_CONSTANTS:
    MAX_DOWNLOAD_FILE_SIZE = 100 * 1024 * 1024
    CHUNK_SIZE = 1024 * 1024


class DB_CONSTANTS:
    CREATED_AT_FIELD = "created_at"
    CREATED_BY_FIELD = "created_by"
    UPDATED_AT_FIELD = "updated_at"
    UPDATED_BY_FIELD = "updated_by"
    SYSTEM_USER = "system"


# Logging Constants
class LOGGING_CONSTANTS:
    """Logging-related constants."""

    # Log levels
    LOG_LEVEL_INFO = "INFO"
    LOG_LEVEL_ERROR = "ERROR"
    LOG_LEVEL_DEBUG = "DEBUG"
    LOG_LEVEL_WARNING = "WARNING"

    # Log formats
    LOG_FORMAT_DATETIME = "%Y-%m-%d %H:%M:%S.%f"

    # HIL (Human-in-Loop) metrics default values
    HIL_SEND_DEFAULT = 0
    HIL_RECEIVED_DEFAULT = 0
    HIL_PENDING_DEFAULT = 0


# Notification Constants
class NOTIFICATION_CONSTANTS:
    """Notification-related constants."""

    class EVENT_TYPES(Enum):
        ALERT_CREATED = "alert.created"

    class SERVICE_TYPES(Enum):
        ALERTS = "alerts"
