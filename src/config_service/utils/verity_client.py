import json
from typing import Any, Dict

import requests  # type: ignore
from loop_common_utils.helpers import is_ssl_verification_enabled

from src.config_service.utils.generate_token import JWTManager
from src.config_service.utils.retry import RetryManager, RetryPresets
from src.environment import Config

_api_retry_config = RetryPresets.api_calls()
_api_retry_manager = RetryManager(_api_retry_config)


def _do_config_request(app_id: str, logger) -> Dict[str, Any]:
    """
    Single HTTP call to Verity App Services to fetch config for a given app_id.
    Synchronous function (wrapped with RetryManager).
    """
    base_url = getattr(Config, "VERITY_CONFIG_BASE_URL", None)
    endpoint = getattr(Config, "VERITY_CONFIG_ENDPOINT", "/api/config")
    system_email = getattr(Config, "SYSTEM_EMAIL", "system@verity.local")

    if not base_url:
        raise ValueError(
            "VERITY_CONFIG_BASE_URL is not configured in environment.Config"
        )

    url = base_url.rstrip("/") + endpoint

    token = JWTManager.generate_token(system_email)
    trace_id = JWTManager.generate_trace_id()

    headers = {
        "Authorization": f"Bearer {token}",
        "Trace-ID": trace_id,
        "Content-Type": "application/json",
        "Is-Internal": "True",
        "Src-System": "verity",
    }

    payload = {
        "parameters": {
            "command": "get_config_entry",
            "commandinputjson": {"module": "confighub", "config_keys": [app_id]},
        }
    }

    logger.info(
        f"Calling Verity config API | url={url} app_id={app_id} trace_id={trace_id}"
    )

    resp = requests.post(
        url,
        json=payload,
        headers=headers,
        timeout=240,
        verify=is_ssl_verification_enabled(),
    )
    logger.info(
        f"Verity config API response | status={resp.status_code} app_id={app_id} trace_id={trace_id}"
    )

    resp.raise_for_status()

    try:
        data = resp.json()
    except json.JSONDecodeError:
        logger.error(
            f"Config API returned non-JSON response | {resp.text[:500]} app_id={app_id} trace_id={trace_id}"
        )
        raise

    logger.debug(f"Config API response JSON keys={list(data.keys())}")
    return data


def fetch_config_from_verity(app_id: str, logger) -> Dict[str, Any]:
    """
    Public entrypoint for config_service to fetch config via Verity API.
    Uses RetryManager around _do_config_request.
    """

    def _wrapped() -> Dict[str, Any]:
        return _do_config_request(app_id, logger)

    return _api_retry_manager.execute_sync(_wrapped)


def _do_device_request(device_id: str, logger) -> Dict[str, Any]:
    """
    Single HTTP call to Verity App Services to fetch details for a given device_id.
    Same base URL + endpoint, but payload uses the 'get_device' command.
    """
    base_url = getattr(Config, "VERITY_CONFIG_BASE_URL", None)
    endpoint = getattr(Config, "VERITY_CONFIG_ENDPOINT", "/api/config")
    system_email = getattr(Config, "SYSTEM_EMAIL", "system@verity.local")

    if not base_url:
        raise ValueError(
            "VERITY_CONFIG_BASE_URL is not configured in environment.Config"
        )

    url = base_url.rstrip("/") + endpoint

    token = JWTManager.generate_token(system_email)
    trace_id = JWTManager.generate_trace_id()

    headers = {
        "Authorization": f"Bearer {token}",
        "Trace-ID": trace_id,
        "Content-Type": "application/json",
        "Is-Internal": "True",
        "Src-System": "verity",
    }

    payload = {
        "parameters": {
            "command": "get_device",
            "commandinputjson": {
                "module": "devices",
                "device_id": device_id,
            },
        }
    }

    logger.info(
        f"Calling Verity get_device API | url={url} device_id={device_id} trace_id={trace_id}"
    )
    logger.debug(f"get_device payload | device_id={device_id} payload={payload}")

    resp = requests.post(
        url,
        json=payload,
        headers=headers,
        timeout=240,
        verify=is_ssl_verification_enabled(),
    )

    logger.info(
        f"Verity get_device API response | status={resp.status_code} device_id={device_id} trace_id={trace_id}"
    )
    resp.raise_for_status()

    try:
        data = resp.json()
    except json.JSONDecodeError:
        logger.error(
            f"get_device API returned non-JSON response | {resp.text[:500]} device_id={device_id} trace_id={trace_id}"
        )
        raise

    logger.debug(f"get_device API response keys={list(data.keys())}")
    return data


def fetch_device_from_verity(device_id: str, logger) -> Dict[str, Any]:
    """
    Public helper to fetch a single device from Verity via get_device.
    Wrapped with RetryManager just like fetch_config_from_verity.
    """

    def _wrapped() -> Dict[str, Any]:
        return _do_device_request(device_id, logger)

    return _api_retry_manager.execute_sync(_wrapped)
