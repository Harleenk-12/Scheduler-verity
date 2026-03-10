import logging
from typing import Any, Dict

import requests  # type: ignore
from loop_common_utils.helpers import is_ssl_verification_enabled

from src.environment import Config

logger = logging.getLogger(__name__)


def _build_aidf_payload(
    app_id: str,
    device_id: str,
    command: str,
) -> Dict[str, Any]:
    """
    Build AIDF-compliant payload structure.
    """

    if command not in {"start", "stop", "status"}:
        raise ValueError(f"Invalid command: {command}")

    return {
        "input_payload": {
            "app_id": {
                "value": app_id,
                "data_type": "string",
                "is_mandatory": "Y",
                "default_value": "",
                "allowed_values": [],
                "source_from": "runtime",
            },
            "device_id": {
                "value": device_id,
                "data_type": "string",
                "is_mandatory": "Y",
                "default_value": "",
                "allowed_values": [],
                "source_from": "runtime",
            },
            "command": {
                "value": command,
                "data_type": "string",
                "is_mandatory": "Y",
                "default_value": "start",
                "allowed_values": ["start", "stop", "status"],
                "source_from": "runtime",
            },
        },
        "payload_setup": {
            "input_parameters": []
        },
    }


def start_pipeline_instance(
    url: str,
    command: str = "start",
    device_id: str = "scheduler",   # ← CHANGE
) -> Dict[str, Any]:

    logger.info("Starting pipeline instance")

    app_id = getattr(Config, "PIPELINE_APP_ID", "Scheduler")
    token = getattr(Config, "ADMIN_USER_TOKEN", None)

    payload = _build_aidf_payload(app_id, device_id, command)

    logger.debug(
    "Pipeline payload | app_id=%s | device_id=%s | command=%s",
    app_id,
    device_id,
    command,
)

    headers = {
    "Content-Type": "application/json",
    "Is-Internal": "True",
}

    if token:
        headers["Authorization"] = f"Bearer {token}"

    logger.info(
        "Calling pipeline API | url=%s | app_id=%s | command=%s",
        url,
        app_id,
        command,
    )

    try:
        resp = requests.post(
            url,
            json=payload,
            headers=headers,
            verify=is_ssl_verification_enabled(),
            timeout=15,
        )

        logger.info(
            "Pipeline response | status_code=%s | ok=%s",
            resp.status_code,
            resp.ok,
        )

    except Exception as e:
        logger.exception("Pipeline request failed")
        return {"ok": False, "error": str(e)}

    try:
        data = resp.json()
    except Exception:
        data = {"raw_text": resp.text}

    return {
        "ok": resp.ok,
        "status_code": resp.status_code,
        "response": data,
        "url": url,
    }