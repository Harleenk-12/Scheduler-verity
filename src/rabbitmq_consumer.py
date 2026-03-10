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
# Description   : Module to enable consumption of messages from VisionAI service.
# Able to start and stop consumption of messages from a defined RMQ queue.
# -----------------------------------------------------------------------------
# Dependencies  :
# [RMQ]

# -----------------------------------------------------------------------------
# Copyright (c) 2024 Centific. All rights reserved.
# Licensed under the Centific proprietary license. Unauthorized copying of this
# file, via any medium, is strictly prohibited.
# -----------------------------------------------------------------------------
# -----------------------------------------------------------------------------
# Change Log:
# -----------------------------------------------------------------------------
# Date          | Author       | Version    | Description
# -----------------------------------------------------------------------------
#
# -----------------------------------------------------------------------------

# -----------------------------------------------------------------------------
# Function Definitions and Implementation
# -----------------------------------------------------------------------------

from __future__ import annotations

import base64
import json
import threading
import time
from typing import Any, Callable, Dict, Optional

import pika
from pika.exceptions import AMQPError

from src.constants import AppConfig


def base64_to_image(base64_string: str, output_path: str = None) -> bytes:
    """
    Convert a base64 string back to raw image bytes or save to file.

    Args:
        base64_string (str): The base64-encoded image string.
        output_path (str, optional): Path to save the decoded image file.
                                     If None, returns bytes only.

    Returns:
        bytes: Raw decoded image bytes.
    """
    image_bytes = base64.b64decode(base64_string)
    if output_path:
        with open(output_path, "wb") as f:
            f.write(image_bytes)
    return image_bytes


class RabbitMQConsumerService:
    """
    Consolidated RabbitMQ consumer service with exchange binding

    - Reads queue/host/port/user/pass from app.config
    - Declares exchange + queue, then binds
    - Deserializes messages as JSON
    - Background thread with graceful shutdown
    """

    def __init__(
        self,
        host,
        username,
        password,
        logger,
        handler,
        trace_id,
        rabbitmq_port=5672,
    ):
        self._host = host
        self._port = rabbitmq_port
        self._user = username
        self._password = password
        self.logger = logger
        self.log_handler = handler
        self.trace_id = trace_id
        self._running = False
        self._last_debug_log_ts = 0
        self.app_config = AppConfig()
        self._lock = threading.RLock()
        self._thread: Optional[threading.Thread] = None
        self._shutdown_event = threading.Event()
        self._connection: Optional[pika.BlockingConnection] = None
        self._channel: Optional[pika.adapters.blocking_connection.BlockingChannel] = (
            None
        )

    def set_exchange_n_callback(
        self, callback: Callable[[Dict[str, Any]], None], exchange_name: str
    ):
        self.callback = callback
        self._queue = f"{exchange_name}_queue"
        self._exchange = exchange_name  # e.g. "camera1_1"
        self._exchange_type = "fanout"

    # ------------------------------------------------------------------ #
    # Lifecycle
    # ------------------------------------------------------------------ #
    def start(self) -> None:
        with self._lock:
            if self._running:
                self.logger.warning(
                    "RabbitMQConsumerService.start() called but already running."
                )
                return
            self._shutdown_event.clear()
            self._thread = threading.Thread(
                target=self._consume_loop, name="RabbitMQConsumerThread", daemon=True
            )
            self._running = True
            self._thread.start()
            self.logger.info("RabbitMQ consumer thread started.")

    def stop(self, timeout: float = 5.0) -> None:
        with self._lock:
            if not self._running:
                self.logger.info(
                    "RabbitMQConsumerService.stop() called but not running."
                )
                return

            self.logger.info("Stopping RabbitMQ consumer service...")
            self._running = False
            self._shutdown_event.set()

            try:
                if self._channel and self._channel.is_open:
                    self._channel.stop_consuming()
                if self._connection and self._connection.is_open:
                    self._connection.close()
            except Exception as e:
                self.logger.error("Error closing RabbitMQ connection: %s", str(e))

            if self._thread and self._thread.is_alive():
                if threading.current_thread() != self._thread:
                    self._thread.join(timeout=timeout)
                    if self._thread.is_alive():
                        self.logger.error(
                            "RabbitMQ consumer thread did not terminate within timeout."
                        )
                else:
                    self.logger.warning(
                        "stop() called from consumer thread, skipping join()"
                    )

            self._thread = None
            self._connection = None
            self._channel = None
            self.logger.info("RabbitMQ consumer service stopped.")

    def is_running(self) -> bool:
        with self._lock:
            return self._running

    def _send_reply(self, reply_to_queue: str, body: str):
        """
        Sends a reply message using a new, isolated connection/channel.
        This ensures thread safety and prevents interference with the main consumer channel.
        """
        try:
            # Create a new, temporary connection for publishing
            temp_conn = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=self._host,
                    credentials=pika.PlainCredentials(self._user, self._password),
                )
            )
            temp_channel = temp_conn.channel()

            temp_channel.basic_publish(
                exchange="",  # Publish directly to the queue (default exchange)
                routing_key=reply_to_queue,
                body=body.encode("utf-8"),
            )
            temp_conn.close()
            self.logger.info(f"Sent reply '{body}' to {reply_to_queue}")
        except Exception as e:
            self.logger.error(
                f"Failed to send RMQ reply to {reply_to_queue}: {e}", exc_info=True
            )

    def handle_command(self, ch, method, properties, command, device_id):
        cmd_lower = command.lower()
        reply_to = getattr(properties, "reply_to", None)

        if cmd_lower == "status_query":
            if reply_to:
                self._send_reply(reply_to, "CONFIRM_RUNNING")

            ch.basic_ack(delivery_tag=method.delivery_tag)
            self.logger.info("Handled STATUS_QUERY. Consumer remains active.")
            return True

        if cmd_lower == "stop":
            if reply_to:
                self._send_reply(reply_to, "STOP_ACK")

            ch.basic_ack(delivery_tag=method.delivery_tag)
            self.logger.info("Stop command received via message.")
            self._shutdown_event.set()

            try:
                if self._channel and self._channel.is_open:
                    self._channel.stop_consuming()
                if self._connection and self._connection.is_open:
                    self._connection.close()

                self._running = False
                self.logger.info(
                    "VisionBatch consumer stopped for device_id=%s",
                    device_id,
                )
            except Exception as e:
                self.logger.warning("Error stopping consumer: %s", e)

            return True

        return False

    def handle_incoming_message(self, ch, method, properties, body):
        try:
            message = json.loads(body.decode("utf-8"))
            now = time.time()
            interval = getattr(self.app_config, "activity_log_time", 60)

            if now - self._last_debug_log_ts >= interval:
                self.logger.debug("Received message keys: %s", list(message.keys()))
                self._last_debug_log_ts = now
            command = message.get("command")
            device_id = message.get("device_id")

            if isinstance(command, str):
                if self.handle_command(ch, method, properties, command, device_id):
                    return
            frame_base64 = message.get("frame_base64")
            if frame_base64:
                try:
                    base64.b64decode(frame_base64)
                except Exception:
                    self.logger.warning("Invalid base64 frame received — dropping message")
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    return

            # Normal message processing
            self.callback(message)
            ch.basic_ack(delivery_tag=method.delivery_tag)

        except Exception as processing_error:
            self.logger.error("Message processing failed: %s", str(processing_error))
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    # ------------------------------------------------------------------ #
    # Internal
    # ------------------------------------------------------------------ #
    def _consume_loop(self) -> None:
        self.logger.info("RabbitMQ consumption loop starting...")
        try:
            credentials = pika.PlainCredentials(self._user, self._password)
            params = pika.ConnectionParameters(
                host=self._host,
                port=self._port,
                credentials=credentials,
                heartbeat=60,
                blocked_connection_timeout=30,
            )
            self._connection = pika.BlockingConnection(params)
            self._channel = self._connection.channel()

            # Declare exchange + queue + binding
            self._channel.exchange_declare(
                exchange=self._exchange, exchange_type=self._exchange_type, durable=True
            )
            self._channel.queue_declare(
                queue=self._queue,
                exclusive=True,
                auto_delete=True,
                arguments={
                    "x-message-ttl": 10000,
                    "x-max-length": 1000,
                    "x-overflow": "drop-head",
                    "x-consumer-timeout": 10000,
                },
            )
            self._channel.queue_bind(exchange=self._exchange, queue=self._queue)
            self._channel.basic_qos(prefetch_count=10)

            def on_message(ch, method, properties, body):
                self.handle_incoming_message(ch, method, properties, body)

            self._consumer_tag = self._channel.basic_consume(
                queue=self._queue,
                on_message_callback=on_message,
                auto_ack=False,
            )

            self.logger.info("RabbitMQ consumer connected. Waiting for messages...")

            while self._running and not self._shutdown_event.is_set():
                if not self._connection or not self._connection.is_open:
                    self.logger.warning("Connection closed. Exiting consume loop.")
                    break

                if not self._channel or not self._channel.is_open:
                    self.logger.warning("Channel closed. Exiting consume loop.")
                    break

                try:
                    self._connection.process_data_events(time_limit=1)
                except Exception as e:
                    self.logger.error(f"Error while processing events: {e}")
                    break

        except AMQPError as ae:
            self.logger.error("RabbitMQ error: %s", str(ae))
        except Exception as e:
            self.logger.error("Unexpected error in RabbitMQ consume loop: %s", str(e))
        finally:
            try:
                if self._connection and self._connection.is_open:
                    self._connection.close()
            except Exception:
                pass
            self._connection = None
            self._channel = None
            self.logger.info("RabbitMQ consumption loop ended.")

    # ------------------------------------------------------------------ #
    # Context manager sugar
    # ------------------------------------------------------------------ #
    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.stop()
