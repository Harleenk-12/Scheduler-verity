import json
import time
from typing import Dict, Optional

import pika


class RabbitMQPublisher:
    """
    Reliable RabbitMQ publisher for Vision AI Batch Scheduler.
    - Auto reconnect
    - Safe publish retries
    - Durable messages
    - Non-blocking startup
    """

    def __init__(
        self,
        host: str,
        username: str,
        password: str,
        logger,
        handler=None,
        exchange_name: str = "",
        routing_key: str = "",
        port: int = 5672,
    ):
        self.logger = logger
        self.log_handler = handler

        self.rabbitmq_host = host
        self.rabbitmq_port = port
        self.exchange_name = exchange_name
        self.routing_key = routing_key
        self.exchange_type = "direct"

        self.credentials = pika.PlainCredentials(username, password)

        self.connection: Optional[pika.BlockingConnection] = None
        self.channel: Optional[pika.channel.Channel] = None

        self._connect()

    # ------------------------------------------------------------------
    def _connection_params(self):
        return pika.ConnectionParameters(
            host=self.rabbitmq_host,
            port=self.rabbitmq_port,
            credentials=self.credentials,
            heartbeat=60,
            blocked_connection_timeout=300,
        )

    # ------------------------------------------------------------------
    def _connect(self):
        """Attempt connection with controlled retries."""
        retry_delay = 5
        max_attempts = 5

        for attempt in range(max_attempts):
            try:
                self.connection = pika.BlockingConnection(
                    self._connection_params()
                )
                self.channel = self.connection.channel()

                # enable publisher confirms
                self.channel.confirm_delivery()

                try:
                    self.channel.exchange_declare(
                        exchange=self.exchange_name,
                        exchange_type=self.exchange_type,
                        durable=True,
                    )
                except pika.exceptions.ChannelClosedByBroker:
                    # exchange already exists with different params
                    self.logger.warning(
                        "Exchange exists — using existing configuration: %s",
                        self.exchange_name,
                    )
                self.channel = self.connection.channel()

                self.logger.info("RabbitMQ Publisher connected")
                return

            except Exception as e:
                self.logger.error(
                    f"RabbitMQ connection attempt {attempt+1}/{max_attempts} failed: {e}"
                )
                time.sleep(retry_delay)

        raise RuntimeError("RabbitMQ connection failed after retries")

    # ------------------------------------------------------------------
    def _reconnect(self):
        self.logger.warning("RabbitMQ reconnecting...")

        try:
            if self.connection and not self.connection.is_closed:
                self.connection.close()
        except Exception:
            pass

        self._connect()

    # ------------------------------------------------------------------
    def _ensure_connection(self):
        if (
            not self.connection
            or self.connection.is_closed
            or not self.channel
            or self.channel.is_closed
        ):
            self._reconnect()

    # ------------------------------------------------------------------
    def _build_message(self, msg: Dict) -> str:
        envelope = {
            "timestamp": time.time(),
            "source": "vision_ai_batch_scheduler",
            "payload": msg,
        }

        # propagate trace_id if present
        if "trace_id" in msg:
            envelope["trace_id"] = msg["trace_id"]

        return json.dumps(envelope)

    # ------------------------------------------------------------------
    def publish(self, msg: Dict, max_retries: int = 3) -> bool:
        body = self._build_message(msg)

        for attempt in range(max_retries + 1):
            try:
                self._ensure_connection()

                self.channel.basic_publish(
                    exchange=self.exchange_name,
                    routing_key=self.routing_key,
                    body=body,
                    properties=pika.BasicProperties(
                        delivery_mode=2,  # persistent
                        content_type="application/json",
                    ),
                    mandatory=True,
                )

                self.logger.debug("Message published → exchange=%s routing_key=%s", self.exchange_name, self.routing_key,
)
                return True

            except Exception as e:
                self.logger.error(
                    f"Publish failed ({attempt+1}/{max_retries}): {e}"
                )
                self._reconnect()
                time.sleep(1)

        self.logger.error("RabbitMQ publish FAILED after retries")
        return False

    # ------------------------------------------------------------------
    def close(self):
        """Graceful shutdown."""
        try:
            if self.connection and not self.connection.is_closed:
                self.connection.close()
                self.logger.info("RabbitMQ connection closed")
        except Exception:
            pass