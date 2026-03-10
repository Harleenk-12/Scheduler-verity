import json
import time
from typing import Optional

import pika


class RabbitMQCommandPublisher:
    """
    Command publisher used by Vision AI Scheduler to send
    control messages (start/stop/status) via RabbitMQ.

    Features:
    - Auto reconnect
    - Publisher confirms
    - Durable messages
    - Safe exchange reuse
    """

    def __init__(self, logger, host, username, password, port=5672):
        self.logger = logger

        self.rabbitmq_host = host
        self.username = username
        self.password = password
        self.port = port

        self.connection: Optional[pika.BlockingConnection] = None
        self.channel: Optional[pika.channel.Channel] = None
        self.exchange: Optional[str] = None

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------
    def _connection_params(self):
        return pika.ConnectionParameters(
            host=self.rabbitmq_host,
            port=self.port,
            credentials=pika.PlainCredentials(self.username, self.password),
            heartbeat=120,
            blocked_connection_timeout=300,
        )

    def connect(self):
        """Establish RabbitMQ connection with retries."""
        retry_delay = 3
        max_attempts = 5

        for attempt in range(max_attempts):
            try:
                self.connection = pika.BlockingConnection(
                    self._connection_params()
                )
                self.channel = self.connection.channel()

                # enable publisher confirms (IMPORTANT)
                self.channel.confirm_delivery()

                self.logger.info("Command RabbitMQ connected")
                return

            except Exception as e:
                self.logger.error(
                    "Command RMQ connect failed (%d/%d): %s",
                    attempt + 1,
                    max_attempts,
                    e,
                )
                time.sleep(retry_delay)

        raise RuntimeError("Command RabbitMQ connection failed")

    # ------------------------------------------------------------------
    def _ensure_connection(self):
        if (
            not self.connection
            or self.connection.is_closed
            or not self.channel
            or self.channel.is_closed
        ):
            self.logger.warning("Command RMQ reconnecting...")
            self.connect()

    # ------------------------------------------------------------------
    # Exchange Management
    # ------------------------------------------------------------------
    def create_exchange(self, exchange_name: str):
        self._ensure_connection()

        self.channel.exchange_declare(
            exchange=exchange_name,
            exchange_type="fanout",
            durable=True,
        )

        self.exchange = exchange_name

        self.logger.info(
            "Command exchange ready | exchange=%s",
            exchange_name,
        )

    def delete_exchange(self, exchange_name: str):
        self._ensure_connection()

        self.channel.exchange_delete(exchange=exchange_name, if_unused=True)

        self.logger.info(
            "Command exchange deleted | exchange=%s",
            exchange_name,
        )

    # ------------------------------------------------------------------
    # Publish
    # ------------------------------------------------------------------
    def publish_message(self, exchange_name: str, message: dict, retries: int = 3):
        body = json.dumps(message)

        for attempt in range(retries + 1):
            try:
                self._ensure_connection()

                if self.exchange != exchange_name:
                    self.create_exchange(exchange_name)

                self.channel.basic_publish(
                    exchange=exchange_name,
                    routing_key="",
                    body=body,
                    properties=pika.BasicProperties(
                        delivery_mode=2,  # persistent
                        content_type="application/json",
                    ),
                    mandatory=True,
                )

                self.logger.info(
                    "Command published → exchange=%s",
                    exchange_name,
                )
                return True

            except Exception as e:
                self.logger.error(
                    "Command publish failed (%d/%d): %s",
                    attempt + 1,
                    retries,
                    e,
                )
                time.sleep(1)
                self.connect()

        self.logger.error("Command publish FAILED after retries")
        return False

    # ------------------------------------------------------------------
    def close(self):
        try:
            if self.connection and self.connection.is_open:
                self.connection.close()
                self.logger.info("Command RabbitMQ connection closed")
        except Exception:
            pass