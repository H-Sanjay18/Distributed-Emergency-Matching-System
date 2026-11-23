"""Shared RabbitMQ topology and helpers used by the request and matching services.
Messages are routed through the emergency exchange to work, delayed retry, and DLQ queues."""
import json
import logging
import os
import threading
import time

import pika

log = logging.getLogger("mq")

EXCHANGE = "emergency"
QUEUE = "requests.match"
RETRY_QUEUE = "requests.match.retry"
DLQ = "requests.match.dlq"
RK_MATCH = "request.match"
RK_RETRY = "request.retry"
RK_DEAD = "request.dead"
RETRY_DELAY_MS = int(os.getenv("RETRY_DELAY_MS", "5000"))

# Set while the consumer connection is active, used by the readiness probe.
consumer_connected = threading.Event()


class MQUnavailable(Exception):
    pass


def _params():
    p = pika.URLParameters(os.getenv("RABBITMQ_URL", "amqp://emergency:emergency123@rabbitmq:5672/%2F"))
    p.heartbeat = 30
    p.socket_timeout = 5
    p.blocked_connection_timeout = 10
    p.connection_attempts = 1
    return p


def declare_topology(ch):
    ch.exchange_declare(EXCHANGE, "direct", durable=True)
    ch.queue_declare(QUEUE, durable=True)
    ch.queue_bind(QUEUE, EXCHANGE, RK_MATCH)
    ch.queue_declare(RETRY_QUEUE, durable=True, arguments={
        "x-message-ttl": RETRY_DELAY_MS,
        "x-dead-letter-exchange": EXCHANGE,
        "x-dead-letter-routing-key": RK_MATCH,
    })
    ch.queue_bind(RETRY_QUEUE, EXCHANGE, RK_RETRY)
    ch.queue_declare(DLQ, durable=True)
    ch.queue_bind(DLQ, EXCHANGE, RK_DEAD)


def props(headers: dict | None = None) -> pika.BasicProperties:
    return pika.BasicProperties(delivery_mode=2, content_type="application/json", headers=headers or {})


class Publisher:
    # Thread-safe publisher configured with delivery confirms and automatic reconnection.

    def __init__(self):
        self.conn = None
        self.ch = None
        self.lock = threading.Lock()

    def _connect(self):
        self.conn = pika.BlockingConnection(_params())
        self.ch = self.conn.channel()
        self.ch.confirm_delivery()
        declare_topology(self.ch)

    def _close(self):
        try:
            if self.conn and self.conn.is_open:
                self.conn.close()
        except Exception:  # noqa: BLE001
            pass
        self.conn = self.ch = None

    def publish(self, routing_key: str, payload: dict, headers: dict | None = None):
        last = None
        with self.lock:
            for _ in range(2):
                try:
                    if not self.conn or self.conn.is_closed or self.ch.is_closed:
                        self._connect()
                    self.ch.basic_publish(EXCHANGE, routing_key, json.dumps(payload).encode(), props(headers),
                                          mandatory=True)
                    return
                except Exception as e:  # noqa: BLE001
                    last = e
                    self._close()
        raise MQUnavailable(str(last) or last.__class__.__name__)


def consume_forever(handler, prefetch: int = 1):
    """Blocking consumer loop that is kept running across broker restarts.
    Delivery confirms are enabled so re-published messages are confirmed before ack."""
    while True:
        conn = None
        try:
            conn = pika.BlockingConnection(_params())
            ch = conn.channel()
            ch.confirm_delivery()
            declare_topology(ch)
            ch.basic_qos(prefetch_count=prefetch)
            ch.basic_consume(QUEUE, on_message_callback=handler)
            consumer_connected.set()
            log.info("consumer started on queue %s", QUEUE)
            ch.start_consuming()
        except Exception as e:  # noqa: BLE001
            log.warning("consumer connection lost (%s: %s); retrying in 3s", e.__class__.__name__, e)
        finally:
            consumer_connected.clear()
            try:
                if conn and conn.is_open:
                    conn.close()
            except Exception:  # noqa: BLE001
                pass
        time.sleep(3)
