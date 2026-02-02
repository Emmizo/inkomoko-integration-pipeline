"""
Python consumer for the integration pipeline.

What this module does:
- Consumes JSON messages from RabbitMQ queues `customer_data` and `inventory_data` (async I/O loop).
- Temporarily stores the latest snapshots (in-memory).
- Merges customer + inventory into a single payload suitable for analytics ingestion.
- Enforces idempotency using a stable JSON hash key (SHA-256) with a TTL cache.
- Forwards the merged payload to an analytics sink (log-only by default, HTTP POST if configured).

Why this design:
- RabbitMQ provides buffering and decoupling (at-least-once delivery).
- Manual ACK + idempotency yields effectively-once side effects at the analytics layer.
- Async consumption allows scaling via multiple consumer processes and prefetch tuning.
"""

import hashlib
import json
import logging
import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

import pika
from pika.adapters.select_connection import SelectConnection
from pika.channel import Channel

from analytics_client import AnalyticsClient


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
log = logging.getLogger("consumer")


CUSTOMER_QUEUE = "customer_data"
INVENTORY_QUEUE = "inventory_data"


def stable_json_dumps(obj: Any) -> str:
    """
    Serialize objects to a stable/canonical JSON string.

    We sort keys and use compact separators so that semantically identical payloads
    produce identical bytes for hashing (idempotency).
    """
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def idempotency_key(payload: Dict[str, Any]) -> str:
    """
    Compute a deterministic idempotency key for a payload.

    Uses SHA-256 over a canonical JSON representation. This makes deduplication robust
    across restarts/retries as long as the merged payload content is the same.
    """
    h = hashlib.sha256(stable_json_dumps(payload).encode("utf-8")).hexdigest()
    return h


@dataclass
class InMemoryStore:
    """
    Minimal temporary storage for the consumer.

    For assessment scope we keep the latest snapshot from each upstream in memory.
    In production, replace with Redis/DB/state-store to support restarts and long joins.
    """

    latest_customer_snapshot: Optional[Dict[str, Any]] = None
    latest_inventory_snapshot: Optional[Dict[str, Any]] = None
    last_customer_tag: Optional[int] = None
    last_inventory_tag: Optional[int] = None

    # idempotency cache: key -> epoch seconds first seen
    sent_keys: Dict[str, float] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        """Initialize mutable defaults (sent_keys) safely for dataclasses."""
        if self.sent_keys is None:
            self.sent_keys = {}

    def seen_recently(self, key: str, ttl_seconds: int) -> bool:
        """
        Idempotency check with TTL.

        Returns True if the key was already seen within ttl_seconds.
        Otherwise stores the key and returns False.
        """
        now = time.time()
        # opportunistic cleanup
        expired = [k for k, ts in self.sent_keys.items() if now - ts > ttl_seconds]
        for k in expired:
            self.sent_keys.pop(k, None)
        if key in self.sent_keys:
            return True
        self.sent_keys[key] = now
        return False


class IntegrationConsumer:
    def __init__(self) -> None:
        """
        Configure the consumer from environment variables.

        Environment variables (defaults in parentheses):
        - RABBITMQ_HOST (localhost)
        - RABBITMQ_PORT (5672)
        - RABBITMQ_USERNAME (guest)
        - RABBITMQ_PASSWORD (guest)
        - PREFETCH (20): how many unacked messages to allow per consumer
        - IDEMPOTENCY_TTL_SECONDS (3600): TTL for dedup cache
        - ANALYTICS_ENDPOINT (unset): if set, POST merged payloads to this URL
        - ANALYTICS_MAX_ATTEMPTS (4), ANALYTICS_BACKOFF_SECONDS (0.5)
        """
        self.rabbit_host = os.getenv("RABBITMQ_HOST", "localhost")
        self.rabbit_port = int(os.getenv("RABBITMQ_PORT", "5672"))
        self.rabbit_user = os.getenv("RABBITMQ_USERNAME", "guest")
        self.rabbit_pass = os.getenv("RABBITMQ_PASSWORD", "guest")
        self.prefetch = int(os.getenv("PREFETCH", "20"))
        self.idempotency_ttl_seconds = int(os.getenv("IDEMPOTENCY_TTL_SECONDS", "3600"))

        self.analytics = AnalyticsClient(
            endpoint=os.getenv("ANALYTICS_ENDPOINT"),
            max_attempts=int(os.getenv("ANALYTICS_MAX_ATTEMPTS", "4")),
            backoff_seconds=float(os.getenv("ANALYTICS_BACKOFF_SECONDS", "0.5")),
        )

        self.store = InMemoryStore()
        self.connection: Optional[SelectConnection] = None
        self.channel: Optional[Channel] = None
        self._closing = False

        # throttle merge attempts to avoid tight loops when only one side is present
        self._merge_lock = threading.Lock()
        self._last_merge_signature: Optional[Tuple[Optional[int], Optional[int]]] = None

    def connect(self) -> SelectConnection:
        """
        Create an async RabbitMQ connection.

        Uses SelectConnection (pika) to run a non-blocking I/O loop, which is the simplest
        "async" consumption model without extra frameworks.
        """
        creds = pika.PlainCredentials(self.rabbit_user, self.rabbit_pass)
        params = pika.ConnectionParameters(
            host=self.rabbit_host,
            port=self.rabbit_port,
            credentials=creds,
            heartbeat=30,
            blocked_connection_timeout=30,
        )
        log.info("Connecting to RabbitMQ %s:%s ...", self.rabbit_host, self.rabbit_port)
        return SelectConnection(
            parameters=params,
            on_open_callback=self.on_connection_open,
            on_open_error_callback=self.on_connection_open_error,
            on_close_callback=self.on_connection_closed,
        )

    def on_connection_open(self, connection: SelectConnection) -> None:
        """Callback when the connection is established; open a channel."""
        log.info("RabbitMQ connection opened")
        self.connection = connection
        self.connection.channel(on_open_callback=self.on_channel_open)

    def on_connection_open_error(self, connection: SelectConnection, exc: Exception) -> None:
        """Callback when the connection fails to open; schedule a reconnect."""
        log.error("RabbitMQ connection open failed: %s", exc)
        self._reconnect_later()

    def on_connection_closed(self, connection: SelectConnection, reason: Exception) -> None:
        """Callback when the connection closes unexpectedly; reconnect unless shutting down."""
        self.channel = None
        if self._closing:
            log.info("RabbitMQ connection closed")
            return
        log.warning("RabbitMQ connection closed: %s; reconnecting soon", reason)
        self._reconnect_later()

    def _reconnect_later(self, delay: float = 2.0) -> None:
        """
        Attempt reconnect after a small delay.

        This handles cases where RabbitMQ is temporarily down (local dev) or network blips.
        """
        try:
            if self.connection and not self.connection.is_closed:
                self.connection.ioloop.call_later(delay, self._reconnect_now)
            else:
                # start a new ioloop soon
                time.sleep(delay)
                self._reconnect_now()
        except Exception:
            time.sleep(delay)
            self._reconnect_now()

    def _reconnect_now(self) -> None:
        """Reconnect immediately (blocking) and restart the I/O loop."""
        if self._closing:
            return
        try:
            self.connection = self.connect()
            self.connection.ioloop.start()
        except Exception as exc:
            log.error("Reconnect failed: %s", exc)
            time.sleep(2.0)
            self._reconnect_now()

    def on_channel_open(self, channel: Channel) -> None:
        """Callback when AMQP channel is ready; apply QoS and declare queues."""
        log.info("Channel opened")
        self.channel = channel
        self.channel.basic_qos(prefetch_count=self.prefetch)
        self._declare_queues()

    def _declare_queues(self) -> None:
        """
        Declare the queues we consume from.

        Declaring here is safe (idempotent) and lets the consumer run even if producers
        haven't created the queues yet.
        """
        assert self.channel is not None
        self.channel.queue_declare(queue=CUSTOMER_QUEUE, durable=True, callback=lambda _: self._on_customer_queue_ready())
        self.channel.queue_declare(queue=INVENTORY_QUEUE, durable=True, callback=lambda _: self._on_inventory_queue_ready())

    def _on_customer_queue_ready(self) -> None:
        """Start consuming the customer queue with manual ACK."""
        assert self.channel is not None
        self.channel.basic_consume(queue=CUSTOMER_QUEUE, on_message_callback=self._on_customer_message, auto_ack=False)
        log.info("Consuming queue=%s", CUSTOMER_QUEUE)

    def _on_inventory_queue_ready(self) -> None:
        """Start consuming the inventory queue with manual ACK."""
        assert self.channel is not None
        self.channel.basic_consume(queue=INVENTORY_QUEUE, on_message_callback=self._on_inventory_message, auto_ack=False)
        log.info("Consuming queue=%s", INVENTORY_QUEUE)

    def _parse_json(self, body: bytes) -> Dict[str, Any]:
        """Decode UTF-8 bytes and parse JSON to a Python dict."""
        return json.loads(body.decode("utf-8"))

    def _on_customer_message(self, ch: Channel, method, properties, body: bytes) -> None:
        """
        Handle an incoming customer message.

        Steps:
        - Parse JSON
        - Store latest customer snapshot
        - Attempt merge+forward (if inventory snapshot already exists)
        - ACK on success; NACK+requeue on failure
        """
        try:
            msg = self._parse_json(body)
            self.store.latest_customer_snapshot = msg
            self.store.last_customer_tag = method.delivery_tag
            log.info("Received customer message tag=%s", method.delivery_tag)

            self._attempt_merge_and_forward()
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as exc:
            log.exception("Customer message handling failed: %s", exc)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    def _on_inventory_message(self, ch: Channel, method, properties, body: bytes) -> None:
        """
        Handle an incoming inventory message.

        Steps:
        - Parse JSON
        - Store latest inventory snapshot
        - Attempt merge+forward (if customer snapshot already exists)
        - ACK on success; NACK+requeue on failure
        """
        try:
            msg = self._parse_json(body)
            self.store.latest_inventory_snapshot = msg
            self.store.last_inventory_tag = method.delivery_tag
            log.info("Received inventory message tag=%s", method.delivery_tag)

            self._attempt_merge_and_forward()
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as exc:
            log.exception("Inventory message handling failed: %s", exc)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    def _attempt_merge_and_forward(self) -> None:
        """
        Temporary storage + merge:
        - Keep latest customer snapshot and latest inventory snapshot in memory.
        - When both are present, emit a merged payload.
        - Idempotency is enforced on the merged payload hash.
        """
        with self._merge_lock:
            if not self.store.latest_customer_snapshot or not self.store.latest_inventory_snapshot:
                return

            signature = (self.store.last_customer_tag, self.store.last_inventory_tag)
            if signature == self._last_merge_signature:
                # same pair already evaluated; prevents repeated sends when multiple messages arrive rapidly
                return

            # Build a merged payload that is stable enough to hash and deduplicate.
            merged = {
                "schemaVersion": 1,
                "mergedAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "customerData": self.store.latest_customer_snapshot,
                "inventoryData": self.store.latest_inventory_snapshot,
            }
            key = idempotency_key(merged)
            merged["idempotencyKey"] = key

            if self.store.seen_recently(key, ttl_seconds=self.idempotency_ttl_seconds):
                log.info("Idempotency hit; skipping send key=%s", key[:16])
                self._last_merge_signature = signature
                return

            # Downstream send can fail; AnalyticsClient includes retry. If it ultimately fails,
            # the exception will be logged and the next delivery/retry will attempt again.
            self.analytics.send(merged)
            log.info("Forwarded merged payload key=%s", key[:16])
            self._last_merge_signature = signature

    def run(self) -> None:
        """
        Start the consumer I/O loop.

        This blocks the current process until stopped.
        """
        self.connection = self.connect()
        try:
            self.connection.ioloop.start()
        except KeyboardInterrupt:
            self.stop()

    def stop(self) -> None:
        """Gracefully stop the consumer and close the RabbitMQ connection."""
        self._closing = True
        try:
            if self.connection and not self.connection.is_closed:
                self.connection.close()
                self.connection.ioloop.stop()
        except Exception:
            pass


if __name__ == "__main__":
    consumer = IntegrationConsumer()
    
    # Start Flask API server in a background thread
    try:
        from api import set_consumer, run_api_server
        set_consumer(consumer)
        api_port = int(os.getenv("API_PORT", "5001"))
        api_thread = threading.Thread(target=run_api_server, args=(api_port,), daemon=True)
        api_thread.start()
        log.info("Flask API server starting on port %s (Swagger UI: http://localhost:%s/swagger-ui/)", api_port, api_port)
    except ImportError:
        log.warning("Flask not available; API server not started. Install: pip install flask flask-restx")
    
    # Run the RabbitMQ consumer (blocking)
    consumer.run()

