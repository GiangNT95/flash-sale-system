"""Topics, producer and consumer helpers, and which errors are worth retrying."""

import json

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError, KafkaError, KafkaTimeoutError

from app.config import get_settings

ORDERS_TOPIC = "orders"
DLQ_TOPIC = "orders.dlq"
PAYMENT_GROUP = "payment-worker"

# An order's status only moves forward; consumers of outcome events apply by rank (spec §9).
STATUS_RANK = {"pending": 0, "paid": 1, "failed": 1, "refunded": 2}


def newer_status(current: str | None, incoming: str) -> str:
    """The status a consumer should hold after seeing `incoming`."""
    if current is None or STATUS_RANK[incoming] > STATUS_RANK[current]:
        return incoming
    return current


def encode(payload: dict) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode()


def is_retriable(error: BaseException) -> bool:
    # aiokafka marks its own timeout as not retriable, but it only means "Kafka is slow or down".
    if isinstance(error, (KafkaTimeoutError, KafkaConnectionError, TimeoutError, OSError)):
        return True
    return isinstance(error, KafkaError) and error.retriable


async def start_producer() -> AIOKafkaProducer:
    # Idempotent: a retried send neither duplicates nor reorders a partition's events.
    producer = AIOKafkaProducer(
        bootstrap_servers=get_settings().kafka_bootstrap_servers,
        enable_idempotence=True,
        acks="all",
        request_timeout_ms=10_000,
        linger_ms=5,
    )
    try:
        await producer.start()
    except BaseException:
        await producer.stop()
        raise
    return producer


def make_consumer() -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        bootstrap_servers=get_settings().kafka_bootstrap_servers,
        group_id=PAYMENT_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
