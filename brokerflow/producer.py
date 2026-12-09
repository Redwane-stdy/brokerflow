import os
from typing import Any

from .backends import KafkaBackend, RabbitMQBackend, BrokerBackend
from .metrics import MetricsCollector


def _build_backend() -> BrokerBackend:
    broker = os.getenv("BROKER", "kafka").lower()
    if broker == "kafka":
        return KafkaBackend(bootstrap_servers=os.getenv("KAFKA_SERVERS", "localhost:9092"))
    elif broker == "rabbitmq":
        return RabbitMQBackend(url=os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost/"))
    else:
        raise ValueError(f"Unknown broker '{broker}'. Set BROKER=kafka or BROKER=rabbitmq.")


class Producer:
    """
    Unified producer — broker is selected via BROKER env var.

    Usage:
        async with Producer() as p:
            await p.publish("orders", {"id": 1, "amount": 99.9})
    """

    def __init__(self, metrics: MetricsCollector | None = None):
        self._backend = _build_backend()
        self._metrics = metrics

    async def connect(self) -> None:
        await self._backend.connect()

    async def disconnect(self) -> None:
        await self._backend.disconnect()

    async def publish(self, topic: str, message: dict[str, Any]) -> float:
        """Publish a message. Returns publish latency in ms."""
        latency_ms = await self._backend.publish(topic, message)
        if self._metrics:
            self._metrics.record_publish(latency_ms)
        return latency_ms

    async def __aenter__(self) -> "Producer":
        await self.connect()
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.disconnect()