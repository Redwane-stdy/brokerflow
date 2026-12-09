import os
from typing import Any, Callable, Awaitable

from .backends import KafkaBackend, RabbitMQBackend, BrokerBackend
from .metrics import MetricsCollector


def _build_backend() -> BrokerBackend:
    broker = os.getenv("BROKER", "kafka").lower()
    if broker == "kafka":
        return KafkaBackend(
            bootstrap_servers=os.getenv("KAFKA_SERVERS", "localhost:9092"),
            group_id=os.getenv("CONSUMER_GROUP", "brokerflow"),
        )
    elif broker == "rabbitmq":
        return RabbitMQBackend(url=os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost/"))
    else:
        raise ValueError(f"Unknown broker '{broker}'. Set BROKER=kafka or BROKER=rabbitmq.")


class Consumer:
    """
    Unified consumer — broker is selected via BROKER env var.

    Usage:
        async with Consumer() as c:
            await c.subscribe("orders", handler)
    """

    def __init__(self, metrics: MetricsCollector | None = None):
        self._backend = _build_backend()
        self._metrics = metrics

    async def connect(self) -> None:
        await self._backend.connect()

    async def disconnect(self) -> None:
        await self._backend.disconnect()

    async def subscribe(
        self,
        topic: str,
        handler: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        async def _wrapped(msg: dict[str, Any]) -> None:
            if self._metrics:
                self._metrics.record_consume()
            await handler(msg)

        await self._backend.subscribe(topic, _wrapped)

    async def __aenter__(self) -> "Consumer":
        await self.connect()
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.disconnect()