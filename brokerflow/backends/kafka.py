# impl aiokafka

import json
import time
from typing import Any, Callable, Awaitable

from aiokafka import AIOKafkaProducer,  AIOKafkaConsumer

from .base import BrokerBackend

class KafkaBackend(BrokerBackend):
    def __init__(self, bootstrap_servers: str = "localhost:9092", group_id: str = "brokerflow"):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self._producer: AIOKafkaProducer | None = None

    async def connect(self) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers = self.bootstrap_servers,
            value_serializer = lambda v: json.dumps(v).encode(),
        )
        await self._producer.start()

    async def disconnect(self) -> None:
        if self._producer:
            await self._producer.stop()

    async def publish(self, topic: str, message: dict[str, Any]) -> float:
        if not self._producer:
            raise RuntimeError("Not connected — call connect() first.")
        t0 = time.perf_counter()
        await self._producer.send_and_wait(topic, message)
        return (time.perf_counter() - t0) * 1000  # ms

    async def subscribe(
        self,
        topic: str,
        handler: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=self.bootstrap_servers,
            group_id=self.group_id,
            value_deserializer=lambda v: json.loads(v.decode()),
            auto_offset_reset="earliest",
        )
        await consumer.start()
        try:
            async for msg in consumer:
                await handler(msg.value)
        finally:
            await consumer.stop()
