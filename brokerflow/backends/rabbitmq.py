# impl aiopika

import json
import time
from typing import Any, Callable, Awaitable

import aio_pika
from aio_pika import Message, DeliveryMode

from .base import BrokerBackend


class RabbitMQBackend(BrokerBackend):
    def __init__(self, url: str = "amqp://guest:guest@localhost/"):
        self.url = url
        self._connection: aio_pika.RobustConnection | None = None
        self._channel: aio_pika.Channel | None = None

    async def connect(self) -> None:
        self._connection = await aio_pika.connect_robust(self.url)
        self._channel = await self._connection.channel()

    async def disconnect(self) -> None:
        if self._connection:
            await self._connection.close()

    async def publish(self, topic: str, message: dict[str, Any]) -> float:
        if not self._channel:
            raise RuntimeError("Not connected — call connect() first.")
        queue = await self._channel.declare_queue(topic, durable=True)
        body = json.dumps(message).encode()
        t0 = time.perf_counter()
        await self._channel.default_exchange.publish(
            Message(body, delivery_mode=DeliveryMode.PERSISTENT),
            routing_key=queue.name,
        )
        return (time.perf_counter() - t0) * 1000  # ms

    async def subscribe(
        self,
        topic: str,
        handler: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        if not self._channel:
            raise RuntimeError("Not connected — call connect() first.")
        queue = await self._channel.declare_queue(topic, durable=True)

        async with queue.iterator() as q:
            async for message in q:
                async with message.process():
                    payload = json.loads(message.body.decode())
                    await handler(payload)