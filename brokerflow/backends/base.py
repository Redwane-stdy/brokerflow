# interface

from abc import ABC, abstractmethod
from typing import Any, Callable, Awaitable

class BrokerBackend(ABC):
    """Abstract interface for any broker"""

    @abstractmethod
    async def connect(self) -> None: ...

    @abstractmethod
    async def disconnect(self) -> None: ...

    @abstractmethod
    async def publish(self, topic: str, message: dict[str, Any]) -> float: 
        """Publish a message. Returns latency in ms"""


    @abstractmethod
    async def subscribe(self, topic: str, handler: Callable[[dict[str, Any]], Awaitable[None]]) -> None: ...
        