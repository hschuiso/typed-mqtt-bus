from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Protocol

from .messages import RawMessage


class Transport(Protocol):
    async def publish(self, message: RawMessage) -> None: ...

    async def subscribe(self, topic_filter: str, qos: int = 0) -> None: ...

    async def unsubscribe(self, topic_filter: str) -> None: ...

    def messages(self) -> AsyncIterator[RawMessage]: ...
