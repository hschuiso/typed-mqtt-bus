from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping
from dataclasses import replace
from types import MappingProxyType

from .matching import topic_matches, validate_filter, validate_topic_name
from .messages import RawMessage


class InMemoryBroker:
    def __init__(self) -> None:
        self._clients: list[InMemoryTransport] = []
        self._retained: dict[str, RawMessage] = {}
        self.history: list[RawMessage] = []

    @property
    def retained(self) -> Mapping[str, RawMessage]:
        return MappingProxyType(self._retained)

    def client(self) -> InMemoryTransport:
        client = InMemoryTransport(self)
        self._clients.append(client)
        return client

    def _route(self, message: RawMessage) -> None:
        validate_topic_name(message.topic)
        self.history.append(message)
        if message.retain:
            self._store_retained(message)
        live = replace(message, retain=False)
        for client in self._clients:
            client._offer(live)

    def _store_retained(self, message: RawMessage) -> None:
        if message.payload:
            self._retained[message.topic] = message
        else:
            self._retained.pop(message.topic, None)

    def _retained_for(self, topic_filter: str) -> list[RawMessage]:
        return [
            message
            for topic, message in self._retained.items()
            if topic_matches(topic_filter, topic)
        ]

    def _detach(self, client: InMemoryTransport) -> None:
        self._clients.remove(client)


class InMemoryTransport:
    def __init__(self, broker: InMemoryBroker) -> None:
        self._broker = broker
        self._filters: dict[str, int] = {}
        self._inbox: asyncio.Queue[RawMessage | None] = asyncio.Queue()
        self._closed = False

    @property
    def subscriptions(self) -> Mapping[str, int]:
        return MappingProxyType(self._filters)

    async def publish(self, message: RawMessage) -> None:
        self._ensure_open()
        self._broker._route(message)

    async def subscribe(self, topic_filter: str, qos: int = 0) -> None:
        self._ensure_open()
        validate_filter(topic_filter)
        self._filters[topic_filter] = qos
        for message in self._broker._retained_for(topic_filter):
            self._inbox.put_nowait(replace(message, qos=min(message.qos, qos)))

    async def unsubscribe(self, topic_filter: str) -> None:
        self._filters.pop(topic_filter, None)

    async def messages(self) -> AsyncIterator[RawMessage]:
        while (message := await self._inbox.get()) is not None:
            yield message

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._broker._detach(self)
        self._inbox.put_nowait(None)

    def _offer(self, message: RawMessage) -> None:
        granted = [qos for f, qos in self._filters.items() if topic_matches(f, message.topic)]
        if granted:
            self._inbox.put_nowait(replace(message, qos=min(message.qos, max(granted))))

    def _ensure_open(self) -> None:
        if self._closed:
            raise ConnectionError("transport is closed")
