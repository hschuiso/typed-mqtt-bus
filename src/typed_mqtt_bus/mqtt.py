from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from types import TracebackType
from typing import Protocol

import aiomqtt

from .matching import validate_filter
from .messages import RawMessage

logger = logging.getLogger(__name__)


class TopicLike(Protocol):
    @property
    def value(self) -> str: ...


class IncomingMessage(Protocol):
    @property
    def topic(self) -> TopicLike: ...

    @property
    def payload(self) -> bytes: ...

    @property
    def qos(self) -> int: ...

    @property
    def retain(self) -> bool: ...


class MqttClient(Protocol):
    async def __aenter__(self) -> MqttClient: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> object: ...

    async def subscribe(self, topic: str, qos: int = ...) -> object: ...

    async def unsubscribe(self, topic: str) -> object: ...

    async def publish(
        self, topic: str, payload: bytes, qos: int = ..., retain: bool = ...
    ) -> object: ...

    @property
    def messages(self) -> AsyncIterator[IncomingMessage]: ...


class AiomqttTransport:
    def __init__(
        self,
        hostname: str,
        port: int = 1883,
        *,
        username: str | None = None,
        password: str | None = None,
        identifier: str | None = None,
        keepalive: int = 60,
        connect_timeout: float = 10.0,
        publish_timeout: float = 10.0,
        reconnect_delay: float = 1.0,
        max_reconnect_delay: float = 30.0,
        client_factory: Callable[[], MqttClient] | None = None,
    ) -> None:
        self._address = f"{hostname}:{port}"
        self._client_factory = client_factory or (
            lambda: aiomqtt.Client(
                hostname,
                port,
                username=username,
                password=password,
                identifier=identifier,
                keepalive=keepalive,
            )
        )
        self._connect_timeout = connect_timeout
        self._publish_timeout = publish_timeout
        self._reconnect_delay = reconnect_delay
        self._max_reconnect_delay = max_reconnect_delay
        self._subscriptions: dict[str, int] = {}
        self._subscription_lock = asyncio.Lock()
        self._inbox: asyncio.Queue[RawMessage | None] = asyncio.Queue()
        self._connected = asyncio.Event()
        self._client: MqttClient | None = None
        self._task: asyncio.Task[None] | None = None

    @property
    def is_connected(self) -> bool:
        return self._connected.is_set()

    async def __aenter__(self) -> AiomqttTransport:
        if self._task is not None:
            raise RuntimeError("transport is already running")
        self._task = asyncio.create_task(self._maintain_connection(), name="mqtt-connection")
        try:
            await asyncio.wait_for(self._connected.wait(), self._connect_timeout)
        except TimeoutError:
            await self._shutdown()
            raise ConnectionError(
                f"could not connect to {self._address} within {self._connect_timeout}s"
            ) from None
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._shutdown()

    async def publish(self, message: RawMessage) -> None:
        client = await self._wait_for_client()
        try:
            await client.publish(
                message.topic, message.payload, qos=message.qos, retain=message.retain
            )
        except aiomqtt.MqttError as exc:
            raise ConnectionError(f"publish to {message.topic} failed: {exc}") from exc

    async def subscribe(self, topic_filter: str, qos: int = 0) -> None:
        validate_filter(topic_filter)
        async with self._subscription_lock:
            self._subscriptions[topic_filter] = qos
            if self._client is not None:
                await self._send(self._client.subscribe(topic_filter, qos=qos), topic_filter)

    async def unsubscribe(self, topic_filter: str) -> None:
        async with self._subscription_lock:
            self._subscriptions.pop(topic_filter, None)
            if self._client is not None:
                await self._send(self._client.unsubscribe(topic_filter), topic_filter)

    async def messages(self) -> AsyncIterator[RawMessage]:
        while (message := await self._inbox.get()) is not None:
            yield message

    async def _maintain_connection(self) -> None:
        delay = self._reconnect_delay
        while True:
            try:
                async with self._client_factory() as client:
                    await self._on_connect(client)
                    delay = self._reconnect_delay
                    async for incoming in client.messages:
                        self._inbox.put_nowait(_to_raw(incoming))
            except aiomqtt.MqttError as exc:
                logger.warning("connection to %s lost: %s", self._address, exc)
            except Exception:
                logger.exception("unexpected error on connection to %s", self._address)
            finally:
                self._client = None
                self._connected.clear()
            logger.info("reconnecting to %s in %.1fs", self._address, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, self._max_reconnect_delay)

    async def _on_connect(self, client: MqttClient) -> None:
        async with self._subscription_lock:
            for topic_filter, qos in self._subscriptions.items():
                await client.subscribe(topic_filter, qos=qos)
            self._client = client
        self._connected.set()
        logger.info("connected to %s", self._address)

    async def _wait_for_client(self) -> MqttClient:
        try:
            async with asyncio.timeout(self._publish_timeout):
                while (client := self._client) is None:
                    await self._connected.wait()
        except TimeoutError:
            raise ConnectionError(f"not connected to {self._address}") from None
        return client

    async def _send(self, request: Awaitable[object], topic_filter: str) -> None:
        try:
            await request
        except aiomqtt.MqttError as exc:
            logger.warning("deferring %s until reconnect: %s", topic_filter, exc)

    async def _shutdown(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._inbox.put_nowait(None)


def _to_raw(incoming: IncomingMessage) -> RawMessage:
    return RawMessage(
        topic=incoming.topic.value,
        payload=bytes(incoming.payload),
        qos=incoming.qos,
        retain=incoming.retain,
    )
