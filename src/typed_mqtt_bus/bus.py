from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import Enum, auto
from types import TracebackType
from typing import Generic, TypeVar, cast

from pydantic import BaseModel

from .codec import Codec, JsonCodec
from .mailbox import Mailbox, MailboxClosed
from .messages import Envelope, RawMessage
from .topics import Topic
from .transport import Transport

M = TypeVar("M", bound=BaseModel)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class InvalidMessage:
    raw: RawMessage
    model: type[BaseModel]
    error: Exception


InvalidHandler = Callable[[InvalidMessage], None]


def log_invalid(invalid: InvalidMessage) -> None:
    logger.warning(
        "dropping message on %s that is not a valid %s: %s",
        invalid.raw.topic,
        invalid.model.__name__,
        invalid.error,
    )


@dataclass(slots=True)
class _FilterState:
    subscribers: int
    qos: int


class Bus:
    def __init__(
        self,
        transport: Transport,
        *,
        codec: Codec | None = None,
        on_invalid: InvalidHandler = log_invalid,
    ) -> None:
        self._transport = transport
        self._codec = codec or JsonCodec()
        self._on_invalid = on_invalid
        self._subscriptions: list[Subscription[BaseModel]] = []
        self._filters: dict[str, _FilterState] = {}
        self._pump: asyncio.Task[None] | None = None
        self.invalid_messages = 0

    async def __aenter__(self) -> Bus:
        if self._pump is not None:
            raise RuntimeError("bus is already running")
        self._pump = asyncio.create_task(self._run_pump(), name="mqtt-bus-pump")
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        for subscription in list(self._subscriptions):
            await subscription.close()
        if self._pump is not None:
            self._pump.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._pump

    async def publish(
        self,
        topic: Topic[M],
        message: M,
        *,
        params: Mapping[str, str] | None = None,
        qos: int = 0,
        retain: bool = False,
    ) -> None:
        if not isinstance(message, topic.model):
            raise TypeError(
                f"{topic.template} carries {topic.model.__name__}, got {type(message).__name__}"
            )
        raw = RawMessage(
            topic=topic.name(**(params or {})),
            payload=self._codec.encode(message),
            qos=qos,
            retain=retain,
        )
        await self._transport.publish(raw)

    def subscribe(
        self,
        topic: Topic[M],
        *,
        params: Mapping[str, str] | None = None,
        qos: int = 0,
        max_pending: int = 100,
    ) -> Subscription[M]:
        return Subscription(self, topic, params or {}, qos, max_pending)

    async def _attach(self, subscription: Subscription[M]) -> None:
        if self._pump is None or self._pump.done():
            raise RuntimeError("bus is not running")
        self._subscriptions.append(cast("Subscription[BaseModel]", subscription))
        state = self._filters.setdefault(subscription.filter, _FilterState(0, -1))
        state.subscribers += 1
        try:
            if subscription.qos > state.qos:
                await self._transport.subscribe(subscription.filter, subscription.qos)
                state.qos = subscription.qos
        except BaseException:
            await self._detach(subscription, unsubscribe=False)
            raise

    async def _detach(self, subscription: Subscription[M], *, unsubscribe: bool = True) -> None:
        self._subscriptions.remove(cast("Subscription[BaseModel]", subscription))
        state = self._filters[subscription.filter]
        state.subscribers -= 1
        if state.subscribers > 0:
            return
        del self._filters[subscription.filter]
        if unsubscribe:
            try:
                await self._transport.unsubscribe(subscription.filter)
            except Exception as exc:
                logger.warning("failed to unsubscribe from %s: %s", subscription.filter, exc)

    async def _run_pump(self) -> None:
        try:
            async for raw in self._transport.messages():
                self._dispatch(raw)
        except Exception:
            logger.exception("message stream failed")
        finally:
            for subscription in self._subscriptions:
                subscription._end()

    def _dispatch(self, raw: RawMessage) -> None:
        decoded: dict[type[BaseModel], BaseModel | None] = {}
        for subscription in list(self._subscriptions):
            params = subscription._accept(raw.topic)
            if params is None:
                continue
            model = subscription.topic.model
            if model not in decoded:
                decoded[model] = self._decode(raw, model)
            message = decoded[model]
            if message is not None:
                subscription._deliver(Envelope(message, raw.topic, params, raw.qos, raw.retain))

    def _decode(self, raw: RawMessage, model: type[BaseModel]) -> BaseModel | None:
        try:
            return self._codec.decode(raw.payload, model)
        except Exception as exc:
            self.invalid_messages += 1
            self._report_invalid(InvalidMessage(raw, model, exc))
            return None

    def _report_invalid(self, invalid: InvalidMessage) -> None:
        try:
            self._on_invalid(invalid)
        except Exception:
            logger.exception("invalid message handler failed")


class _Phase(Enum):
    NEW = auto()
    ACTIVE = auto()
    CLOSED = auto()


class Subscription(Generic[M]):
    def __init__(
        self,
        bus: Bus,
        topic: Topic[M],
        params: Mapping[str, str],
        qos: int,
        max_pending: int,
    ) -> None:
        self.topic = topic
        self.filter = topic.filter(**params)
        self.qos = qos
        self._bus = bus
        self._bound = dict(params)
        self._mailbox: Mailbox[Envelope[M]] = Mailbox(max_pending)
        self._phase = _Phase.NEW

    @property
    def dropped(self) -> int:
        return self._mailbox.dropped

    async def __aenter__(self) -> Subscription[M]:
        await self._bus._attach(self)
        self._phase = _Phase.ACTIVE
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        if self._phase is not _Phase.ACTIVE:
            return
        self._phase = _Phase.CLOSED
        self._mailbox.close()
        await self._bus._detach(self)

    def __aiter__(self) -> Subscription[M]:
        return self

    async def __anext__(self) -> Envelope[M]:
        if self._phase is _Phase.NEW:
            raise RuntimeError("open the subscription with 'async with' before iterating")
        try:
            return await self._mailbox.get()
        except MailboxClosed:
            raise StopAsyncIteration from None

    def _accept(self, topic: str) -> dict[str, str] | None:
        params = self.topic.match(topic)
        if params is None:
            return None
        if any(params[key] != value for key, value in self._bound.items()):
            return None
        return params

    def _deliver(self, envelope: Envelope[BaseModel]) -> None:
        self._mailbox.put(cast("Envelope[M]", envelope))

    def _end(self) -> None:
        self._mailbox.close()
