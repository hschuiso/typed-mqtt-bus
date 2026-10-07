from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from types import TracebackType

import aiomqtt
import pytest

from tests.helpers import take, wait_until
from typed_mqtt_bus import RawMessage
from typed_mqtt_bus.mqtt import AiomqttTransport


class FakeBroker:
    def __init__(self, refuse: int = 0) -> None:
        self.refuse = refuse
        self.sessions: list[FakeClient] = []
        self.published: list[tuple[str, bytes, int, bool]] = []
        self.fail_requests = False
        self.crash_next_session = False

    def connect(self) -> FakeClient:
        return FakeClient(self)

    @property
    def active(self) -> FakeClient:
        return self.sessions[-1]


class FakeClient:
    def __init__(self, broker: FakeBroker) -> None:
        self._broker = broker
        self._inbox: asyncio.Queue[aiomqtt.Message | Exception] = asyncio.Queue()
        self.subscribed: list[tuple[str, int]] = []
        self.unsubscribed: list[str] = []
        self.closed = False

    async def __aenter__(self) -> FakeClient:
        if self._broker.refuse > 0:
            self._broker.refuse -= 1
            raise aiomqtt.MqttError("connection refused")
        if self._broker.crash_next_session:
            self._broker.crash_next_session = False
            raise RuntimeError("bug in client library")
        self._broker.sessions.append(self)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.closed = True

    async def subscribe(self, topic: str, qos: int = 0) -> None:
        self._check()
        self.subscribed.append((topic, qos))

    async def unsubscribe(self, topic: str) -> None:
        self._check()
        self.unsubscribed.append(topic)

    async def publish(self, topic: str, payload: bytes, qos: int = 0, retain: bool = False) -> None:
        self._check()
        self._broker.published.append((topic, payload, qos, retain))

    @property
    def messages(self) -> AsyncIterator[aiomqtt.Message]:
        return self._receive()

    async def _receive(self) -> AsyncIterator[aiomqtt.Message]:
        while True:
            item = await self._inbox.get()
            if isinstance(item, Exception):
                raise item
            yield item

    def deliver(self, topic: str, payload: bytes, *, qos: int = 0, retain: bool = False) -> None:
        self._inbox.put_nowait(aiomqtt.Message(topic, payload, qos, retain, mid=1, properties=None))

    def drop(self) -> None:
        self._inbox.put_nowait(aiomqtt.MqttError("connection lost"))

    def _check(self) -> None:
        if self._broker.fail_requests:
            raise aiomqtt.MqttError("not connected")


def make_transport(
    broker: FakeBroker,
    *,
    connect_timeout: float = 1.0,
    publish_timeout: float = 1.0,
    reconnect_delay: float = 0.01,
) -> AiomqttTransport:
    return AiomqttTransport(
        "broker.local",
        client_factory=broker.connect,
        connect_timeout=connect_timeout,
        publish_timeout=publish_timeout,
        reconnect_delay=reconnect_delay,
        max_reconnect_delay=reconnect_delay * 2,
    )


async def test_forwards_incoming_messages() -> None:
    broker = FakeBroker()
    async with make_transport(broker) as transport:
        broker.active.deliver("rooms/lab/temperature", b"21.5", qos=1, retain=True)

        received = await take(transport.messages(), 1)

    assert received == [RawMessage("rooms/lab/temperature", b"21.5", qos=1, retain=True)]


async def test_publishes_through_active_client() -> None:
    broker = FakeBroker()
    async with make_transport(broker) as transport:
        await transport.publish(RawMessage("alerts", b"fire", qos=1, retain=True))

    assert broker.published == [("alerts", b"fire", 1, True)]


async def test_replays_subscriptions_after_reconnect() -> None:
    broker = FakeBroker()
    async with make_transport(broker) as transport:
        await transport.subscribe("rooms/#", qos=1)
        await transport.subscribe("alerts")
        await transport.unsubscribe("alerts")
        first = broker.active

        first.drop()
        await wait_until(lambda: len(broker.sessions) == 2 and transport.is_connected)

    assert first.subscribed == [("rooms/#", 1), ("alerts", 0)]
    assert first.unsubscribed == ["alerts"]
    assert broker.sessions[1].subscribed == [("rooms/#", 1)]


async def test_retries_until_broker_accepts_connection() -> None:
    broker = FakeBroker(refuse=3)

    async with make_transport(broker) as transport:
        assert transport.is_connected

    assert broker.refuse == 0


async def test_recovers_from_unexpected_client_error(caplog: pytest.LogCaptureFixture) -> None:
    broker = FakeBroker()
    broker.crash_next_session = True

    async with make_transport(broker) as transport:
        assert transport.is_connected

    assert "bug in client library" in caplog.text


async def test_gives_up_waiting_for_first_connection() -> None:
    broker = FakeBroker(refuse=1_000)
    transport = make_transport(broker, connect_timeout=0.05)

    with pytest.raises(ConnectionError, match=r"broker\.local:1883"):
        await transport.__aenter__()


async def test_publish_waits_for_reconnect() -> None:
    broker = FakeBroker()
    async with make_transport(broker, reconnect_delay=0.05) as transport:
        broker.active.drop()
        await wait_until(lambda: not transport.is_connected)

        await transport.publish(RawMessage("alerts", b"late"))

    assert broker.published == [("alerts", b"late", 0, False)]


async def test_publish_fails_when_broker_stays_away() -> None:
    broker = FakeBroker()
    async with make_transport(broker, publish_timeout=0.05) as transport:
        broker.refuse = 1_000
        broker.active.drop()
        await wait_until(lambda: not transport.is_connected)

        with pytest.raises(ConnectionError, match="not connected"):
            await transport.publish(RawMessage("alerts", b"lost"))


async def test_publish_error_is_raised_as_connection_error() -> None:
    broker = FakeBroker()
    async with make_transport(broker) as transport:
        broker.fail_requests = True

        with pytest.raises(ConnectionError, match="alerts"):
            await transport.publish(RawMessage("alerts", b"x"))


async def test_failed_subscribe_is_replayed_on_reconnect() -> None:
    broker = FakeBroker()
    async with make_transport(broker) as transport:
        broker.fail_requests = True
        await transport.subscribe("rooms/#")
        await transport.unsubscribe("other/#")
        broker.fail_requests = False

        broker.active.drop()
        await wait_until(lambda: len(broker.sessions) == 2 and transport.is_connected)

    assert broker.sessions[1].subscribed == [("rooms/#", 0)]


async def test_subscription_made_while_offline_is_sent_on_connect() -> None:
    broker = FakeBroker()
    async with make_transport(broker, reconnect_delay=0.05) as transport:
        broker.active.drop()
        await wait_until(lambda: not transport.is_connected)

        await transport.subscribe("rooms/#")
        await transport.subscribe("alerts")
        await transport.unsubscribe("alerts")
        await wait_until(lambda: transport.is_connected)

    assert broker.sessions[1].subscribed == [("rooms/#", 0)]


async def test_exit_ends_message_stream() -> None:
    broker = FakeBroker()
    async with make_transport(broker) as transport:
        pass

    assert [message async for message in transport.messages()] == []
    assert broker.active.closed


async def test_rejects_double_start_and_invalid_filter() -> None:
    async with make_transport(FakeBroker()) as transport:
        with pytest.raises(RuntimeError, match="already"):
            await transport.__aenter__()
        with pytest.raises(ValueError, match="filter"):
            await transport.subscribe("a/#/b")


async def test_default_client_factory_builds_aiomqtt_client() -> None:
    transport = AiomqttTransport("broker.local", 1884, username="svc", password="secret")

    client = transport._client_factory()

    assert isinstance(client, aiomqtt.Client)
