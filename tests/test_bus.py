from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import TypeVar, assert_type, cast

import pytest
from pydantic import BaseModel, ConfigDict

from tests.helpers import assert_silent, take, wait_until
from typed_mqtt_bus import (
    Bus,
    Envelope,
    InMemoryBroker,
    InMemoryTransport,
    InvalidMessage,
    JsonCodec,
    RawMessage,
    Topic,
)

M = TypeVar("M", bound=BaseModel)


class Reading(BaseModel):
    celsius: float


class Status(BaseModel):
    online: bool


class AnyPayload(BaseModel):
    model_config = ConfigDict(extra="allow")


READINGS = Topic("sites/{site}/sensors/{sensor}/reading", Reading)
STATUS = Topic("devices/{device}/status", Status)
DEVICE_ANY = Topic("devices/{device}/{kind}", AnyPayload)


@pytest.fixture
def broker() -> InMemoryBroker:
    return InMemoryBroker()


@pytest.fixture
def transport(broker: InMemoryBroker) -> InMemoryTransport:
    return broker.client()


@pytest.fixture
async def bus(transport: InMemoryTransport) -> AsyncIterator[Bus]:
    async with Bus(transport) as bus:
        yield bus


class CountingCodec(JsonCodec):
    def __init__(self) -> None:
        self.decoded = 0

    def decode(self, payload: bytes, model: type[M]) -> M:
        self.decoded += 1
        return super().decode(payload, model)


class FlakyTransport(InMemoryTransport):
    def __init__(self, broker: InMemoryBroker) -> None:
        super().__init__(broker)
        self.subscribe_attempts = 0
        self.fail_subscribe = True
        self.fail_unsubscribe = False

    async def subscribe(self, topic_filter: str, qos: int = 0) -> None:
        self.subscribe_attempts += 1
        if self.fail_subscribe:
            raise ConnectionError("broker unavailable")
        await super().subscribe(topic_filter, qos)

    async def unsubscribe(self, topic_filter: str) -> None:
        if self.fail_unsubscribe:
            raise ConnectionError("broker unavailable")
        await super().unsubscribe(topic_filter)


class BrokenStreamTransport(InMemoryTransport):
    async def messages(self) -> AsyncIterator[RawMessage]:
        raise ConnectionError("stream lost")
        yield


async def test_round_trips_typed_message_with_topic_parameters(bus: Bus) -> None:
    async with bus.subscribe(READINGS) as readings:
        await bus.publish(READINGS, Reading(celsius=21.5), params={"site": "lab", "sensor": "t1"})

        [envelope] = await take(readings, 1)

    assert_type(envelope, Envelope[Reading])
    assert envelope.message == Reading(celsius=21.5)
    assert envelope.topic == "sites/lab/sensors/t1/reading"
    assert envelope.params == {"site": "lab", "sensor": "t1"}
    assert envelope.retained is False


async def test_bound_parameters_narrow_the_subscription(bus: Bus) -> None:
    async with bus.subscribe(READINGS, params={"site": "lab"}) as lab:
        await bus.publish(READINGS, Reading(celsius=1), params={"site": "roof", "sensor": "t1"})
        await bus.publish(READINGS, Reading(celsius=2), params={"site": "lab", "sensor": "t1"})

        [envelope] = await take(lab, 1)
        await assert_silent(lab)

    assert envelope.message.celsius == 2


async def test_dispatches_only_to_subscriptions_that_match(bus: Bus) -> None:
    async with (
        bus.subscribe(READINGS) as everywhere,
        bus.subscribe(READINGS, params={"site": "lab"}) as lab,
        bus.subscribe(STATUS) as status,
    ):
        await bus.publish(READINGS, Reading(celsius=4), params={"site": "roof", "sensor": "t1"})

        [envelope] = await take(everywhere, 1)
        await assert_silent(lab)
        await assert_silent(status)

    assert envelope.params["site"] == "roof"


async def test_subscriptions_share_one_broker_subscription(
    bus: Bus, transport: InMemoryTransport
) -> None:
    first = await bus.subscribe(READINGS).__aenter__()
    second = await bus.subscribe(READINGS).__aenter__()
    assert transport.subscriptions == {"sites/+/sensors/+/reading": 0}

    await bus.publish(READINGS, Reading(celsius=3), params={"site": "a", "sensor": "b"})
    assert len(await take(first, 1)) == len(await take(second, 1)) == 1

    await first.close()
    assert transport.subscriptions == {"sites/+/sensors/+/reading": 0}
    await second.close()
    assert transport.subscriptions == {}


async def test_higher_qos_subscription_upgrades_broker_subscription(
    bus: Bus, transport: InMemoryTransport
) -> None:
    async with bus.subscribe(STATUS, qos=1), bus.subscribe(STATUS, qos=0):
        assert transport.subscriptions == {"devices/+/status": 1}


async def test_retained_message_reaches_new_subscription(bus: Bus) -> None:
    await bus.publish(STATUS, Status(online=True), params={"device": "d1"}, retain=True)

    async with bus.subscribe(STATUS) as status:
        [envelope] = await take(status, 1)

    assert envelope.retained is True
    assert envelope.message.online is True


async def test_invalid_payload_is_reported_and_stream_continues(
    transport: InMemoryTransport,
) -> None:
    invalid: list[InvalidMessage] = []

    async with Bus(transport, on_invalid=invalid.append) as bus, bus.subscribe(STATUS) as status:
        await transport.publish(RawMessage("devices/d1/status", b'{"online": "maybe"}'))
        await bus.publish(STATUS, Status(online=False), params={"device": "d1"})

        [envelope] = await take(status, 1)

    assert envelope.message.online is False
    assert [item.raw.topic for item in invalid] == ["devices/d1/status"]
    assert invalid[0].model is Status
    assert bus.invalid_messages == 1


async def test_invalid_payload_is_logged_by_default(
    bus: Bus, transport: InMemoryTransport, caplog: pytest.LogCaptureFixture
) -> None:
    async with bus.subscribe(STATUS):
        await transport.publish(RawMessage("devices/d1/status", b"not json"))
        await wait_until(lambda: bus.invalid_messages == 1)

    assert "devices/d1/status" in caplog.text


async def test_failing_invalid_handler_does_not_stop_delivery(
    transport: InMemoryTransport, caplog: pytest.LogCaptureFixture
) -> None:
    def explode(_: InvalidMessage) -> None:
        raise RuntimeError("handler bug")

    async with Bus(transport, on_invalid=explode) as bus, bus.subscribe(STATUS) as status:
        await transport.publish(RawMessage("devices/d1/status", b"{}"))
        await bus.publish(STATUS, Status(online=True), params={"device": "d1"})

        assert len(await take(status, 1)) == 1
    assert "handler bug" in caplog.text


async def test_each_model_decodes_once_per_message(transport: InMemoryTransport) -> None:
    codec = CountingCodec()

    async with (
        Bus(transport, codec=codec) as bus,
        bus.subscribe(STATUS) as first,
        bus.subscribe(STATUS) as second,
        bus.subscribe(DEVICE_ANY) as anything,
    ):
        await bus.publish(STATUS, Status(online=True), params={"device": "d1"})
        await take(first, 1)
        await take(second, 1)
        [envelope] = await take(anything, 1)

    assert codec.decoded == 2
    assert envelope.params == {"device": "d1", "kind": "status"}


async def test_overlapping_topics_decode_independently(
    bus: Bus, transport: InMemoryTransport
) -> None:
    async with bus.subscribe(STATUS) as status, bus.subscribe(DEVICE_ANY) as anything:
        await transport.publish(RawMessage("devices/d1/status", b'{"battery": 80}'))

        [envelope] = await take(anything, 1)
        await assert_silent(status)

    assert envelope.message.model_extra == {"battery": 80}
    assert bus.invalid_messages == 1


async def test_slow_consumer_keeps_newest_messages(bus: Bus) -> None:
    async with bus.subscribe(READINGS, max_pending=2) as readings:
        for value in range(5):
            await bus.publish(READINGS, Reading(celsius=value), params={"site": "a", "sensor": "b"})
        await wait_until(lambda: readings.dropped == 3)

        received = await take(readings, 2)

    assert [item.message.celsius for item in received] == [3, 4]


async def test_publish_validates_model_and_parameters(bus: Bus) -> None:
    wrong_topic = cast("Topic[BaseModel]", READINGS)
    with pytest.raises(TypeError, match="Reading"):
        await bus.publish(wrong_topic, Status(online=True), params={"site": "a", "sensor": "b"})
    with pytest.raises(ValueError, match="sensor"):
        await bus.publish(READINGS, Reading(celsius=1), params={"site": "a"})


async def test_closing_bus_ends_iteration_and_unsubscribes(transport: InMemoryTransport) -> None:
    received: list[float] = []

    async with Bus(transport) as bus:
        subscription = await bus.subscribe(READINGS).__aenter__()

        async def consume() -> None:
            async for envelope in subscription:
                received.append(envelope.message.celsius)

        consumer = asyncio.create_task(consume())
        await bus.publish(READINGS, Reading(celsius=9), params={"site": "a", "sensor": "b"})
        await wait_until(lambda: received == [9])

    await asyncio.wait_for(consumer, timeout=1.0)
    assert transport.subscriptions == {}


async def test_lost_message_stream_closes_subscriptions(
    bus: Bus, transport: InMemoryTransport
) -> None:
    async with bus.subscribe(STATUS) as status:
        await transport.close()

        assert [envelope async for envelope in status] == []


async def test_failing_message_stream_is_logged(
    broker: InMemoryBroker, caplog: pytest.LogCaptureFixture
) -> None:
    async with Bus(BrokenStreamTransport(broker)) as bus:
        await wait_until(lambda: "stream lost" in caplog.text)
        with pytest.raises(RuntimeError, match="not running"):
            await bus.subscribe(STATUS).__aenter__()


async def test_failed_broker_subscribe_is_rolled_back(broker: InMemoryBroker) -> None:
    transport = FlakyTransport(broker)

    async with Bus(transport) as bus:
        with pytest.raises(ConnectionError):
            await bus.subscribe(STATUS).__aenter__()

        transport.fail_subscribe = False
        async with bus.subscribe(STATUS):
            assert transport.subscribe_attempts == 2


async def test_unsubscribe_failure_on_shutdown_is_logged(
    broker: InMemoryBroker, caplog: pytest.LogCaptureFixture
) -> None:
    transport = FlakyTransport(broker)
    transport.fail_subscribe = False

    async with Bus(transport) as bus:
        await bus.subscribe(STATUS).__aenter__()
        transport.fail_unsubscribe = True

    assert "devices/+/status" in caplog.text


async def test_lifecycle_misuse_is_rejected(transport: InMemoryTransport) -> None:
    bus = Bus(transport)
    with pytest.raises(RuntimeError, match="not running"):
        await bus.subscribe(STATUS).__aenter__()

    async with bus:
        unopened = bus.subscribe(STATUS)
        with pytest.raises(RuntimeError, match="async with"):
            await anext(unopened)
        with pytest.raises(RuntimeError, match="already"):
            await bus.__aenter__()
        with pytest.raises(ValueError, match="max_pending"):
            bus.subscribe(STATUS, max_pending=0)
        with pytest.raises(ValueError, match="unknown parameter"):
            bus.subscribe(STATUS, params={"room": "a"})

        subscription = await bus.subscribe(STATUS).__aenter__()
        await subscription.close()
        await subscription.close()
