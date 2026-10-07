from __future__ import annotations

import os
from uuid import uuid4

import pytest
from pydantic import BaseModel

from tests.helpers import take
from typed_mqtt_bus import Bus, RawMessage, Topic
from typed_mqtt_bus.mqtt import AiomqttTransport

BROKER = os.environ.get("MQTT_BROKER", "")

pytestmark = [
    pytest.mark.broker,
    pytest.mark.skipif(not BROKER, reason="set MQTT_BROKER=host[:port] to run"),
]


class Ping(BaseModel):
    seq: int


def connect() -> AiomqttTransport:
    host, _, port = BROKER.partition(":")
    return AiomqttTransport(host, int(port or 1883), connect_timeout=5.0)


def unique_topic() -> Topic[Ping]:
    return Topic(f"typed-mqtt-bus-tests/{uuid4().hex}/{{node}}/ping", Ping)


async def test_round_trip_through_real_broker() -> None:
    topic = unique_topic()

    async with connect() as transport, Bus(transport) as bus, bus.subscribe(topic) as pings:
        await bus.publish(topic, Ping(seq=1), params={"node": "n1"}, qos=1)
        [envelope] = await take(pings, 1, within=5.0)

    assert envelope.message == Ping(seq=1)
    assert envelope.params == {"node": "n1"}


async def test_retained_message_reaches_later_client() -> None:
    topic = unique_topic()

    async with connect() as transport, Bus(transport) as bus:
        await bus.publish(topic, Ping(seq=7), params={"node": "n1"}, qos=1, retain=True)

    try:
        async with connect() as transport, Bus(transport) as bus, bus.subscribe(topic) as pings:
            [envelope] = await take(pings, 1, within=5.0)
    finally:
        async with connect() as transport:
            await transport.publish(RawMessage(topic.name(node="n1"), b"", qos=1, retain=True))

    assert envelope.retained is True
    assert envelope.message == Ping(seq=7)
