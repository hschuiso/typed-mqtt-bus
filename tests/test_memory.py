import pytest

from tests.helpers import assert_silent, take
from typed_mqtt_bus import InMemoryBroker, RawMessage


def message(topic: str, payload: bytes = b"x", *, qos: int = 0, retain: bool = False) -> RawMessage:
    return RawMessage(topic=topic, payload=payload, qos=qos, retain=retain)


async def test_delivers_to_matching_subscribers_only() -> None:
    broker = InMemoryBroker()
    listener, other, publisher = broker.client(), broker.client(), broker.client()
    await listener.subscribe("rooms/+/temperature")
    await other.subscribe("rooms/+/humidity")

    await publisher.publish(message("rooms/lab/temperature", b"21.5"))

    assert await take(listener.messages(), 1) == [message("rooms/lab/temperature", b"21.5")]
    await assert_silent(other.messages())


async def test_overlapping_filters_deliver_once_with_highest_granted_qos() -> None:
    broker = InMemoryBroker()
    client = broker.client()
    await client.subscribe("rooms/#", qos=0)
    await client.subscribe("rooms/+/temperature", qos=1)
    messages = client.messages()

    await client.publish(message("rooms/lab/temperature", qos=2))

    assert await take(messages, 1) == [message("rooms/lab/temperature", qos=1)]
    await assert_silent(messages)


async def test_delivered_qos_never_exceeds_published_qos() -> None:
    broker = InMemoryBroker()
    client = broker.client()
    await client.subscribe("alerts", qos=2)

    await client.publish(message("alerts", qos=0))

    assert (await take(client.messages(), 1))[0].qos == 0


async def test_new_subscriber_receives_retained_message() -> None:
    broker = InMemoryBroker()
    publisher, late = broker.client(), broker.client()
    await publisher.publish(message("devices/d1/status", b"online", retain=True))

    await late.subscribe("devices/+/status")

    received = await take(late.messages(), 1)
    assert received == [message("devices/d1/status", b"online", retain=True)]
    assert broker.retained == {"devices/d1/status": received[0]}


async def test_live_delivery_clears_retain_flag() -> None:
    broker = InMemoryBroker()
    client = broker.client()
    await client.subscribe("devices/+/status")

    await client.publish(message("devices/d1/status", b"online", retain=True))

    assert (await take(client.messages(), 1))[0].retain is False


async def test_empty_retained_payload_clears_retained_message() -> None:
    broker = InMemoryBroker()
    client = broker.client()
    await client.publish(message("devices/d1/status", b"online", retain=True))

    await client.publish(message("devices/d1/status", b"", retain=True))

    assert broker.retained == {}


async def test_unsubscribe_stops_delivery() -> None:
    broker = InMemoryBroker()
    client = broker.client()
    await client.subscribe("alerts")
    await client.unsubscribe("alerts")

    await client.publish(message("alerts"))

    assert client.subscriptions == {}
    await assert_silent(client.messages())


async def test_history_records_every_publish() -> None:
    broker = InMemoryBroker()
    client = broker.client()

    await client.publish(message("a"))
    await client.publish(message("b"))

    assert [item.topic for item in broker.history] == ["a", "b"]


async def test_close_ends_message_stream_and_detaches_client() -> None:
    broker = InMemoryBroker()
    client, publisher = broker.client(), broker.client()
    await client.subscribe("#")

    await client.close()
    await client.close()
    await publisher.publish(message("after-close"))

    assert [item async for item in client.messages()] == []
    with pytest.raises(ConnectionError):
        await client.publish(message("a"))


async def test_rejects_invalid_filter_and_topic() -> None:
    client = InMemoryBroker().client()

    with pytest.raises(ValueError, match="filter"):
        await client.subscribe("a/#/b")
    with pytest.raises(ValueError, match="topic name"):
        await client.publish(message("a/+"))
