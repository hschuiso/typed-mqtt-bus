# typed-mqtt-bus

[![ci](https://github.com/RobinChiHsu/typed-mqtt-bus/actions/workflows/ci.yml/badge.svg)](https://github.com/RobinChiHsu/typed-mqtt-bus/actions/workflows/ci.yml)

Typed publish/subscribe over MQTT for asyncio applications. Topics are declared once, together with
the pydantic model they carry, and the type checker follows them all the way to the subscriber.

![examples/sensors.py running against Mosquitto next to the raw broker traffic](docs/demo.gif)

On the left is everything that crosses the broker. On the right,
[`examples/sensors.py`](examples/sensors.py) simulates sensors on two production lines, turns
readings above 80 C into alerts and prints only the alerts of the `north` line: the topic
parameters are matched on the broker side and every payload arrives as a validated pydantic model.

```python
from pydantic import BaseModel

from typed_mqtt_bus import Bus, Topic
from typed_mqtt_bus.mqtt import AiomqttTransport


class Reading(BaseModel):
    celsius: float


READINGS = Topic("sites/{site}/sensors/{sensor}/temperature", Reading)


async def main() -> None:
    async with AiomqttTransport("broker.local") as transport, Bus(transport) as bus:
        async with bus.subscribe(READINGS, params={"site": "lab"}) as readings:
            await bus.publish(
                READINGS, Reading(celsius=21.5), params={"site": "lab", "sensor": "t1"}
            )

            async for envelope in readings:
                envelope.message.celsius  # float, checked by mypy
                envelope.params["sensor"]  # "t1", parsed from the topic
```

## Why

Plain MQTT clients hand you a topic string and a bag of bytes. In a project with more than a few
message types that turns into:

- topic strings assembled by hand in many places, drifting apart over time,
- JSON parsing and validation repeated in every handler, or skipped,
- one malformed message crashing a consumer loop,
- a slow consumer stalling every other subscriber that shares the client,
- reconnect logic that forgets to subscribe again.

`typed-mqtt-bus` moves those concerns into one small layer.

## Install

```bash
pip install "typed-mqtt-bus[aiomqtt]"
```

The core only depends on pydantic. The `aiomqtt` extra adds the network transport.

## Features

**Topic templates.** `Topic("plant/{line}/alerts", Alert)` builds concrete names for publishing
(`topic.name(line="north")`), MQTT filters for subscribing (`topic.filter()` gives
`plant/+/alerts`) and parses parameters back out of incoming topics. Templates and parameter values
are validated, so a value such as `"a/b"` or `"+"` can never change the shape of a topic.

**Typed messages.** `publish` only accepts the model bound to the topic, and every subscription
yields `Envelope[M]` with the decoded message, the topic parameters, the QoS and the retained flag.
The codec is pluggable; JSON through pydantic is the default.

**Invalid payloads do not take the bus down.** A message that fails validation is passed to
`on_invalid` (logged by default) and counted in `bus.invalid_messages`. Other subscribers, and
later messages, are unaffected. When several subscriptions use the same model, each message is
decoded only once.

**Isolated, bounded subscribers.** Every subscription has its own mailbox. When a consumer falls
behind, the oldest pending messages are dropped and counted in `subscription.dropped`, while other
subscriptions keep flowing.

**Shared broker subscriptions.** Subscriptions with the same filter share a single broker
subscription, tracked with reference counting. The broker is only told to unsubscribe when the
last local subscriber leaves, and a later subscription asking for a higher QoS upgrades it.

**Reconnects that restore state.** `AiomqttTransport` reconnects with exponential backoff, replays
every active subscription on the new connection, and holds `publish` calls until the connection is
back (up to `publish_timeout`, then `ConnectionError`).

**An in-memory broker for tests.** `InMemoryBroker` implements wildcard matching, retained messages
and QoS downgrade, so application code can be tested without a running broker:

```python
async def test_alert_is_raised() -> None:
    broker = InMemoryBroker()
    async with Bus(broker.client()) as bus, bus.subscribe(ALERTS) as alerts:
        await run_rules_once(bus)
        envelope = await anext(alerts)

    assert envelope.message.sensor == "t1"
    assert broker.history[0].topic == "plant/north/sensors/t1/temperature"
```

## Design

```
 publish(topic, model) ──▶ Codec.encode ──▶ Transport ──▶ broker
                                                           │
 Subscription ◀── mailbox ◀── dispatch ◀── Codec.decode ◀──┘
 Subscription ◀── mailbox ◀──┘   (match topic, bound params, decode once per model)
```

- `Transport` is a four-method protocol (`publish`, `subscribe`, `unsubscribe`, `messages`). The bus
  depends only on it, which is how the same code runs on the in-memory broker and on aiomqtt.
- A single pump task reads from the transport and dispatches synchronously into mailboxes, so a
  consumer can never block the pump.
- `AiomqttTransport` talks to the network through a small `MqttClient` protocol. The test suite uses
  it to simulate refused connections, dropped sessions and failing requests without sockets, and a
  separate integration suite runs against a real mosquitto broker in CI.

## Limitations

- A second local subscription to a filter that is already active does not receive the broker's
  retained messages again, because the broker subscription is shared. Subscribe before publishing
  if a consumer depends on retained state.
- Messages published while the bus has no matching local subscription are not buffered.

## Example

[`examples/sensors.py`](examples/sensors.py) simulates temperature sensors, a rule that turns high
readings into alerts and a consumer for one production line. It runs on the in-memory broker, or
against a real one with `--broker localhost`.

## Development

```bash
uv sync
uv run pytest                                   # unit tests with branch coverage
MQTT_BROKER=localhost:1883 uv run pytest -rs    # include broker integration tests
uv run mypy
uv run ruff check .
```

A local broker for the integration tests:

```bash
docker run --rm -p 1883:1883 eclipse-mosquitto:2 mosquitto -c /mosquitto-no-auth.conf
```

## License

MIT
