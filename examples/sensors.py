import argparse
import asyncio
import random
from contextlib import AsyncExitStack

from pydantic import BaseModel, Field

from typed_mqtt_bus import Bus, InMemoryBroker, Topic, Transport
from typed_mqtt_bus.mqtt import AiomqttTransport


class Reading(BaseModel):
    celsius: float = Field(ge=-50, le=150)


class Alert(BaseModel):
    sensor: str
    celsius: float


READINGS = Topic("plant/{line}/sensors/{sensor}/temperature", Reading)
ALERTS = Topic("plant/{line}/alerts", Alert)


async def simulate_sensor(bus: Bus, line: str, sensor: str, count: int) -> None:
    for _ in range(count):
        reading = Reading(celsius=round(random.uniform(20, 95), 1))
        await bus.publish(READINGS, reading, params={"line": line, "sensor": sensor})
        await asyncio.sleep(0.05)


async def watch_temperatures(bus: Bus, limit: float) -> None:
    async with bus.subscribe(READINGS) as readings:
        async for envelope in readings:
            if envelope.message.celsius > limit:
                alert = Alert(sensor=envelope.params["sensor"], celsius=envelope.message.celsius)
                await bus.publish(ALERTS, alert, params={"line": envelope.params["line"]})


async def print_alerts(bus: Bus, line: str) -> None:
    async with bus.subscribe(ALERTS, params={"line": line}) as alerts:
        async for envelope in alerts:
            alert = envelope.message
            print(f"[{line}] {alert.sensor} is at {alert.celsius} C")


async def main(broker: str | None) -> None:
    async with AsyncExitStack() as stack:
        transport: Transport
        if broker:
            transport = await stack.enter_async_context(AiomqttTransport(broker))
        else:
            transport = InMemoryBroker().client()
        bus = await stack.enter_async_context(Bus(transport))

        background = [
            asyncio.create_task(watch_temperatures(bus, limit=80)),
            asyncio.create_task(print_alerts(bus, line="north")),
        ]
        await asyncio.sleep(0.1)
        await asyncio.gather(
            simulate_sensor(bus, "north", "t1", 20),
            simulate_sensor(bus, "north", "t2", 20),
            simulate_sensor(bus, "south", "t1", 20),
        )
        await asyncio.sleep(0.2)
        for task in background:
            task.cancel()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulated sensors raising alerts over MQTT.")
    parser.add_argument("--broker", help="MQTT broker hostname, in-memory broker when omitted")
    asyncio.run(main(parser.parse_args().broker))
