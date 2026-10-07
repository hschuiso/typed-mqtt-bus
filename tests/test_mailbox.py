import asyncio

import pytest

from typed_mqtt_bus.mailbox import Mailbox, MailboxClosed


async def test_drops_oldest_item_when_full() -> None:
    mailbox: Mailbox[int] = Mailbox(capacity=2)
    for item in range(4):
        mailbox.put(item)

    assert [await mailbox.get(), await mailbox.get()] == [2, 3]
    assert mailbox.dropped == 2


async def test_waiting_reader_wakes_on_put() -> None:
    mailbox: Mailbox[str] = Mailbox(capacity=1)
    reader = asyncio.create_task(mailbox.get())
    await asyncio.sleep(0)

    mailbox.put("hello")

    assert await reader == "hello"


async def test_close_drains_pending_items_then_stops() -> None:
    mailbox: Mailbox[int] = Mailbox(capacity=3)
    mailbox.put(1)
    mailbox.close()
    mailbox.put(2)

    assert await mailbox.get() == 1
    with pytest.raises(MailboxClosed):
        await mailbox.get()


def test_rejects_non_positive_capacity() -> None:
    with pytest.raises(ValueError, match="max_pending"):
        Mailbox[int](capacity=0)
