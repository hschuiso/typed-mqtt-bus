from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import TypeVar

T = TypeVar("T")


async def wait_until(predicate: Callable[[], bool], within: float = 2.0) -> None:
    async with asyncio.timeout(within):
        while not predicate():
            await asyncio.sleep(0.005)


async def take(iterator: AsyncIterator[T], count: int, within: float = 2.0) -> list[T]:
    items: list[T] = []
    async with asyncio.timeout(within):
        while len(items) < count:
            items.append(await anext(iterator))
    return items


async def assert_silent(iterator: AsyncIterator[T], within: float = 0.05) -> None:
    try:
        async with asyncio.timeout(within):
            item = await anext(iterator)
    except TimeoutError:
        return
    raise AssertionError(f"unexpected item: {item!r}")
