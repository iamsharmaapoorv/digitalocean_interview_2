import asyncio

import pytest

from jobq.api.cache import TtlCache


class Source:
    """Counts loads and returns a new value each time."""

    def __init__(self) -> None:
        self.loads = 0

    async def load(self) -> int:
        self.loads += 1
        await asyncio.sleep(0)  # let other tasks run, as a real query would
        return self.loads


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


async def test_a_value_is_reused_until_it_expires() -> None:
    source, clock = Source(), Clock()
    cache = TtlCache(source.load, ttl_seconds=5, clock=clock)

    first = await cache.get()
    clock.now += 4.9
    second = await cache.get()

    assert (first, second) == (1, 1)
    assert source.loads == 1


async def test_an_expired_value_is_reloaded() -> None:
    source, clock = Source(), Clock()
    cache = TtlCache(source.load, ttl_seconds=5, clock=clock)

    await cache.get()
    clock.now += 5
    reloaded = await cache.get()

    assert reloaded == 2


async def test_concurrent_readers_share_one_load() -> None:
    source = Source()
    cache = TtlCache(source.load, ttl_seconds=5)

    values = await asyncio.gather(*(cache.get() for _ in range(50)))

    assert set(values) == {1}
    assert source.loads == 1


async def test_a_ttl_of_zero_disables_caching() -> None:
    source = Source()
    cache = TtlCache(source.load, ttl_seconds=0)

    assert [await cache.get(), await cache.get()] == [1, 2]


async def test_a_failed_load_is_not_cached() -> None:
    calls = 0

    async def flaky() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError("database unreachable")
        return "ok"

    cache = TtlCache(flaky, ttl_seconds=5)

    with pytest.raises(ConnectionError):
        await cache.get()
    assert await cache.get() == "ok"
