"""A tiny time-based cache for values that are expensive to compute and fine to serve
slightly stale, such as queue depth."""

import asyncio
import time
from collections.abc import Awaitable, Callable


class TtlCache[T]:
    """Holds one value for `ttl_seconds`, then reloads it on the next read.

    Concurrent readers share a single reload, so a burst of requests costs one database
    query per TTL instead of one per request. A failed load is not cached.
    """

    def __init__(
        self,
        load: Callable[[], Awaitable[T]],
        ttl_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._load = load
        self._ttl = ttl_seconds
        self._clock = clock
        self._lock = asyncio.Lock()
        self._value: T | None = None
        self._expires_at: float | None = None

    async def get(self) -> T:
        if (value := self._fresh_value()) is not None:
            return value
        async with self._lock:
            # Another request may have reloaded the value while this one waited.
            if (value := self._fresh_value()) is not None:
                return value
            loaded = await self._load()
            self._value = loaded
            self._expires_at = self._clock() + self._ttl
            return loaded

    def _fresh_value(self) -> T | None:
        if self._expires_at is None or self._clock() >= self._expires_at:
            return None
        return self._value
