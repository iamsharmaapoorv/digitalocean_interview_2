"""Runs the worker's background chores (reaper, scheduler, heartbeat) on a timer."""

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable
from contextlib import suppress

logger = logging.getLogger(__name__)


async def run_periodically(
    name: str,
    interval_seconds: float,
    action: Callable[[], Awaitable[object]],
    stop: asyncio.Event,
    rng: random.Random,
) -> None:
    """Call `action` roughly every `interval_seconds` until `stop` is set.

    A failing run is logged and the loop carries on, so a database blip cannot end a
    chore for good. The interval is jittered so that workers started together do not
    all hit the database at the same instant.
    """
    while not stop.is_set():
        try:
            await action()
        except Exception:
            logger.exception("periodic_task_failed", extra={"task": name})
        await sleep_unless_stopped(stop, interval_seconds * rng.uniform(0.8, 1.2))


async def sleep_unless_stopped(stop: asyncio.Event, seconds: float) -> None:
    """Sleep for `seconds`, waking early if `stop` is set."""
    with suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=seconds)
