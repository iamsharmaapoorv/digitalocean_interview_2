import asyncio
import random
import time

from jobq.worker.periodic import run_periodically, sleep_unless_stopped


async def test_the_action_runs_repeatedly_until_stopped() -> None:
    stop = asyncio.Event()
    runs = 0

    async def action() -> None:
        nonlocal runs
        runs += 1
        if runs == 3:
            stop.set()

    await asyncio.wait_for(run_periodically("test", 0.001, action, stop, random.Random(0)), 2)

    assert runs == 3


async def test_a_failing_run_does_not_end_the_loop() -> None:
    stop = asyncio.Event()
    runs = 0

    async def action() -> None:
        nonlocal runs
        runs += 1
        if runs == 1:
            raise RuntimeError("database unreachable")
        stop.set()

    await asyncio.wait_for(run_periodically("test", 0.001, action, stop, random.Random(0)), 2)

    assert runs == 2


async def test_stopping_cuts_the_wait_short() -> None:
    stop = asyncio.Event()
    started = time.monotonic()
    asyncio.get_running_loop().call_later(0.01, stop.set)

    await sleep_unless_stopped(stop, 30)

    assert time.monotonic() - started < 5
