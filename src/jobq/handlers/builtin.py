"""Built-in handlers, used for demos, smoke tests and load tests.

They double as examples of the handler contract. Real handlers live in their own module,
listed in JOBQ_HANDLER_MODULES, and follow the same pattern.
"""

import asyncio
from typing import Any

from jobq.domain.errors import PermanentError
from jobq.handlers.registry import HandlerRegistry, JobContext


async def echo(ctx: JobContext) -> Any:
    """Return the payload unchanged."""
    return ctx.payload


async def sleep(ctx: JobContext) -> Any:
    """Simulate I/O-bound work. Payload: {"seconds": 1.5}"""
    seconds = float(ctx.payload.get("seconds", 1.0))
    await asyncio.sleep(seconds)
    return {"slept_seconds": seconds}


async def flaky(ctx: JobContext) -> Any:
    """Fail a fixed number of times, then succeed. Payload: {"fail_times": 2}

    The failure depends only on the attempt number, which makes retry behaviour
    reproducible in demos and tests.
    """
    fail_times = int(ctx.payload.get("fail_times", 1))
    if ctx.attempt <= fail_times:
        raise RuntimeError(f"transient failure on attempt {ctx.attempt} of {fail_times}")
    return {"succeeded_on_attempt": ctx.attempt}


async def fail(ctx: JobContext) -> Any:
    """Always fail. Payload: {"permanent": true} fails without retries."""
    if ctx.payload.get("permanent"):
        raise PermanentError("this job can never succeed")
    raise RuntimeError("this job always fails")


def register(registry: HandlerRegistry) -> None:
    registry.register("echo")(echo)
    registry.register("sleep")(sleep)
    registry.register("flaky")(flaky)
    registry.register("fail")(fail)
