from typing import Any
from uuid import uuid4

import pytest

from jobq.domain.errors import PermanentError
from jobq.handlers.registry import HandlerRegistry, JobContext, load_registry


def context(payload: dict[str, Any], attempt: int = 1) -> JobContext:
    return JobContext(job_id=uuid4(), attempt=attempt, payload=payload)


async def noop(ctx: JobContext) -> Any:
    return None


def test_a_registered_handler_can_be_looked_up() -> None:
    registry = HandlerRegistry()

    registry.register("noop")(noop)

    assert registry.get("noop") is noop
    assert "noop" in registry
    assert registry.types() == ["noop"]


def test_an_unknown_type_has_no_handler() -> None:
    registry = HandlerRegistry()

    assert registry.get("missing") is None
    assert "missing" not in registry


def test_registering_a_type_twice_is_an_error() -> None:
    registry = HandlerRegistry()
    registry.register("noop")(noop)

    with pytest.raises(ValueError, match="already registered"):
        registry.register("noop")(noop)


def test_a_synchronous_handler_is_rejected() -> None:
    registry = HandlerRegistry()

    def blocking(ctx: JobContext) -> Any:
        return None

    with pytest.raises(TypeError, match="async"):
        registry.register("blocking")(blocking)  # type: ignore[arg-type]


def test_load_registry_registers_the_builtin_handlers() -> None:
    registry = load_registry(["jobq.handlers.builtin"])

    assert registry.types() == ["echo", "fail", "flaky", "sleep"]


def test_load_registry_rejects_a_module_without_a_register_function() -> None:
    with pytest.raises(TypeError, match="register"):
        load_registry(["jobq.domain.models"])


async def test_echo_returns_its_payload() -> None:
    handler = load_registry(["jobq.handlers.builtin"]).get("echo")
    assert handler is not None

    assert await handler(context({"a": 1})) == {"a": 1}


async def test_sleep_reports_how_long_it_slept() -> None:
    handler = load_registry(["jobq.handlers.builtin"]).get("sleep")
    assert handler is not None

    assert await handler(context({"seconds": 0})) == {"slept_seconds": 0.0}


async def test_flaky_fails_until_the_configured_attempt() -> None:
    handler = load_registry(["jobq.handlers.builtin"]).get("flaky")
    assert handler is not None

    with pytest.raises(RuntimeError):
        await handler(context({"fail_times": 2}, attempt=2))
    assert await handler(context({"fail_times": 2}, attempt=3)) == {"succeeded_on_attempt": 3}


async def test_fail_raises_a_retryable_or_a_permanent_error() -> None:
    handler = load_registry(["jobq.handlers.builtin"]).get("fail")
    assert handler is not None

    with pytest.raises(RuntimeError):
        await handler(context({}))
    with pytest.raises(PermanentError):
        await handler(context({"permanent": True}))
