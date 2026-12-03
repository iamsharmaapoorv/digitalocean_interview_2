"""Pluggable job handlers.

A handler is an async function that receives a `JobContext` and returns a
JSON-serializable result. Handlers are looked up by job type, so supporting a new kind
of work means registering one more function; the worker itself does not change.
"""

import importlib
import inspect
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any
from uuid import UUID


@dataclass(frozen=True)
class JobContext:
    """What a handler knows about the execution it is performing.

    Delivery is at-least-once, so a handler can run more than once for the same job.
    `job_id` is stable across attempts and is the key to use when making side effects
    idempotent; `attempt` tells one execution from the next.
    """

    job_id: UUID
    attempt: int
    payload: dict[str, Any]


Handler = Callable[[JobContext], Awaitable[Any]]


class HandlerRegistry:
    """Maps a job type to the handler that executes it."""

    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}

    def register(self, job_type: str) -> Callable[[Handler], Handler]:
        """Decorator that registers `handler` for `job_type`."""

        def decorator(handler: Handler) -> Handler:
            if not inspect.iscoroutinefunction(handler):
                raise TypeError(f"handler for {job_type!r} must be an async function")
            if job_type in self._handlers:
                raise ValueError(f"a handler for {job_type!r} is already registered")
            self._handlers[job_type] = handler
            return handler

        return decorator

    def get(self, job_type: str) -> Handler | None:
        return self._handlers.get(job_type)

    def types(self) -> list[str]:
        return sorted(self._handlers)

    def __contains__(self, job_type: object) -> bool:
        return job_type in self._handlers


def load_registry(module_names: Iterable[str]) -> HandlerRegistry:
    """Build a registry from plugin modules.

    Each module must expose `register(registry: HandlerRegistry) -> None`. The API and
    the workers load the same modules, so the API can reject unknown job types at submit.
    """
    registry = HandlerRegistry()
    for name in module_names:
        module = importlib.import_module(name)
        register = getattr(module, "register", None)
        if not callable(register):
            raise TypeError(f"handler module {name!r} does not define register(registry)")
        register(registry)
    return registry
