"""Application factory for the HTTP API."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from jobq.api.routes import dead_letters, health, jobs, metrics, queue, schedules
from jobq.config import Settings
from jobq.handlers.registry import HandlerRegistry
from jobq.store.postgres import PostgresJobStore


def create_app(settings: Settings, store: PostgresJobStore, registry: HandlerRegistry) -> FastAPI:
    """Wire the API around its collaborators.

    The store and registry are passed in rather than created here, so tests can supply
    their own and the same factory serves production.
    """
    if settings.api_key is None:
        raise ValueError("JOBQ_API_KEY must be set to run the API")

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        # Do not wait for the database: the API should start, report not-ready on
        # /readyz, and recover on its own once Postgres is reachable.
        await store.open()
        yield
        await store.close()

    app = FastAPI(
        title="jobq",
        description="Asynchronous job queue with retries, dead-lettering and scheduling.",
        version="0.1.0",
        lifespan=lifespan,
        max_body_size=settings.max_body_bytes,
    )
    app.state.settings = settings
    app.state.store = store
    app.state.registry = registry
    for module in (health, jobs, queue, dead_letters, schedules, metrics):
        app.include_router(module.router)
    return app
