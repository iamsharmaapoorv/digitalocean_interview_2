"""Application factory for the HTTP API."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from jobq.api.cache import TtlCache
from jobq.api.errors import install_error_handlers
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
    # Depth and stats are read on hot paths (every submit, every health probe), so they
    # are cached briefly: a spike of requests must not become a spike of COUNT queries.
    app.state.depth = TtlCache(store.depth, settings.depth_cache_seconds)
    app.state.stats = TtlCache(
        lambda: store.stats(settings.stats_window_seconds, settings.worker_ttl_seconds),
        settings.stats_cache_seconds,
    )
    install_error_handlers(app, settings.retry_after_seconds)
    for module in (health, jobs, queue, dead_letters, schedules, metrics):
        app.include_router(module.router)
    return app
