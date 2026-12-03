"""Entrypoint of the API process: `jobq-api`."""

import uvicorn
from fastapi import FastAPI

from jobq.api.app import create_app
from jobq.config import Settings
from jobq.handlers.registry import load_registry
from jobq.observability.logging import configure_logging
from jobq.store.postgres import PostgresJobStore


def build_app(settings: Settings) -> FastAPI:
    store = PostgresJobStore.from_url(
        settings.database_url,
        pool_size=settings.api_db_pool_size,
        acquire_timeout_seconds=settings.api_db_acquire_timeout_seconds,
        max_waiting=settings.api_db_max_waiting,
    )
    return create_app(settings, store, load_registry(settings.handler_module_names))


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    # log_config=None keeps uvicorn from installing its own handlers, so its logs go
    # through the JSON formatter like everything else.
    uvicorn.run(build_app(settings), host="0.0.0.0", port=settings.port, log_config=None)


if __name__ == "__main__":
    main()
