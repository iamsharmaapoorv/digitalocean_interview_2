"""Entrypoint of the worker process: `jobq-worker`."""

import asyncio
import signal

from jobq.config import Settings
from jobq.handlers.registry import load_registry
from jobq.observability.logging import configure_logging
from jobq.store.postgres import PostgresJobStore
from jobq.worker.health import start_health_server
from jobq.worker.runner import Worker


async def run(settings: Settings) -> None:
    store = PostgresJobStore.from_url(
        settings.database_url,
        pool_size=settings.worker_db_pool_size,
        acquire_timeout_seconds=settings.worker_db_acquire_timeout_seconds,
    )
    worker = Worker(store, load_registry(settings.handler_module_names), settings)
    # The platform sends SIGTERM before it stops a container. The worker then stops
    # claiming, lets running jobs finish and hands back the ones that do not.
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, worker.stop)
    health = (
        await start_health_server(settings.worker_health_port)
        if settings.worker_health_port
        else None
    )
    # Do not wait for the database: the worker keeps polling until it is reachable.
    await store.open()
    try:
        await worker.run()
    finally:
        await store.close()
        if health is not None:
            health.close()


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    asyncio.run(run(settings))


if __name__ == "__main__":
    main()
