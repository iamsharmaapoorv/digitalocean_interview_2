"""How the API behaves when it is offered more than it can take."""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from fastapi import FastAPI
from psycopg_pool import AsyncConnectionPool
from pydantic import SecretStr

from jobq.api.app import create_app
from jobq.config import Settings
from jobq.domain.models import NewJob
from jobq.handlers.registry import HandlerRegistry
from jobq.store.postgres import PostgresJobStore
from tests.conftest import API_KEY, Database

ECHO = {"type": "echo"}


@asynccontextmanager
async def client_for(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://jobq.test", headers={"X-API-Key": API_KEY}
    ) as http:
        yield http


def with_settings(settings: Settings, **changes: Any) -> Settings:
    return settings.model_copy(update=changes)


async def fill(store: PostgresJobStore, count: int, **fields: Any) -> None:
    for _ in range(count):
        await store.enqueue(NewJob(**{"type": "echo", **fields}))


# -- admission control: 429 when the queue is full ------------------------------------


async def test_submissions_are_refused_once_the_queue_is_full(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry, db: Database
) -> None:
    app = create_app(with_settings(settings, max_pending=3, retry_after_seconds=7), store, registry)

    async with client_for(app) as client:
        accepted = [await client.post("/v1/jobs", json=ECHO) for _ in range(3)]
        refused = await client.post("/v1/jobs", json=ECHO)

    assert [response.status_code for response in accepted] == [202, 202, 202]
    assert refused.status_code == 429
    assert refused.headers["retry-after"] == "7"
    assert "queue is full" in refused.json()["detail"]
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 3}]


async def test_submissions_are_accepted_again_once_workers_catch_up(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry
) -> None:
    app = create_app(with_settings(settings, max_pending=2), store, registry)
    await fill(store, 2)

    async with client_for(app) as client:
        while_full = await client.post("/v1/jobs", json=ECHO)
        await store.claim("worker-1", limit=1, lease_grace_seconds=30)  # a job starts
        after = await client.post("/v1/jobs", json=ECHO)

    assert while_full.status_code == 429
    assert after.status_code == 202


async def test_delayed_jobs_and_retries_count_towards_the_limit(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry
) -> None:
    app = create_app(with_settings(settings, max_pending=1), store, registry)
    await fill(store, 1, run_at=datetime.now(UTC) + timedelta(hours=1))

    async with client_for(app) as client:
        response = await client.post("/v1/jobs", json=ECHO)

    assert response.status_code == 429


async def test_a_limit_of_zero_means_no_limit(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry
) -> None:
    app = create_app(with_settings(settings, max_pending=0), store, registry)
    await fill(store, 5)

    async with client_for(app) as client:
        response = await client.post("/v1/jobs", json=ECHO)

    assert response.status_code == 202


async def test_a_full_queue_still_answers_reads_and_operator_actions(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry
) -> None:
    app = create_app(with_settings(settings, max_pending=1), store, registry)
    await fill(store, 1)

    async with client_for(app) as client:
        depth = await client.get("/v1/queue/depth")
        drained = await client.post("/v1/queue/drain")
        submit = await client.post("/v1/jobs", json=ECHO)

    assert depth.status_code == 200
    assert drained.json() == {"cancelled": 1}
    assert submit.status_code == 202  # draining made room


async def test_a_burst_is_absorbed_up_to_the_limit_and_nothing_accepted_is_lost(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry, db: Database
) -> None:
    """300 submissions at once against a limit of 100: every one gets a clear answer,
    and every 202 corresponds to a stored job."""
    app = create_app(with_settings(settings, max_pending=100), store, registry)

    async with client_for(app) as client:
        responses = await asyncio.gather(*(client.post("/v1/jobs", json=ECHO) for _ in range(300)))

    statuses = [response.status_code for response in responses]
    accepted = statuses.count(202)
    assert set(statuses) <= {202, 429}
    assert statuses.count(429) > 0
    assert accepted >= 100
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": accepted}]


# -- cached depth ---------------------------------------------------------------------


async def test_depth_is_served_from_a_cache_so_a_spike_does_not_multiply_queries(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry
) -> None:
    app = create_app(with_settings(settings, depth_cache_seconds=60), store, registry)

    async with client_for(app) as client:
        before = (await client.get("/v1/queue/depth")).json()
        await fill(store, 3)
        after = (await client.get("/v1/queue/depth")).json()

    assert before["ready"] == 0
    assert after["ready"] == 0  # still the cached answer
    assert (await store.depth()).ready == 3


async def test_stats_are_served_from_a_cache(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry
) -> None:
    app = create_app(with_settings(settings, stats_cache_seconds=60), store, registry)

    async with client_for(app) as client:
        await client.get("/metrics")
        await fill(store, 3)
        metrics = (await client.get("/metrics")).text
        stats = (await client.get("/v1/queue/stats")).json()

    assert 'jobq_queue_jobs{state="ready"} 0' in metrics.splitlines()
    assert stats["depth"]["ready"] == 0


# -- database saturation: 503, never a hang or a 500 ----------------------------------


@asynccontextmanager
async def app_with_exhausted_pool(
    settings: Settings, registry: HandlerRegistry, max_waiting: int = 0
) -> AsyncIterator[FastAPI]:
    """An API whose only database connection is busy with another request."""
    pool = AsyncConnectionPool(
        settings.database_url,
        min_size=1,
        max_size=1,
        timeout=0.2,
        max_waiting=max_waiting,
        kwargs={"autocommit": True, "prepare_threshold": None},
        open=False,
    )
    await pool.open(wait=True)
    try:
        async with pool.connection():
            yield create_app(settings, PostgresJobStore(pool), registry)
    finally:
        await pool.close()


async def test_requests_get_503_when_no_connection_frees_up_in_time(
    settings: Settings, registry: HandlerRegistry, db: Database
) -> None:
    async with app_with_exhausted_pool(settings, registry) as app, client_for(app) as client:
        submit = await client.post("/v1/jobs", json=ECHO)
        read = await client.get("/v1/queue/depth")

    assert submit.status_code == 503
    assert submit.headers["retry-after"] == str(settings.retry_after_seconds)
    assert "retry" in submit.json()["detail"]
    assert read.status_code == 503
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 0}]


async def test_requests_beyond_the_waiting_limit_fail_immediately(
    settings: Settings, registry: HandlerRegistry
) -> None:
    async with (
        app_with_exhausted_pool(settings, registry, max_waiting=2) as app,
        client_for(app) as client,
    ):
        started = time.monotonic()
        responses = await asyncio.gather(*(client.post("/v1/jobs", json=ECHO) for _ in range(20)))
        elapsed = time.monotonic() - started

    assert {response.status_code for response in responses} == {503}
    # Two requests waited out the 0.2s timeout; the other eighteen were turned away at
    # once instead of queueing behind them.
    assert elapsed < 2


async def test_requests_get_503_when_the_database_is_down(registry: HandlerRegistry) -> None:
    settings = Settings(
        database_url="postgresql://jobq:jobq@127.0.0.1:1/jobq",
        api_key=SecretStr(API_KEY),
        depth_cache_seconds=0,
    )
    store = PostgresJobStore.from_url(
        settings.database_url, pool_size=1, acquire_timeout_seconds=0.2
    )
    await store.open()
    try:
        async with client_for(create_app(settings, store, registry)) as client:
            submit = await client.post("/v1/jobs", json=ECHO)
            status = await client.get("/v1/jobs/00000000-0000-0000-0000-000000000000")
            live = await client.get("/healthz")
    finally:
        await store.close()

    assert submit.status_code == 503
    assert status.status_code == 503
    assert live.status_code == 200  # the process itself is fine and must not be restarted


# -- backlog health -------------------------------------------------------------------


async def test_backlog_check_passes_while_workers_keep_up(
    app: FastAPI, store: PostgresJobStore
) -> None:
    await fill(store, 2)
    await fill(store, 1, run_at=datetime.now(UTC) + timedelta(hours=1))
    transport = httpx.ASGITransport(app=app)

    async with httpx.AsyncClient(transport=transport, base_url="http://jobq.test") as anonymous:
        response = await anonymous.get("/healthz/backlog")

    assert response.status_code == 200  # and it needs no API key
    assert response.json()["status"] == "ok"
    assert response.json()["oldest_ready_age_seconds"] < 5


async def test_backlog_check_fails_when_the_oldest_ready_job_has_waited_too_long(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry, db: Database
) -> None:
    app = create_app(with_settings(settings, backlog_max_age_seconds=60), store, registry)
    await fill(store, 1)
    db.query("UPDATE jobs SET run_at = now() - interval '61 seconds'")

    async with client_for(app) as client:
        response = await client.get("/healthz/backlog")

    assert response.status_code == 503
    assert response.json()["status"] == "backlogged"
    assert response.json()["oldest_ready_age_seconds"] >= 61


async def test_backlog_check_ignores_jobs_that_are_running_or_not_yet_due(
    settings: Settings, store: PostgresJobStore, registry: HandlerRegistry, db: Database
) -> None:
    app = create_app(with_settings(settings, backlog_max_age_seconds=60), store, registry)
    await fill(store, 1)
    db.query("UPDATE jobs SET run_at = now() - interval '5 minutes'")
    await store.claim("worker-1", limit=1, lease_grace_seconds=30)  # old, but being worked on
    await fill(store, 1, run_at=datetime.now(UTC) + timedelta(hours=1))

    async with client_for(app) as client:
        response = await client.get("/healthz/backlog")

    assert response.status_code == 200
