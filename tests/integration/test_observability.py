"""Queue statistics, worker heartbeats, /metrics and the worker's liveness endpoint."""

from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from jobq.config import Settings
from jobq.domain.models import AttemptOutcome, DeadLetterReason, Job, NewJob, Percentiles
from jobq.domain.retry import RetryLater
from jobq.handlers.registry import HandlerRegistry
from jobq.store.postgres import PostgresJobStore
from jobq.worker.health import start_health_server
from jobq.worker.runner import Worker
from tests.conftest import Database
from tests.support import eventually, running

WINDOW = 300.0
TTL = 30.0


async def enqueue(store: PostgresJobStore, **fields: Any) -> Job:
    job, _ = await store.enqueue(NewJob(**{"type": "echo", **fields}))
    return job


async def claim_one(store: PostgresJobStore, worker: str = "worker-1", grace: float = 30) -> Job:
    [job] = await store.claim(worker, limit=1, lease_grace_seconds=grace)
    return job


async def run_to_success(store: PostgresJobStore, count: int) -> None:
    for _ in range(count):
        await enqueue(store)
        await store.complete(await claim_one(store), {"ok": True})


# -- statistics -----------------------------------------------------------------------


async def test_stats_of_an_idle_system(store: PostgresJobStore) -> None:
    stats = await store.stats(WINDOW, TTL)

    assert stats.window_seconds == WINDOW
    assert stats.depth.pending == 0
    assert (stats.workers, stats.worker_slots) == (0, 0)
    assert stats.worker_utilization == 0.0
    assert stats.attempts == dict.fromkeys(AttemptOutcome, 0)
    assert (stats.jobs_succeeded, stats.jobs_dead_lettered, stats.stale_settles) == (0, 0, 0)
    assert stats.dead_letter_ratio == 0.0
    assert stats.latency is stats.queue_wait is stats.run_time is None


async def test_latency_percentiles_are_computed_over_recent_jobs(
    store: PostgresJobStore, db: Database
) -> None:
    await run_to_success(store, 5)
    # Give the five jobs end-to-end latencies of 1..5 seconds, run times of 1..5 seconds
    # and queue waits of 2..10 seconds.
    db.query(
        """
        WITH numbered AS (SELECT id, row_number() OVER (ORDER BY created_at, id) AS n FROM jobs)
        UPDATE jobs j SET scheduled_for = j.finished_at - make_interval(secs => numbered.n)
        FROM numbered WHERE j.id = numbered.id
        """
    )
    db.query(
        """
        UPDATE job_attempts
        SET started_at = finished_at - make_interval(secs => id),
            eligible_at = finished_at - make_interval(secs => 3 * id)
        """
    )

    stats = await store.stats(WINDOW, TTL)

    assert stats.latency == Percentiles(p50=3.0, p95=pytest.approx(4.8))
    assert stats.run_time == Percentiles(p50=3.0, p95=pytest.approx(4.8))
    assert stats.queue_wait == Percentiles(p50=6.0, p95=pytest.approx(9.6))


async def test_activity_older_than_the_window_is_left_out(
    store: PostgresJobStore, db: Database
) -> None:
    await run_to_success(store, 2)
    await enqueue(store)
    await store.dead_letter(
        await claim_one(store), "boom", DeadLetterReason.RETRIES_EXHAUSTED, AttemptOutcome.FAILED
    )
    db.query("UPDATE jobs SET finished_at = now() - interval '1 hour'")
    db.query("UPDATE job_attempts SET finished_at = now() - interval '1 hour'")
    db.query("UPDATE dead_letters SET dead_lettered_at = now() - interval '1 hour'")
    await run_to_success(store, 1)

    stats = await store.stats(WINDOW, TTL)

    assert stats.jobs_succeeded == 1
    assert stats.jobs_dead_lettered == 0
    assert stats.attempts[AttemptOutcome.SUCCEEDED] == 1
    assert stats.attempts[AttemptOutcome.FAILED] == 0
    # The dead-letter store itself is not windowed: the job is still in it.
    assert stats.depth.dead_lettered == 1


async def test_attempts_are_counted_by_outcome_and_dead_letters_as_a_ratio(
    store: PostgresJobStore,
) -> None:
    await run_to_success(store, 3)
    await enqueue(store)
    await store.retry(await claim_one(store), "slow", 0, AttemptOutcome.TIMED_OUT)
    await store.dead_letter(
        await claim_one(store), "boom", DeadLetterReason.RETRIES_EXHAUSTED, AttemptOutcome.FAILED
    )

    stats = await store.stats(WINDOW, TTL)

    assert stats.attempts == {
        AttemptOutcome.SUCCEEDED: 3,
        AttemptOutcome.FAILED: 1,
        AttemptOutcome.TIMED_OUT: 1,
        AttemptOutcome.INTERRUPTED: 0,
        AttemptOutcome.LEASE_EXPIRED: 0,
    }
    assert stats.jobs_succeeded == 3
    assert stats.jobs_dead_lettered == 1
    assert stats.dead_letter_ratio == 0.25


async def test_a_detected_duplicate_execution_is_counted(
    store: PostgresJobStore, db: Database
) -> None:
    await enqueue(store)
    zombie = await claim_one(store, worker="zombie", grace=0)
    db.query("UPDATE jobs SET lease_expires_at = now() - interval '1 second'")
    await store.reap_expired(lambda job: RetryLater(delay_seconds=0))
    await store.complete(await claim_one(store, worker="healthy"), {"from": "healthy"})

    assert await store.complete(zombie, {"from": "zombie"}) is False

    stats = await store.stats(WINDOW, TTL)
    assert stats.stale_settles == 1
    assert stats.attempts[AttemptOutcome.LEASE_EXPIRED] == 1


# -- worker heartbeats ----------------------------------------------------------------


async def test_utilization_is_running_jobs_over_the_slots_of_live_workers(
    store: PostgresJobStore,
) -> None:
    await store.heartbeat("worker-a", concurrency=4, in_flight=1)
    await store.heartbeat("worker-b", concurrency=4, in_flight=1)
    for _ in range(2):
        await enqueue(store)
        await claim_one(store)

    stats = await store.stats(WINDOW, TTL)

    assert (stats.workers, stats.worker_slots) == (2, 8)
    assert stats.worker_utilization == 0.25


async def test_a_worker_that_stopped_sending_heartbeats_no_longer_counts(
    store: PostgresJobStore, db: Database
) -> None:
    await store.heartbeat("alive", concurrency=4, in_flight=0)
    await store.heartbeat("crashed", concurrency=4, in_flight=0)
    db.query(
        "UPDATE workers SET last_heartbeat_at = now() - interval '31 seconds' "
        "WHERE worker_id = 'crashed'"
    )

    stats = await store.stats(WINDOW, TTL)

    assert (stats.workers, stats.worker_slots) == (1, 4)


async def test_a_repeated_heartbeat_updates_the_same_row(
    store: PostgresJobStore, db: Database
) -> None:
    await store.heartbeat("worker-a", concurrency=4, in_flight=0)
    await store.heartbeat("worker-a", concurrency=4, in_flight=3)

    assert db.query("SELECT worker_id, concurrency, in_flight FROM workers") == [
        {"worker_id": "worker-a", "concurrency": 4, "in_flight": 3}
    ]


async def test_rows_of_long_dead_workers_are_swept_by_the_next_heartbeat(
    store: PostgresJobStore, db: Database
) -> None:
    await store.heartbeat("long-gone", concurrency=4, in_flight=0)
    db.query("UPDATE workers SET last_heartbeat_at = now() - interval '11 minutes'")

    await store.heartbeat("alive", concurrency=4, in_flight=0)

    assert db.query("SELECT worker_id FROM workers") == [{"worker_id": "alive"}]


async def test_a_running_worker_registers_itself_and_deregisters_on_shutdown(
    database_url: str, store: PostgresJobStore, registry: HandlerRegistry, db: Database
) -> None:
    settings = Settings(
        database_url=database_url, worker_concurrency=7, worker_heartbeat_interval_seconds=0.02
    )
    worker = Worker(store, registry, settings)

    async with running(worker):
        await eventually(lambda: bool(db.query("SELECT 1 FROM workers")))
        registered = db.query("SELECT worker_id, concurrency FROM workers")

    assert registered == [{"worker_id": worker.worker_id, "concurrency": 7}]
    assert db.query("SELECT 1 FROM workers") == []


# -- endpoints ------------------------------------------------------------------------


async def test_metrics_endpoint_serves_prometheus_text(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    await store.heartbeat("worker-a", concurrency=4, in_flight=0)
    await run_to_success(store, 1)
    await enqueue(store)
    await enqueue(store)
    await claim_one(store)

    response = await client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain; version=0.0.4")
    lines = response.text.splitlines()
    assert 'jobq_queue_jobs{state="ready"} 1' in lines
    assert 'jobq_queue_jobs{state="running"} 1' in lines
    assert "jobq_worker_utilization 0.25" in lines
    assert "jobq_jobs_succeeded 1" in lines
    assert "jobq_dead_letter_ratio 0" in lines
    assert any(line.startswith('jobq_job_latency_seconds{quantile="0.95"} 0.') for line in lines)


async def test_stats_endpoint_serves_the_same_numbers_as_json(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    await store.heartbeat("worker-a", concurrency=4, in_flight=0)
    await run_to_success(store, 1)
    await enqueue(store)
    await claim_one(store)

    response = await client.get("/v1/queue/stats")

    assert response.status_code == 200
    body = response.json()
    assert body["window_seconds"] == 300
    assert body["depth"]["running"] == 1
    assert body["workers"] == {"count": 1, "slots": 4, "utilization": 0.25}
    assert body["attempts"]["succeeded"] == 1
    assert body["jobs_succeeded"] == 1
    assert body["dead_letter_ratio"] == 0
    assert set(body["latency_seconds"]) == {"p50", "p95"}
    assert set(body["queue_wait_seconds"]) == {"p50", "p95"}
    assert set(body["run_seconds"]) == {"p50", "p95"}


async def test_stats_endpoint_reports_null_percentiles_when_nothing_finished(
    client: httpx.AsyncClient,
) -> None:
    body = (await client.get("/v1/queue/stats")).json()

    assert body["latency_seconds"] is None
    assert body["queue_wait_seconds"] is None
    assert body["run_seconds"] is None


@pytest.mark.parametrize("path", ["/metrics", "/v1/queue/stats"])
async def test_metrics_require_the_api_key(app: FastAPI, path: str) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://jobq.test") as anonymous:
        response = await anonymous.get(path)

    assert response.status_code == 401


# -- worker liveness ------------------------------------------------------------------


async def test_the_worker_liveness_endpoint_answers_while_the_event_loop_runs() -> None:
    server = await start_health_server(port=0, host="127.0.0.1")
    port = server.sockets[0].getsockname()[1]
    try:
        async with httpx.AsyncClient() as http:
            responses = [await http.get(f"http://127.0.0.1:{port}/healthz") for _ in range(3)]
    finally:
        server.close()
        await server.wait_closed()

    assert [response.status_code for response in responses] == [200, 200, 200]
    assert responses[0].text == "ok\n"
