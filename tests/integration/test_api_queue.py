"""Queue depth, drain, pause and resume, and the dead-letter endpoints."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

from jobq.domain.models import AttemptOutcome, DeadLetterReason, Job, JobStatus, NewJob
from jobq.store.postgres import PostgresJobStore
from tests.conftest import Database

GRACE = 30.0


async def enqueue(store: PostgresJobStore, **fields: Any) -> Job:
    job, _ = await store.enqueue(NewJob(**{"type": "echo", **fields}))
    return job


async def claim_one(store: PostgresJobStore) -> Job:
    [job] = await store.claim("worker-1", limit=1, lease_grace_seconds=GRACE)
    return job


async def dead_letter_one(store: PostgresJobStore, error: str = "boom") -> Job:
    job = await claim_one(store)
    await store.dead_letter(job, error, DeadLetterReason.RETRIES_EXHAUSTED, AttemptOutcome.FAILED)
    return job


async def status_of(store: PostgresJobStore, job: Job) -> JobStatus:
    found = await store.get(job.id)
    assert found is not None
    return found.status


# -- depth ----------------------------------------------------------------------------


async def test_depth_of_an_empty_queue(client: httpx.AsyncClient) -> None:
    response = await client.get("/v1/queue/depth")

    assert response.status_code == 200
    assert response.json() == {
        "ready": 0,
        "scheduled": 0,
        "running": 0,
        "pending": 0,
        "dead_lettered": 0,
        "oldest_ready_age_seconds": 0.0,
        "paused": False,
    }


async def test_depth_counts_jobs_by_where_they_are(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    # One dead-lettered, one succeeded, one running, one waiting for a retry,
    # one delayed and two ready.
    for _ in range(4):
        await enqueue(store)
    await dead_letter_one(store)
    await store.complete(await claim_one(store), {"ok": True})
    await store.retry(await claim_one(store), "boom", 3600, AttemptOutcome.FAILED)
    await claim_one(store)
    await enqueue(store, run_at=datetime.now(UTC) + timedelta(hours=1))
    await enqueue(store)
    await enqueue(store)

    depth = (await client.get("/v1/queue/depth")).json()

    assert depth["ready"] == 2
    assert depth["scheduled"] == 2
    assert depth["pending"] == 4
    assert depth["running"] == 1
    assert depth["dead_lettered"] == 1


async def test_depth_reports_how_long_the_oldest_ready_job_has_waited(
    client: httpx.AsyncClient, store: PostgresJobStore, db: Database
) -> None:
    await enqueue(store)
    await enqueue(store)
    db.query(
        "UPDATE jobs SET run_at = now() - interval '90 seconds' "
        "WHERE id = (SELECT id FROM jobs LIMIT 1)"
    )

    depth = (await client.get("/v1/queue/depth")).json()

    assert 90 <= depth["oldest_ready_age_seconds"] < 120


async def test_a_requeued_dead_letter_no_longer_counts_as_dead_lettered(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    await enqueue(store)
    job = await dead_letter_one(store)
    await store.requeue_dead_letter(job.id)

    depth = (await client.get("/v1/queue/depth")).json()

    assert depth["dead_lettered"] == 0
    assert depth["ready"] == 1


# -- pause and resume -----------------------------------------------------------------


async def test_a_paused_queue_accepts_jobs_but_hands_none_out(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    paused = await client.post("/v1/queue/pause")
    submitted = await client.post("/v1/jobs", json={"type": "echo"})

    assert paused.status_code == 200
    assert paused.json() == {"paused": True}
    assert submitted.status_code == 202
    assert await store.claim("worker-1", limit=10, lease_grace_seconds=GRACE) == []
    depth = (await client.get("/v1/queue/depth")).json()
    assert depth["paused"] is True
    assert depth["ready"] == 1


async def test_resume_lets_workers_claim_again(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    job = await enqueue(store)
    await client.post("/v1/queue/pause")

    resumed = await client.post("/v1/queue/resume")

    assert resumed.json() == {"paused": False}
    claimed = await store.claim("worker-1", limit=10, lease_grace_seconds=GRACE)
    assert [c.id for c in claimed] == [job.id]
    assert (await client.get("/v1/queue/depth")).json()["paused"] is False


async def test_a_job_already_running_finishes_while_the_queue_is_paused(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    await enqueue(store)
    running = await claim_one(store)

    await client.post("/v1/queue/pause")

    assert await store.complete(running, {"ok": True}) is True
    assert await status_of(store, running) is JobStatus.SUCCEEDED


async def test_pause_and_resume_are_safe_to_repeat(client: httpx.AsyncClient) -> None:
    assert (await client.post("/v1/queue/pause")).json() == {"paused": True}
    assert (await client.post("/v1/queue/pause")).json() == {"paused": True}
    assert (await client.post("/v1/queue/resume")).json() == {"paused": False}
    assert (await client.post("/v1/queue/resume")).json() == {"paused": False}


# -- drain ----------------------------------------------------------------------------


async def test_drain_cancels_everything_that_has_not_started(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    for _ in range(3):
        await enqueue(store)
    succeeded = await claim_one(store)
    await store.complete(succeeded, None)
    retrying = await claim_one(store)
    await store.retry(retrying, "boom", 3600, AttemptOutcome.FAILED)
    running = await claim_one(store)
    queued = await enqueue(store)
    delayed = await enqueue(store, run_at=datetime.now(UTC) + timedelta(hours=1))

    response = await client.post("/v1/queue/drain")

    assert response.status_code == 200
    assert response.json() == {"cancelled": 3}
    for job in (retrying, queued, delayed):
        assert await status_of(store, job) is JobStatus.CANCELLED
    # Work that has started or finished is not touched.
    assert await status_of(store, running) is JobStatus.RUNNING
    assert await status_of(store, succeeded) is JobStatus.SUCCEEDED
    assert await store.complete(running, {"ok": True}) is True
    depth = (await client.get("/v1/queue/depth")).json()
    assert depth["pending"] == 0


async def test_drain_can_be_limited_to_one_job_type(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    echo = await enqueue(store, type="echo")
    sleep = await enqueue(store, type="sleep")

    response = await client.post("/v1/queue/drain", params={"type": "sleep"})

    assert response.json() == {"cancelled": 1}
    assert await status_of(store, sleep) is JobStatus.CANCELLED
    assert await status_of(store, echo) is JobStatus.QUEUED


async def test_drain_of_an_empty_queue_cancels_nothing(client: httpx.AsyncClient) -> None:
    response = await client.post("/v1/queue/drain")

    assert response.json() == {"cancelled": 0}


async def test_drain_works_through_a_queue_deeper_than_one_batch(
    store: PostgresJobStore, db: Database
) -> None:
    for _ in range(7):
        await enqueue(store)

    cancelled = await store.drain(batch_size=3)

    assert cancelled == 7
    assert db.query("SELECT status, count(*) AS n FROM jobs GROUP BY status") == [
        {"status": "cancelled", "n": 7}
    ]


# -- dead letters ---------------------------------------------------------------------


async def test_dead_letters_are_listed_newest_first_with_their_job(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    await enqueue(store, payload={"n": 1})
    await enqueue(store, payload={"n": 2})
    first = await dead_letter_one(store, error="first failure")
    second = await dead_letter_one(store, error="second failure")

    response = await client.get("/v1/dead-letters")

    assert response.status_code == 200
    body = response.json()
    assert body["next_before"] is None
    assert [item["job"]["id"] for item in body["items"]] == [str(second.id), str(first.id)]
    newest = body["items"][0]
    assert newest["reason"] == "retries_exhausted"
    assert newest["error"] == "second failure"
    assert newest["attempts"] == 1
    assert newest["job"]["status"] == "dead_lettered"
    assert newest["job"]["payload"] == {"n": 2}


async def test_dead_letters_can_be_paged(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    for _ in range(5):
        await enqueue(store)
    dead = [await dead_letter_one(store) for _ in range(5)]
    newest_first = [str(job.id) for job in reversed(dead)]

    seen: list[str] = []
    before: int | None = None
    pages = 0
    while True:
        params: dict[str, int] = {"limit": 2} if before is None else {"limit": 2, "before": before}
        page = (await client.get("/v1/dead-letters", params=params)).json()
        seen += [item["job"]["id"] for item in page["items"]]
        pages += 1
        before = page["next_before"]
        if before is None:
            break

    assert seen == newest_first
    assert pages == 3


@pytest.mark.parametrize("params", [{"limit": 0}, {"limit": 201}, {"before": 0}])
async def test_dead_letter_listing_validates_its_paging(
    client: httpx.AsyncClient, params: dict[str, int]
) -> None:
    response = await client.get("/v1/dead-letters", params=params)

    assert response.status_code == 422


async def test_requeue_gives_a_dead_lettered_job_a_fresh_start(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    await enqueue(store)
    dead = await dead_letter_one(store)

    response = await client.post(f"/v1/dead-letters/{dead.id}/requeue")

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "queued"
    assert body["attempt"] == 0
    assert body["finished_at"] is None
    assert body["last_error"] == "boom"  # kept as a record of why it was dead-lettered
    assert (await client.get("/v1/dead-letters")).json()["items"] == []
    again = await claim_one(store)
    assert again.id == dead.id
    assert again.attempt == 1


async def test_requeue_twice_is_a_conflict(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    await enqueue(store)
    dead = await dead_letter_one(store)

    first = await client.post(f"/v1/dead-letters/{dead.id}/requeue")
    second = await client.post(f"/v1/dead-letters/{dead.id}/requeue")

    assert first.status_code == 200
    assert second.status_code == 409
    assert "queued" in second.json()["detail"]


async def test_requeue_a_job_that_is_not_dead_lettered_is_a_conflict(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    job = await enqueue(store)

    response = await client.post(f"/v1/dead-letters/{job.id}/requeue")

    assert response.status_code == 409
    assert await status_of(store, job) is JobStatus.QUEUED


async def test_requeue_an_unknown_job_is_not_found(client: httpx.AsyncClient) -> None:
    response = await client.post(f"/v1/dead-letters/{uuid4()}/requeue")

    assert response.status_code == 404


# -- authentication -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/v1/queue/depth"),
        ("POST", "/v1/queue/drain"),
        ("POST", "/v1/queue/pause"),
        ("POST", "/v1/queue/resume"),
        ("GET", "/v1/dead-letters"),
        ("POST", f"/v1/dead-letters/{uuid4()}/requeue"),
    ],
)
async def test_operator_endpoints_require_the_api_key(
    app: FastAPI, store: PostgresJobStore, method: str, path: str
) -> None:
    job = await enqueue(store)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://jobq.test") as anonymous:
        response = await anonymous.request(method, path)

    assert response.status_code == 401
    # Nothing was drained or paused.
    assert [c.id for c in await store.claim("w", 10, GRACE)] == [job.id]
