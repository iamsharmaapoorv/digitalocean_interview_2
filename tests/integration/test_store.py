"""State transitions of the Postgres store, exercised against a real database."""

import asyncio
import random
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from jobq.domain.models import (
    AttemptOutcome,
    DeadLetterReason,
    Job,
    JobStatus,
    NewJob,
    RetryPolicy,
)
from jobq.domain.retry import FailureDecision, decide_after_failure
from jobq.store.postgres import PostgresJobStore, ReapResult
from tests.conftest import Database

FAST_RETRY = RetryPolicy(
    max_retries=2, backoff_base_seconds=0.01, backoff_cap_seconds=0.05, jitter=False
)
GRACE = 30.0


def new_job(**overrides: object) -> NewJob:
    fields: dict[str, object] = {"type": "echo", "retry": FAST_RETRY, **overrides}
    return NewJob(**fields)  # type: ignore[arg-type]


def decide(job: Job) -> FailureDecision:
    return decide_after_failure(job.attempt, job.retry, random.Random(0))


async def claim_one(store: PostgresJobStore, worker: str = "w1", grace: float = GRACE) -> Job:
    claimed = await store.claim(worker, 1, grace)
    assert len(claimed) == 1
    return claimed[0]


async def reload(store: PostgresJobStore, job: Job) -> Job:
    found = await store.get(job.id)
    assert found is not None
    return found


# -- submission ---------------------------------------------------------------------


async def test_enqueued_job_is_durable_and_queued(store: PostgresJobStore) -> None:
    job, created = await store.enqueue(new_job(payload={"n": 1}, priority=7))

    assert created is True
    stored = await reload(store, job)
    assert stored.status is JobStatus.QUEUED
    assert stored.payload == {"n": 1}
    assert stored.priority == 7
    assert stored.attempt == 0
    assert stored.retry == FAST_RETRY
    assert stored.run_at == stored.scheduled_for


async def test_unknown_job_id_returns_nothing(store: PostgresJobStore) -> None:
    assert await store.get(uuid4()) is None


async def test_same_idempotency_key_returns_the_original_job(
    store: PostgresJobStore, db: Database
) -> None:
    first, created_first = await store.enqueue(new_job(idempotency_key="order-42"))
    second, created_second = await store.enqueue(
        new_job(idempotency_key="order-42", payload={"different": True})
    )

    assert (created_first, created_second) == (True, False)
    assert second.id == first.id
    assert second.payload == {}
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 1}]


async def test_concurrent_submits_with_one_key_create_one_job(
    store: PostgresJobStore, db: Database
) -> None:
    results = await asyncio.gather(
        *(store.enqueue(new_job(idempotency_key="same")) for _ in range(20))
    )

    assert sum(created for _, created in results) == 1
    assert len({job.id for job, _ in results}) == 1
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 1}]


# -- claiming -----------------------------------------------------------------------


async def test_claim_marks_the_job_running_under_a_lease(
    store: PostgresJobStore, db: Database
) -> None:
    await store.enqueue(new_job(timeout_seconds=10))

    job = await claim_one(store, worker="w1", grace=5)

    assert job.status is JobStatus.RUNNING
    assert job.attempt == 1
    assert job.locked_by == "w1"
    assert job.lease_expires_at is not None
    lease_seconds = (job.lease_expires_at - job.updated_at).total_seconds()
    assert lease_seconds == 15  # timeout plus grace
    attempts = db.query("SELECT attempt, worker_id, outcome FROM job_attempts")
    assert attempts == [{"attempt": 1, "worker_id": "w1", "outcome": None}]


async def test_claim_on_an_empty_queue_returns_nothing(store: PostgresJobStore) -> None:
    assert await store.claim("w1", 10, GRACE) == []


async def test_higher_priority_is_claimed_first_then_oldest_first(
    store: PostgresJobStore,
) -> None:
    low_old, _ = await store.enqueue(new_job(priority=1))
    high_old, _ = await store.enqueue(new_job(priority=9))
    high_new, _ = await store.enqueue(new_job(priority=9))
    low_new, _ = await store.enqueue(new_job(priority=1))

    claimed = await store.claim("w1", 10, GRACE)

    assert [job.id for job in claimed] == [high_old.id, high_new.id, low_old.id, low_new.id]


async def test_claim_never_takes_more_than_the_limit(store: PostgresJobStore) -> None:
    for _ in range(5):
        await store.enqueue(new_job())

    assert len(await store.claim("w1", 3, GRACE)) == 3
    assert len(await store.claim("w1", 3, GRACE)) == 2


async def test_a_job_scheduled_for_later_is_not_claimed_early(store: PostgresJobStore) -> None:
    later = datetime.now(UTC) + timedelta(seconds=0.3)
    job, _ = await store.enqueue(new_job(run_at=later))

    assert await store.claim("w1", 10, GRACE) == []

    await asyncio.sleep(0.4)
    claimed = await store.claim("w1", 10, GRACE)
    assert [c.id for c in claimed] == [job.id]


async def test_concurrent_workers_never_claim_the_same_job(store: PostgresJobStore) -> None:
    for _ in range(60):
        await store.enqueue(new_job())

    batches = await asyncio.gather(*(store.claim(f"w{n}", 10, GRACE) for n in range(10)))

    claimed_ids = [job.id for batch in batches for job in batch]
    assert len(claimed_ids) == 60
    assert len(set(claimed_ids)) == 60


# -- settling -----------------------------------------------------------------------


async def test_complete_stores_the_result_and_releases_the_lease(
    store: PostgresJobStore, db: Database
) -> None:
    await store.enqueue(new_job())
    job = await claim_one(store)

    assert await store.complete(job, {"answer": 42}) is True

    done = await reload(store, job)
    assert done.status is JobStatus.SUCCEEDED
    assert done.result == {"answer": 42}
    assert done.locked_by is None and done.lease_expires_at is None
    assert done.finished_at is not None
    attempts = db.query("SELECT outcome, finished_at IS NOT NULL AS closed FROM job_attempts")
    assert attempts == [{"outcome": "succeeded", "closed": True}]


async def test_retry_keeps_the_error_and_delays_the_next_attempt(store: PostgresJobStore) -> None:
    await store.enqueue(new_job())
    job = await claim_one(store)

    assert await store.retry(job, "boom", 0.3, AttemptOutcome.FAILED) is True

    failed = await reload(store, job)
    assert failed.status is JobStatus.FAILED
    assert failed.last_error == "boom"
    assert failed.locked_by is None
    assert await store.claim("w1", 1, GRACE) == []  # still backing off

    await asyncio.sleep(0.4)
    second = await claim_one(store)
    assert second.id == job.id
    assert second.attempt == 2


async def test_dead_letter_moves_the_job_to_the_dead_letter_store(
    store: PostgresJobStore, db: Database
) -> None:
    await store.enqueue(new_job())
    job = await claim_one(store)

    settled = await store.dead_letter(
        job, "gave up", DeadLetterReason.RETRIES_EXHAUSTED, AttemptOutcome.FAILED
    )

    assert settled is True
    dead = await reload(store, job)
    assert dead.status is JobStatus.DEAD_LETTERED
    assert dead.last_error == "gave up"
    assert dead.finished_at is not None
    letters = db.query("SELECT job_id, reason, error, attempts, requeued_at FROM dead_letters")
    assert letters == [
        {
            "job_id": job.id,
            "reason": "retries_exhausted",
            "error": "gave up",
            "attempts": 1,
            "requeued_at": None,
        }
    ]
    assert await store.claim("w1", 1, GRACE) == []


# -- recovery from lost workers -----------------------------------------------------


async def test_expired_lease_is_retried_by_the_reaper(
    store: PostgresJobStore, db: Database
) -> None:
    await store.enqueue(new_job(timeout_seconds=0.05))
    abandoned = await claim_one(store, worker="crashed", grace=0)
    await asyncio.sleep(0.1)

    assert await store.reap_expired(decide) == ReapResult(retried=1)

    recovered = await reload(store, abandoned)
    assert recovered.status is JobStatus.FAILED
    assert recovered.last_error is not None and "lease expired" in recovered.last_error
    assert db.query("SELECT outcome FROM job_attempts") == [{"outcome": "lease_expired"}]

    await asyncio.sleep(0.05)
    again = await claim_one(store, worker="healthy")
    assert again.id == abandoned.id
    assert again.attempt == 2


async def test_reaper_leaves_live_leases_alone(store: PostgresJobStore) -> None:
    await store.enqueue(new_job(timeout_seconds=30))
    job = await claim_one(store)

    assert await store.reap_expired(decide) == ReapResult()
    assert (await reload(store, job)).status is JobStatus.RUNNING


async def test_expired_lease_on_the_last_attempt_is_dead_lettered(
    store: PostgresJobStore, db: Database
) -> None:
    no_retries = RetryPolicy(max_retries=0)
    await store.enqueue(new_job(timeout_seconds=0.05, retry=no_retries))
    abandoned = await claim_one(store, worker="crashed", grace=0)
    await asyncio.sleep(0.1)

    assert await store.reap_expired(decide) == ReapResult(dead_lettered=1)

    assert (await reload(store, abandoned)).status is JobStatus.DEAD_LETTERED
    assert db.query("SELECT reason FROM dead_letters") == [{"reason": "retries_exhausted"}]


async def test_result_from_a_worker_that_lost_its_lease_is_rejected(
    store: PostgresJobStore, db: Database
) -> None:
    await store.enqueue(new_job(timeout_seconds=0.05))
    stale = await claim_one(store, worker="slow", grace=0)
    await asyncio.sleep(0.1)
    await store.reap_expired(decide)
    await asyncio.sleep(0.05)
    current = await claim_one(store, worker="fast")

    # The slow worker finally finishes, after the job was handed to someone else.
    assert await store.complete(stale, {"from": "slow"}) is False
    assert await store.retry(stale, "late failure", 0, AttemptOutcome.FAILED) is False

    untouched = await reload(store, current)
    assert untouched.status is JobStatus.RUNNING
    assert untouched.locked_by == "fast"

    assert await store.complete(current, {"from": "fast"}) is True
    assert (await reload(store, current)).result == {"from": "fast"}
    attempts = db.query(
        "SELECT attempt, worker_id, outcome, stale_settle FROM job_attempts ORDER BY attempt"
    )
    assert attempts == [
        {"attempt": 1, "worker_id": "slow", "outcome": "lease_expired", "stale_settle": True},
        {"attempt": 2, "worker_id": "fast", "outcome": "succeeded", "stale_settle": False},
    ]


async def test_a_job_cannot_be_settled_twice(store: PostgresJobStore) -> None:
    await store.enqueue(new_job())
    job = await claim_one(store)

    assert await store.complete(job, "first") is True
    assert await store.complete(job, "second") is False
    assert (await reload(store, job)).result == "first"


# -- operator actions ---------------------------------------------------------------


async def test_cancel_stops_a_queued_job_from_ever_running(store: PostgresJobStore) -> None:
    job, _ = await store.enqueue(new_job())

    cancelled = await store.cancel(job.id)

    assert cancelled is not None
    assert cancelled.status is JobStatus.CANCELLED
    assert cancelled.finished_at is not None
    assert await store.claim("w1", 10, GRACE) == []


async def test_cancel_stops_a_job_that_is_waiting_for_a_retry(store: PostgresJobStore) -> None:
    await store.enqueue(new_job())
    job = await claim_one(store)
    await store.retry(job, "boom", 60, AttemptOutcome.FAILED)

    cancelled = await store.cancel(job.id)

    assert cancelled is not None and cancelled.status is JobStatus.CANCELLED


async def test_cancel_refuses_running_and_finished_jobs(store: PostgresJobStore) -> None:
    await store.enqueue(new_job())
    running = await claim_one(store)

    assert await store.cancel(running.id) is None
    assert (await reload(store, running)).status is JobStatus.RUNNING

    await store.complete(running, None)
    assert await store.cancel(running.id) is None
    assert (await reload(store, running)).status is JobStatus.SUCCEEDED


async def test_requeued_dead_letter_gets_a_fresh_set_of_attempts(
    store: PostgresJobStore, db: Database
) -> None:
    await store.enqueue(new_job())
    job = await claim_one(store)
    await store.dead_letter(job, "bad", DeadLetterReason.PERMANENT_ERROR, AttemptOutcome.FAILED)

    requeued = await store.requeue_dead_letter(job.id)

    assert requeued is not None
    assert requeued.status is JobStatus.QUEUED
    assert requeued.attempt == 0
    assert requeued.finished_at is None
    assert requeued.last_error == "bad"  # kept, so the history is not lost
    assert db.query("SELECT requeued_at IS NOT NULL AS requeued FROM dead_letters") == [
        {"requeued": True}
    ]
    assert (await claim_one(store)).attempt == 1


async def test_only_dead_lettered_jobs_can_be_requeued(store: PostgresJobStore) -> None:
    job, _ = await store.enqueue(new_job())

    assert await store.requeue_dead_letter(job.id) is None
    assert await store.requeue_dead_letter(uuid4()) is None
    assert (await reload(store, job)).status is JobStatus.QUEUED
