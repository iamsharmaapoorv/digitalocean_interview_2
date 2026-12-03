"""The worker running real jobs against a real Postgres, including the ways it can fail."""

import asyncio
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import psycopg
import pytest

from jobq.config import Settings
from jobq.domain.models import Job, JobStatus, NewJob, RetryPolicy
from jobq.handlers.registry import HandlerRegistry, JobContext
from jobq.store.postgres import PostgresJobStore
from jobq.worker import runner
from jobq.worker.runner import Worker
from tests.conftest import Database

FAST_RETRY = RetryPolicy(
    max_retries=2, backoff_base_seconds=0.01, backoff_cap_seconds=0.05, jitter=False
)

MakeWorker = Callable[..., Worker]


@pytest.fixture
def make_worker(
    database_url: str, store: PostgresJobStore, registry: HandlerRegistry
) -> MakeWorker:
    """Builds workers that poll and reap quickly, so tests do not wait around."""

    def make(queue: Any = store, **overrides: Any) -> Worker:
        tuning: dict[str, Any] = {
            "worker_concurrency": 4,
            "worker_poll_interval_seconds": 0.02,
            "worker_reap_interval_seconds": 0.05,
            "worker_lease_grace_seconds": 5.0,
            "worker_shutdown_grace_seconds": 5.0,
            **overrides,
        }
        return Worker(queue, registry, Settings(database_url=database_url, **tuning))

    return make


@asynccontextmanager
async def running(*workers: Worker) -> AsyncIterator[None]:
    tasks = [asyncio.create_task(worker.run()) for worker in workers]
    try:
        yield
    finally:
        for worker in workers:
            worker.stop()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=10)


async def eventually(condition: Callable[[], Awaitable[bool] | bool]) -> None:
    async with asyncio.timeout(5):
        while True:
            outcome = condition()
            if isinstance(outcome, Awaitable):
                outcome = await outcome
            if outcome:
                return
            await asyncio.sleep(0.01)


async def wait_for_status(store: PostgresJobStore, job_id: UUID, status: JobStatus) -> Job:
    latest: list[Job] = []

    async def reached() -> bool:
        job = await store.get(job_id)
        assert job is not None
        latest[:] = [job]
        return job.status is status

    try:
        await eventually(reached)
    except TimeoutError:
        pytest.fail(f"job never became {status.value}; last seen: {latest}")
    return latest[0]


async def enqueue(store: PostgresJobStore, job_type: str = "echo", **overrides: Any) -> Job:
    fields: dict[str, Any] = {"type": job_type, "payload": {}, "retry": FAST_RETRY, **overrides}
    job, _ = await store.enqueue(NewJob(**fields))
    return job


def attempts(db: Database, job: Job) -> list[str]:
    rows = db.query("SELECT outcome FROM job_attempts WHERE job_id = %s ORDER BY attempt", job.id)
    return [row["outcome"] for row in rows]


# -- sunny day ------------------------------------------------------------------------


async def test_a_job_runs_and_its_result_is_stored(
    store: PostgresJobStore, db: Database, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "echo", payload={"hello": "world"})

    async with running(make_worker()):
        done = await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    assert done.result == {"hello": "world"}
    assert done.attempt == 1
    assert done.locked_by is None
    assert attempts(db, job) == ["succeeded"]


async def test_the_handler_receives_the_job_id_attempt_and_payload(
    store: PostgresJobStore, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    seen: list[JobContext] = []

    @registry.register("inspect")
    async def inspect(ctx: JobContext) -> Any:
        seen.append(ctx)

    job = await enqueue(store, "inspect", payload={"n": 1})

    async with running(make_worker()):
        done = await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    assert seen == [JobContext(job_id=job.id, attempt=1, payload={"n": 1})]
    assert done.result is None


async def test_jobs_run_in_priority_order(
    store: PostgresJobStore, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    order: list[str] = []

    @registry.register("record")
    async def record(ctx: JobContext) -> Any:
        order.append(ctx.payload["name"])

    await enqueue(store, "record", payload={"name": "low"}, priority=1)
    await enqueue(store, "record", payload={"name": "high"}, priority=9)
    last = await enqueue(store, "record", payload={"name": "middle"}, priority=5)
    await enqueue(store, "record", payload={"name": "high-2"}, priority=9)

    async with running(make_worker(worker_concurrency=1)):
        await eventually(lambda: len(order) == 4)

    assert order == ["high", "high-2", "middle", "low"]
    assert last.priority == 5


async def test_a_worker_never_runs_more_jobs_at_once_than_its_concurrency(
    store: PostgresJobStore, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    running_now = 0
    peak = 0

    @registry.register("busy")
    async def busy(ctx: JobContext) -> Any:
        nonlocal running_now, peak
        running_now += 1
        peak = max(peak, running_now)
        await asyncio.sleep(0.03)
        running_now -= 1

    jobs = [await enqueue(store, "busy") for _ in range(12)]

    async with running(make_worker(worker_concurrency=3)):
        for job in jobs:
            await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    assert peak == 3


async def test_two_workers_share_the_queue_and_run_every_job_exactly_once(
    store: PostgresJobStore, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    runs: Counter[UUID] = Counter()

    @registry.register("count")
    async def count(ctx: JobContext) -> Any:
        runs[ctx.job_id] += 1
        await asyncio.sleep(0.005)

    jobs = [await enqueue(store, "count") for _ in range(60)]
    first, second = make_worker(), make_worker()

    async with running(first, second):
        for job in jobs:
            await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    assert runs == Counter({job.id: 1 for job in jobs})
    assert first.worker_id != second.worker_id


async def test_a_paused_queue_holds_jobs_until_it_is_resumed(
    store: PostgresJobStore, make_worker: MakeWorker
) -> None:
    await store.set_paused(True)
    job = await enqueue(store, "echo")

    async with running(make_worker()):
        await asyncio.sleep(0.2)  # many poll intervals
        held = await store.get(job.id)
        assert held is not None
        assert held.status is JobStatus.QUEUED

        await store.set_paused(False)
        await wait_for_status(store, job.id, JobStatus.SUCCEEDED)


# -- rainy day: failures, retries, timeouts, dead letters -----------------------------


async def test_a_failing_job_is_retried_until_it_succeeds(
    store: PostgresJobStore, db: Database, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "flaky", payload={"fail_times": 2})

    async with running(make_worker()):
        done = await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    assert done.attempt == 3
    assert done.result == {"succeeded_on_attempt": 3}
    assert attempts(db, job) == ["failed", "failed", "succeeded"]


async def test_each_retry_waits_longer_than_the_one_before(
    store: PostgresJobStore, db: Database, make_worker: MakeWorker
) -> None:
    backoff = RetryPolicy(
        max_retries=2, backoff_base_seconds=0.1, backoff_cap_seconds=10, jitter=False
    )
    job = await enqueue(store, "flaky", payload={"fail_times": 2}, retry=backoff)

    async with running(make_worker()):
        await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    rows = db.query(
        """
        SELECT extract(epoch FROM started_at - lag(finished_at) OVER (ORDER BY attempt)) AS waited
        FROM job_attempts WHERE job_id = %s ORDER BY attempt
        """,
        job.id,
    )
    waits = [float(row["waited"]) for row in rows[1:]]
    assert waits[0] >= 0.1  # base
    assert waits[1] >= 0.2  # base * 2


async def test_a_job_that_keeps_failing_is_dead_lettered_once_retries_run_out(
    store: PostgresJobStore, db: Database, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "fail")

    async with running(make_worker()):
        dead = await wait_for_status(store, job.id, JobStatus.DEAD_LETTERED)

    assert dead.attempt == FAST_RETRY.max_retries + 1
    assert dead.last_error == "RuntimeError: this job always fails"
    assert attempts(db, job) == ["failed", "failed", "failed"]
    assert db.query("SELECT job_id, reason, attempts, error FROM dead_letters") == [
        {
            "job_id": job.id,
            "reason": "retries_exhausted",
            "attempts": 3,
            "error": "RuntimeError: this job always fails",
        }
    ]


async def test_a_job_with_no_retries_is_dead_lettered_after_one_attempt(
    store: PostgresJobStore, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "fail", retry=RetryPolicy(max_retries=0))

    async with running(make_worker()):
        dead = await wait_for_status(store, job.id, JobStatus.DEAD_LETTERED)

    assert dead.attempt == 1


async def test_a_permanent_error_is_dead_lettered_without_retrying(
    store: PostgresJobStore, db: Database, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "fail", payload={"permanent": True})

    async with running(make_worker()):
        dead = await wait_for_status(store, job.id, JobStatus.DEAD_LETTERED)

    assert dead.attempt == 1
    assert dead.last_error == "PermanentError: this job can never succeed"
    assert db.query("SELECT reason FROM dead_letters") == [{"reason": "permanent_error"}]


async def test_a_job_that_exceeds_its_timeout_is_stopped_and_retried(
    store: PostgresJobStore, db: Database, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    stopped_attempts: list[int] = []

    @registry.register("hang")
    async def hang(ctx: JobContext) -> Any:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            stopped_attempts.append(ctx.attempt)
            raise

    job = await enqueue(store, "hang", timeout_seconds=0.05, retry=RetryPolicy(max_retries=1))

    async with running(make_worker()):
        dead = await wait_for_status(store, job.id, JobStatus.DEAD_LETTERED)

    assert stopped_attempts == [1, 2]
    assert dead.last_error == "timed out after 0.05s"
    assert attempts(db, job) == ["timed_out", "timed_out"]


async def test_a_timeout_error_raised_by_the_handler_is_an_ordinary_failure(
    store: PostgresJobStore, db: Database, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    @registry.register("upstream-timeout")
    async def upstream_timeout(ctx: JobContext) -> Any:
        raise TimeoutError("upstream took too long")

    job = await enqueue(store, "upstream-timeout", retry=RetryPolicy(max_retries=0))

    async with running(make_worker()):
        dead = await wait_for_status(store, job.id, JobStatus.DEAD_LETTERED)

    assert dead.last_error == "TimeoutError: upstream took too long"
    assert attempts(db, job) == ["failed"]


async def test_a_result_that_cannot_be_stored_fails_the_attempt(
    store: PostgresJobStore, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    @registry.register("bad-result")
    async def bad_result(ctx: JobContext) -> Any:
        return {"not json": object()}

    job = await enqueue(store, "bad-result", retry=RetryPolicy(max_retries=0))

    async with running(make_worker()):
        dead = await wait_for_status(store, job.id, JobStatus.DEAD_LETTERED)

    assert dead.last_error is not None
    assert "not JSON serializable" in dead.last_error


async def test_a_job_type_this_worker_does_not_know_is_retried_not_dropped(
    store: PostgresJobStore, db: Database, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "added-in-a-newer-release", retry=RetryPolicy(max_retries=0))

    async with running(make_worker()):
        dead = await wait_for_status(store, job.id, JobStatus.DEAD_LETTERED)

    assert dead.last_error is not None
    assert "no handler registered" in dead.last_error
    assert db.query("SELECT reason FROM dead_letters") == [{"reason": "retries_exhausted"}]


async def test_one_failing_job_does_not_affect_the_others(
    store: PostgresJobStore, make_worker: MakeWorker
) -> None:
    bad = await enqueue(store, "fail", payload={"permanent": True})
    good = await enqueue(store, "echo", payload={"ok": True})

    async with running(make_worker(worker_concurrency=1)):
        await wait_for_status(store, bad.id, JobStatus.DEAD_LETTERED)
        done = await wait_for_status(store, good.id, JobStatus.SUCCEEDED)

    assert done.result == {"ok": True}


# -- graceful shutdown ----------------------------------------------------------------


async def test_shutdown_lets_a_running_job_finish(
    store: PostgresJobStore, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    started = asyncio.Event()

    @registry.register("slow")
    async def slow(ctx: JobContext) -> Any:
        started.set()
        await asyncio.sleep(0.2)
        return {"finished": True}

    job = await enqueue(store, "slow")
    queued_behind = await enqueue(store, "slow")
    worker = make_worker(worker_concurrency=1)
    run = asyncio.create_task(worker.run())
    await started.wait()

    worker.stop()
    await asyncio.wait_for(run, timeout=5)

    finished = await store.get(job.id)
    untouched = await store.get(queued_behind.id)
    assert finished is not None and untouched is not None
    assert finished.status is JobStatus.SUCCEEDED
    assert finished.result == {"finished": True}
    # A worker that is shutting down takes no new work.
    assert untouched.status is JobStatus.QUEUED
    assert untouched.attempt == 0


async def test_shutdown_hands_back_a_job_that_outlasts_the_grace_period(
    store: PostgresJobStore, db: Database, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    started = asyncio.Event()

    @registry.register("endless")
    async def endless(ctx: JobContext) -> Any:
        started.set()
        await asyncio.sleep(60)

    job = await enqueue(store, "endless", timeout_seconds=120)
    worker = make_worker(worker_shutdown_grace_seconds=0.05)
    run = asyncio.create_task(worker.run())
    await started.wait()

    worker.stop()
    await asyncio.wait_for(run, timeout=5)

    handed_back = await store.get(job.id)
    assert handed_back is not None
    # Ready for another worker straight away, instead of waiting two minutes for the lease.
    assert handed_back.status is JobStatus.FAILED
    assert handed_back.locked_by is None
    assert handed_back.last_error == "interrupted: the worker shut down mid-job"
    assert attempts(db, job) == ["interrupted"]


# -- disaster recovery ----------------------------------------------------------------


async def test_a_job_abandoned_by_a_crashed_worker_is_picked_up_by_another(
    store: PostgresJobStore, db: Database, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "echo", payload={"survived": True}, timeout_seconds=0.05)
    # A worker claims the job and then dies: it never reports back.
    [abandoned] = await store.claim("crashed-worker", limit=1, lease_grace_seconds=0)
    assert abandoned.id == job.id

    async with running(make_worker()):
        done = await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    assert done.attempt == 2
    assert done.result == {"survived": True}
    assert attempts(db, job) == ["lease_expired", "succeeded"]
    rows = db.query("SELECT worker_id, error FROM job_attempts WHERE attempt = 1")
    assert rows[0]["worker_id"] == "crashed-worker"
    assert "lease expired" in rows[0]["error"]


async def test_a_job_abandoned_on_its_last_attempt_is_dead_lettered_not_lost(
    store: PostgresJobStore, db: Database, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "echo", timeout_seconds=0.05, retry=RetryPolicy(max_retries=0))
    await store.claim("crashed-worker", limit=1, lease_grace_seconds=0)

    async with running(make_worker()):
        dead = await wait_for_status(store, job.id, JobStatus.DEAD_LETTERED)

    assert dead.attempt == 1
    assert attempts(db, job) == ["lease_expired"]
    assert db.query("SELECT reason FROM dead_letters") == [{"reason": "retries_exhausted"}]


async def test_the_result_of_a_worker_that_outlived_its_lease_is_discarded_and_flagged(
    store: PostgresJobStore, db: Database, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    """A stalled worker is presumed dead and its job is run again elsewhere. When the
    stalled worker wakes up and reports, the store rejects it and records the duplicate."""
    calls: list[int] = []
    wake_up = asyncio.Event()

    @registry.register("stall-once")
    async def stall_once(ctx: JobContext) -> Any:
        calls.append(ctx.attempt)
        if ctx.attempt == 1:
            await wake_up.wait()
            return {"from": "stalled run"}
        return {"from": "second run"}

    job = await enqueue(store, "stall-once", timeout_seconds=30)

    async with running(make_worker()):
        await eventually(lambda: calls == [1])
        db.query("UPDATE jobs SET lease_expires_at = now() - interval '1 second'")
        await wait_for_status(store, job.id, JobStatus.SUCCEEDED)
        wake_up.set()
        await eventually(
            lambda: (
                db.query("SELECT stale_settle FROM job_attempts WHERE attempt = 1")
                == [{"stale_settle": True}]
            )
        )

    final = await store.get(job.id)
    assert final is not None
    assert final.result == {"from": "second run"}
    assert final.attempt == 2
    assert calls == [1, 2]
    assert attempts(db, job) == ["lease_expired", "succeeded"]


class Blip:
    """Wraps the store and makes the first calls of one operation fail, the way they do
    while the database is unreachable."""

    def __init__(self, store: PostgresJobStore, operation: str, failures: int) -> None:
        self._store = store
        self._operation = operation
        self.remaining = failures

    def __getattr__(self, name: str) -> Any:
        real = getattr(self._store, name)
        if name != self._operation:
            return real

        async def failing(*args: Any, **kwargs: Any) -> Any:
            if self.remaining > 0:
                self.remaining -= 1
                raise psycopg.OperationalError("connection lost")
            return await real(*args, **kwargs)

        return failing


async def test_the_worker_keeps_polling_through_a_database_outage(
    store: PostgresJobStore, make_worker: MakeWorker
) -> None:
    job = await enqueue(store, "echo")
    outage = Blip(store, "claim", failures=5)

    async with running(make_worker(outage)):
        done = await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    assert outage.remaining == 0
    assert done.attempt == 1


async def test_recording_a_result_is_retried_through_a_database_blip(
    store: PostgresJobStore, registry: HandlerRegistry, make_worker: MakeWorker
) -> None:
    runs = 0

    @registry.register("once")
    async def once(ctx: JobContext) -> Any:
        nonlocal runs
        runs += 1
        return {"run": runs}

    job = await enqueue(store, "once")

    async with running(make_worker(Blip(store, "complete", failures=1))):
        done = await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    # The handler ran once: the blip cost a retry of the write, not of the job.
    assert runs == 1
    assert done.attempt == 1


async def test_a_result_that_could_never_be_recorded_means_the_job_runs_again(
    store: PostgresJobStore,
    db: Database,
    registry: HandlerRegistry,
    make_worker: MakeWorker,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The at-least-once case: the work was done, but the worker could not say so."""
    monkeypatch.setattr(runner, "SETTLE_RETRY_DELAYS_SECONDS", (0.01,))
    runs = 0

    @registry.register("twice")
    async def twice(ctx: JobContext) -> Any:
        nonlocal runs
        runs += 1
        return {"run": runs}

    job = await enqueue(store, "twice", timeout_seconds=0.1)
    outage = Blip(store, "complete", failures=2)

    async with running(make_worker(outage, worker_lease_grace_seconds=0)):
        done = await wait_for_status(store, job.id, JobStatus.SUCCEEDED)

    assert runs == 2
    assert done.attempt == 2
    assert done.result == {"run": 2}
    assert attempts(db, job) == ["lease_expired", "succeeded"]
