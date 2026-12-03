"""All SQL lives here, and so does every job state transition.

Each transition is a single statement (or a single transaction) guarded by the state it
expects to find, so concurrent API instances and workers cannot corrupt a job: the loser
of a race simply matches zero rows.
"""

from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, LiteralString, Self
from uuid import UUID

from psycopg import AsyncConnection, AsyncCursor
from psycopg.rows import DictRow, TupleRow, dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from jobq.domain.models import (
    AttemptOutcome,
    DeadLetterEntry,
    DeadLetterReason,
    Job,
    JobStatus,
    NewJob,
    NewSchedule,
    Percentiles,
    QueueDepth,
    QueueStats,
    RetryPolicy,
    Schedule,
)
from jobq.domain.retry import DeadLetter, FailureDecision

Pool = AsyncConnectionPool[AsyncConnection[TupleRow]]


@dataclass(frozen=True)
class ReapResult:
    """What the reaper did with jobs whose lease had expired."""

    retried: int = 0
    dead_lettered: int = 0


_INSERT_JOB: LiteralString = """
INSERT INTO jobs (type, payload, priority, max_retries, timeout_seconds,
                  backoff_base_seconds, backoff_cap_seconds, backoff_jitter,
                  scheduled_for, run_at, idempotency_key)
VALUES (%(type)s, %(payload)s, %(priority)s, %(max_retries)s, %(timeout_seconds)s,
        %(backoff_base_seconds)s, %(backoff_cap_seconds)s, %(backoff_jitter)s,
        COALESCE(%(run_at)s::timestamptz, now()), COALESCE(%(run_at)s::timestamptz, now()),
        %(idempotency_key)s)
ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
RETURNING *
"""

# Claims up to `limit` ready jobs in one statement. FOR UPDATE SKIP LOCKED makes
# concurrent workers pick disjoint rows instead of queueing behind each other, and the
# same statement records the attempt, so a claim is never half done.
_CLAIM: LiteralString = """
WITH next AS (
    SELECT id FROM jobs
    WHERE status IN ('queued', 'failed')
      AND run_at <= now()
      AND NOT (SELECT paused FROM queue_control)
    ORDER BY priority DESC, run_at, id
    LIMIT %(limit)s
    FOR UPDATE SKIP LOCKED
), claimed AS (
    UPDATE jobs j
    SET status = 'running',
        attempt = j.attempt + 1,
        locked_by = %(worker_id)s,
        lease_expires_at = now() + make_interval(secs => j.timeout_seconds + %(lease_grace)s),
        updated_at = now()
    FROM next
    WHERE j.id = next.id
    RETURNING j.*
), logged AS (
    INSERT INTO job_attempts (job_id, attempt, worker_id, eligible_at)
    SELECT id, attempt, locked_by, run_at FROM claimed
)
SELECT * FROM claimed ORDER BY priority DESC, run_at, id
"""

# Fencing: a result is accepted only from the worker that holds the current lease on the
# current attempt. A worker that outlived its lease matches no row and changes nothing.
_HOLDS_LEASE: LiteralString = """
    id = %(job_id)s AND status = 'running'
    AND locked_by = %(worker_id)s AND attempt = %(attempt)s
"""

_CLOSE_ATTEMPT: LiteralString = """
    UPDATE job_attempts a
    SET finished_at = now(), outcome = %(outcome)s, error = %(error)s
    FROM settled
    WHERE a.job_id = settled.id AND a.attempt = settled.attempt AND a.finished_at IS NULL
"""

_COMPLETE: LiteralString = (
    """
WITH settled AS (
    UPDATE jobs
    SET status = 'succeeded', result = %(result)s, locked_by = NULL, lease_expires_at = NULL,
        finished_at = now(), updated_at = now()
    WHERE """
    + _HOLDS_LEASE
    + """
    RETURNING id, attempt
), closed AS ("""
    + _CLOSE_ATTEMPT
    + """)
SELECT count(*) AS settled FROM settled
"""
)

_RETRY: LiteralString = (
    """
WITH settled AS (
    UPDATE jobs
    SET status = 'failed', last_error = %(error)s, locked_by = NULL, lease_expires_at = NULL,
        run_at = now() + make_interval(secs => %(delay_seconds)s), updated_at = now()
    WHERE """
    + _HOLDS_LEASE
    + """
    RETURNING id, attempt
), closed AS ("""
    + _CLOSE_ATTEMPT
    + """)
SELECT count(*) AS settled FROM settled
"""
)

# The dead-letter row is written by the same statement that changes the status, so a job
# is never dead_lettered without an entry in the dead-letter store, or the reverse.
_DEAD_LETTER: LiteralString = (
    """
WITH settled AS (
    UPDATE jobs
    SET status = 'dead_lettered', last_error = %(error)s, locked_by = NULL,
        lease_expires_at = NULL, finished_at = now(), updated_at = now()
    WHERE """
    + _HOLDS_LEASE
    + """
    RETURNING id, attempt
), closed AS ("""
    + _CLOSE_ATTEMPT
    + """
), buried AS (
    INSERT INTO dead_letters (job_id, reason, error, attempts)
    SELECT id, %(reason)s, %(error)s, attempt FROM settled
)
SELECT count(*) AS settled FROM settled
"""
)

# A lease is only ever taken away by the reaper, so a rejected result for an attempt that
# the reaper closed means the handler ran to the end after the job was handed to someone
# else: a detected duplicate execution.
_MARK_STALE_SETTLE: LiteralString = """
UPDATE job_attempts SET stale_settle = true
WHERE job_id = %(job_id)s AND attempt = %(attempt)s AND worker_id = %(worker_id)s
  AND outcome = 'lease_expired'
"""

_CANCEL: LiteralString = """
UPDATE jobs
SET status = 'cancelled', finished_at = now(), updated_at = now()
WHERE id = %(job_id)s AND status IN ('queued', 'failed')
RETURNING *
"""

_SELECT_EXPIRED: LiteralString = """
SELECT * FROM jobs
WHERE status = 'running' AND lease_expires_at < now()
ORDER BY lease_expires_at
LIMIT %(limit)s
FOR UPDATE SKIP LOCKED
"""

_DEPTH: LiteralString = """
SELECT
    count(*) FILTER (WHERE status <> 'running' AND run_at <= now()) AS ready,
    count(*) FILTER (WHERE status <> 'running' AND run_at > now()) AS scheduled,
    count(*) FILTER (WHERE status = 'running') AS running,
    COALESCE(extract(epoch FROM now() - min(run_at) FILTER (
        WHERE status <> 'running' AND run_at <= now())), 0)::float8 AS oldest_ready_age_seconds,
    (SELECT count(*) FROM dead_letters WHERE requeued_at IS NULL) AS dead_lettered,
    (SELECT paused FROM queue_control) AS paused
FROM jobs
WHERE status IN ('queued', 'failed', 'running')
"""

# Cancels waiting jobs in batches, so draining a deep queue never holds one long lock.
# The cutoff makes the drain finite even while new jobs keep arriving. Jobs a worker is
# claiming at this instant are skipped: they are about to run.
_DRAIN_BATCH: LiteralString = """
WITH batch AS (
    SELECT id FROM jobs
    WHERE status IN ('queued', 'failed')
      AND created_at <= %(cutoff)s
      AND (%(type)s::text IS NULL OR type = %(type)s)
    LIMIT %(batch_size)s
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET status = 'cancelled', finished_at = now(), updated_at = now()
FROM batch
WHERE j.id = batch.id
"""

_LIST_DEAD_LETTERS: LiteralString = """
SELECT d.id AS dead_letter_id, d.reason, d.error, d.attempts, d.dead_lettered_at, j.*
FROM dead_letters d
JOIN jobs j ON j.id = d.job_id
WHERE d.requeued_at IS NULL
  AND (%(before)s::bigint IS NULL OR d.id < %(before)s)
ORDER BY d.id DESC
LIMIT %(limit)s
"""

# Workers that crashed never remove their row, so each heartbeat also sweeps rows that
# have been silent for a long time.
_HEARTBEAT: LiteralString = """
WITH swept AS (
    DELETE FROM workers WHERE last_heartbeat_at < now() - interval '10 minutes'
)
INSERT INTO workers (worker_id, concurrency, in_flight)
VALUES (%(worker_id)s, %(concurrency)s, %(in_flight)s)
ON CONFLICT (worker_id) DO UPDATE
SET concurrency = EXCLUDED.concurrency, in_flight = EXCLUDED.in_flight,
    last_heartbeat_at = now()
"""

_STATS: LiteralString = """
WITH recent_attempts AS (
    SELECT outcome, stale_settle,
           extract(epoch FROM finished_at - started_at)::float8 AS run_seconds,
           extract(epoch FROM started_at - eligible_at)::float8 AS wait_seconds
    FROM job_attempts
    WHERE finished_at > now() - make_interval(secs => %(window)s)
), recent_successes AS (
    SELECT extract(epoch FROM finished_at - scheduled_for)::float8 AS latency_seconds
    FROM jobs
    WHERE status = 'succeeded' AND finished_at > now() - make_interval(secs => %(window)s)
)
SELECT
    (SELECT count(*) FROM workers
      WHERE last_heartbeat_at > now() - make_interval(secs => %(worker_ttl)s)) AS workers,
    (SELECT COALESCE(sum(concurrency), 0) FROM workers
      WHERE last_heartbeat_at > now() - make_interval(secs => %(worker_ttl)s)) AS worker_slots,
    (SELECT COALESCE(jsonb_object_agg(outcome, n), '{}'::jsonb)
       FROM (SELECT outcome, count(*) AS n FROM recent_attempts GROUP BY outcome) o) AS attempts,
    (SELECT count(*) FROM recent_attempts WHERE stale_settle) AS stale_settles,
    (SELECT count(*) FROM recent_successes) AS jobs_succeeded,
    (SELECT count(*) FROM dead_letters
      WHERE dead_lettered_at > now() - make_interval(secs => %(window)s)) AS jobs_dead_lettered,
    (SELECT percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP (ORDER BY latency_seconds)
       FROM recent_successes) AS latency,
    (SELECT percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP (ORDER BY wait_seconds)
       FROM recent_attempts) AS queue_wait,
    (SELECT percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP (ORDER BY run_seconds)
       FROM recent_attempts) AS run_time
"""

_INSERT_SCHEDULE: LiteralString = """
INSERT INTO schedules (name, cron, job_type, payload, priority, max_retries, timeout_seconds,
                       backoff_base_seconds, backoff_cap_seconds, backoff_jitter, next_run_at)
VALUES (%(name)s, %(cron)s, %(type)s, %(payload)s, %(priority)s, %(max_retries)s,
        %(timeout_seconds)s, %(backoff_base_seconds)s, %(backoff_cap_seconds)s,
        %(backoff_jitter)s, %(next_run_at)s)
ON CONFLICT (name) DO NOTHING
RETURNING *
"""

# Locking the schedule row is what makes a tick exactly-once: of all the workers running
# the scheduler, one gets the row, and the others skip it and later see the new next_run_at.
_SELECT_DUE_SCHEDULES: LiteralString = """
SELECT *, now() AS db_now FROM schedules
WHERE enabled AND next_run_at <= now()
ORDER BY next_run_at
LIMIT %(limit)s
FOR UPDATE SKIP LOCKED
"""

# The unique index on (schedule_id, scheduled_for) is a second line of defence: even a
# scheduler bug could not enqueue the same tick twice.
_INSERT_SCHEDULED_JOB: LiteralString = """
INSERT INTO jobs (type, payload, priority, max_retries, timeout_seconds, backoff_base_seconds,
                  backoff_cap_seconds, backoff_jitter, scheduled_for, run_at, schedule_id)
SELECT job_type, payload, priority, max_retries, timeout_seconds, backoff_base_seconds,
       backoff_cap_seconds, backoff_jitter, next_run_at, next_run_at, id
FROM schedules WHERE id = %(schedule_id)s
ON CONFLICT (schedule_id, scheduled_for) WHERE schedule_id IS NOT NULL DO NOTHING
"""

_REQUEUE_DEAD_LETTER: LiteralString = """
WITH revived AS (
    UPDATE dead_letters SET requeued_at = now()
    WHERE job_id = %(job_id)s AND requeued_at IS NULL
    RETURNING job_id
)
UPDATE jobs j
SET status = 'queued', attempt = 0, run_at = now(), finished_at = NULL, updated_at = now()
FROM revived
WHERE j.id = revived.job_id AND j.status = 'dead_lettered'
RETURNING j.*
"""


class PostgresJobStore:
    """Queue, result store and dead-letter store, all backed by one Postgres database."""

    def __init__(self, pool: Pool) -> None:
        self._pool = pool

    @classmethod
    def from_url(
        cls,
        database_url: str,
        *,
        pool_size: int,
        acquire_timeout_seconds: float,
        max_waiting: int = 0,
    ) -> Self:
        """Build a store with its own bounded connection pool. Call `open` before use.

        The pool is what protects Postgres during a spike: at most `pool_size`
        connections, callers wait at most `acquire_timeout_seconds` for one, and at
        most `max_waiting` callers wait at all (0 means no limit). Past those bounds
        the pool raises instead of queueing.

        Connections run in autocommit mode and never use server-side prepared
        statements, which keeps every query compatible with PgBouncer transaction pooling.
        """
        pool = AsyncConnectionPool(
            database_url,
            min_size=1,
            max_size=pool_size,
            max_waiting=max_waiting,
            timeout=acquire_timeout_seconds,
            kwargs={"autocommit": True, "prepare_threshold": None},
            open=False,
        )
        return cls(pool)

    async def open(self, *, wait: bool = False) -> None:
        """Start the pool. With `wait` the call fails fast if the database is unreachable;
        without it connections are established in the background and retried."""
        await self._pool.open(wait=wait)

    async def close(self) -> None:
        await self._pool.close()

    async def ping(self) -> None:
        """Raise if the database cannot be reached."""
        async with self._cursor() as cur:
            await cur.execute("SELECT 1")

    # -- submission and lookup ------------------------------------------------------

    async def enqueue(self, new: NewJob) -> tuple[Job, bool]:
        """Persist a job. Returns the job and whether this call created it.

        If another job already holds the same idempotency key, that job is returned
        and nothing is inserted.
        """
        params = {
            "type": new.type,
            "payload": Jsonb(new.payload),
            "priority": new.priority,
            "max_retries": new.retry.max_retries,
            "timeout_seconds": new.timeout_seconds,
            "backoff_base_seconds": new.retry.backoff_base_seconds,
            "backoff_cap_seconds": new.retry.backoff_cap_seconds,
            "backoff_jitter": new.retry.jitter,
            "run_at": new.run_at,
            "idempotency_key": new.idempotency_key,
        }
        async with self._cursor() as cur:
            await cur.execute(_INSERT_JOB, params)
            row = await cur.fetchone()
            if row is not None:
                return _job_from_row(row), True
            await cur.execute(
                "SELECT * FROM jobs WHERE idempotency_key = %s", (new.idempotency_key,)
            )
            existing = await cur.fetchone()
        if existing is None:  # the conflicting job was deleted in between; cannot happen today
            raise RuntimeError("idempotency conflict without an existing job")
        return _job_from_row(existing), False

    async def get(self, job_id: UUID) -> Job | None:
        async with self._cursor() as cur:
            await cur.execute("SELECT * FROM jobs WHERE id = %s", (job_id,))
            row = await cur.fetchone()
        return _job_from_row(row) if row is not None else None

    async def get_by_idempotency_key(self, key: str) -> Job | None:
        async with self._cursor() as cur:
            await cur.execute("SELECT * FROM jobs WHERE idempotency_key = %s", (key,))
            row = await cur.fetchone()
        return _job_from_row(row) if row is not None else None

    # -- worker side: claim and settle ----------------------------------------------

    async def claim(self, worker_id: str, limit: int, lease_grace_seconds: float) -> list[Job]:
        """Take up to `limit` ready jobs for `worker_id`, highest priority first.

        Each claimed job becomes `running`, has its attempt counter incremented and
        gets a lease that expires `timeout_seconds + lease_grace_seconds` from now.
        """
        params = {"worker_id": worker_id, "limit": limit, "lease_grace": lease_grace_seconds}
        async with self._cursor() as cur:
            await cur.execute(_CLAIM, params)
            return [_job_from_row(row) for row in await cur.fetchall()]

    async def complete(self, job: Job, result: Any) -> bool:
        """Record success. Returns False if `job` no longer holds its lease."""
        params = {
            **_lease_params(job),
            "result": Jsonb(result) if result is not None else None,
            "outcome": AttemptOutcome.SUCCEEDED.value,
            "error": None,
        }
        async with self._cursor() as cur:
            return await self._settle(cur, _COMPLETE, params)

    async def retry(
        self, job: Job, error: str, delay_seconds: float, outcome: AttemptOutcome
    ) -> bool:
        """Record a failed attempt and schedule the next one after `delay_seconds`.

        Returns False if `job` no longer holds its lease.
        """
        async with self._cursor() as cur:
            return await self._retry(cur, job, error, delay_seconds, outcome)

    async def dead_letter(
        self, job: Job, error: str, reason: DeadLetterReason, outcome: AttemptOutcome
    ) -> bool:
        """Record a final failure and move the job to the dead-letter store.

        Returns False if `job` no longer holds its lease.
        """
        async with self._cursor() as cur:
            return await self._dead_letter(cur, job, error, reason, outcome)

    async def reap_expired(
        self, decide: Callable[[Job], FailureDecision], limit: int = 100
    ) -> ReapResult:
        """Recover jobs whose worker stopped reporting.

        An expired lease is treated as a failed attempt: `decide` chooses between a
        retry with backoff and the dead-letter store, exactly as it does for a failure
        reported by a live worker. Safe to run from every worker at once.
        """
        retried = dead_lettered = 0
        async with self._transaction() as cur:
            await cur.execute(_SELECT_EXPIRED, {"limit": limit})
            expired = [_job_from_row(row) for row in await cur.fetchall()]
            for job in expired:
                error = (
                    f"lease expired: worker {job.locked_by} did not report a result "
                    f"for attempt {job.attempt}"
                )
                decision = decide(job)
                if isinstance(decision, DeadLetter):
                    await self._dead_letter(
                        cur, job, error, decision.reason, AttemptOutcome.LEASE_EXPIRED
                    )
                    dead_lettered += 1
                else:
                    await self._retry(
                        cur, job, error, decision.delay_seconds, AttemptOutcome.LEASE_EXPIRED
                    )
                    retried += 1
        return ReapResult(retried=retried, dead_lettered=dead_lettered)

    # -- operator actions -----------------------------------------------------------

    async def cancel(self, job_id: UUID) -> Job | None:
        """Cancel a job that is waiting to run. Returns None if it was not waiting."""
        async with self._cursor() as cur:
            await cur.execute(_CANCEL, {"job_id": job_id})
            row = await cur.fetchone()
        return _job_from_row(row) if row is not None else None

    async def requeue_dead_letter(self, job_id: UUID) -> Job | None:
        """Give a dead-lettered job a fresh set of attempts. Returns None if the job
        is not currently dead-lettered."""
        async with self._cursor() as cur:
            await cur.execute(_REQUEUE_DEAD_LETTER, {"job_id": job_id})
            row = await cur.fetchone()
        return _job_from_row(row) if row is not None else None

    async def list_dead_letters(
        self, limit: int = 50, before: int | None = None
    ) -> list[DeadLetterEntry]:
        """Dead-lettered jobs that have not been requeued, newest first.

        To page, pass the `id` of the last entry received as `before`.
        """
        async with self._cursor() as cur:
            await cur.execute(_LIST_DEAD_LETTERS, {"limit": limit, "before": before})
            rows = await cur.fetchall()
        return [
            DeadLetterEntry(
                id=row["dead_letter_id"],
                job=_job_from_row(row),
                reason=DeadLetterReason(row["reason"]),
                error=row["error"],
                attempts=row["attempts"],
                dead_lettered_at=row["dead_lettered_at"],
            )
            for row in rows
        ]

    async def depth(self) -> QueueDepth:
        async with self._cursor() as cur:
            await cur.execute(_DEPTH)
            row = await cur.fetchone()
        assert row is not None  # an aggregate without GROUP BY always returns one row
        return QueueDepth(**row)

    async def drain(self, job_type: str | None = None, batch_size: int = 1000) -> int:
        """Cancel every job that is waiting to run, optionally only those of one type.

        Running jobs are left to finish. Returns the number of jobs cancelled.
        """
        cancelled = 0
        async with self._cursor() as cur:
            await cur.execute("SELECT now() AS cutoff")
            row = await cur.fetchone()
            assert row is not None
            params = {"cutoff": row["cutoff"], "type": job_type, "batch_size": batch_size}
            while True:
                await cur.execute(_DRAIN_BATCH, params)
                cancelled += cur.rowcount
                if cur.rowcount < batch_size:
                    return cancelled

    async def set_paused(self, paused: bool) -> None:
        """Stop or resume handing out jobs. Submissions are still accepted while paused,
        and jobs that are already running finish normally."""
        async with self._cursor() as cur:
            await cur.execute("UPDATE queue_control SET paused = %s, updated_at = now()", (paused,))

    # -- observability --------------------------------------------------------------

    async def heartbeat(self, worker_id: str, concurrency: int, in_flight: int) -> None:
        """Record that a worker is alive and how busy it is."""
        params = {"worker_id": worker_id, "concurrency": concurrency, "in_flight": in_flight}
        async with self._cursor() as cur:
            await cur.execute(_HEARTBEAT, params)

    async def remove_worker(self, worker_id: str) -> None:
        """Forget a worker that is shutting down, so its slots stop counting at once."""
        async with self._cursor() as cur:
            await cur.execute("DELETE FROM workers WHERE worker_id = %s", (worker_id,))

    async def stats(self, window_seconds: float, worker_ttl_seconds: float) -> QueueStats:
        """Queue health computed from the database, so every API instance reports the
        same numbers. A worker counts as alive if it sent a heartbeat within
        `worker_ttl_seconds`."""
        depth = await self.depth()
        async with self._cursor() as cur:
            await cur.execute(_STATS, {"window": window_seconds, "worker_ttl": worker_ttl_seconds})
            row = await cur.fetchone()
        assert row is not None
        return QueueStats(
            window_seconds=window_seconds,
            depth=depth,
            workers=row["workers"],
            worker_slots=row["worker_slots"],
            attempts={outcome: row["attempts"].get(outcome.value, 0) for outcome in AttemptOutcome},
            stale_settles=row["stale_settles"],
            jobs_succeeded=row["jobs_succeeded"],
            jobs_dead_lettered=row["jobs_dead_lettered"],
            latency=_percentiles(row["latency"]),
            queue_wait=_percentiles(row["queue_wait"]),
            run_time=_percentiles(row["run_time"]),
        )

    # -- recurring jobs -------------------------------------------------------------

    async def create_schedule(self, new: NewSchedule, next_run_at: datetime) -> Schedule | None:
        """Store a schedule. Returns None if the name is already taken."""
        params = {
            "name": new.name,
            "cron": new.cron,
            "type": new.type,
            "payload": Jsonb(new.payload),
            "priority": new.priority,
            "max_retries": new.retry.max_retries,
            "timeout_seconds": new.timeout_seconds,
            "backoff_base_seconds": new.retry.backoff_base_seconds,
            "backoff_cap_seconds": new.retry.backoff_cap_seconds,
            "backoff_jitter": new.retry.jitter,
            "next_run_at": next_run_at,
        }
        async with self._cursor() as cur:
            await cur.execute(_INSERT_SCHEDULE, params)
            row = await cur.fetchone()
        return _schedule_from_row(row) if row is not None else None

    async def list_schedules(self) -> list[Schedule]:
        async with self._cursor() as cur:
            await cur.execute("SELECT * FROM schedules ORDER BY name")
            return [_schedule_from_row(row) for row in await cur.fetchall()]

    async def get_schedule(self, schedule_id: UUID) -> Schedule | None:
        async with self._cursor() as cur:
            await cur.execute("SELECT * FROM schedules WHERE id = %s", (schedule_id,))
            row = await cur.fetchone()
        return _schedule_from_row(row) if row is not None else None

    async def set_schedule_enabled(
        self, schedule_id: UUID, enabled: bool, next_run_at: datetime
    ) -> Schedule | None:
        """Switch a schedule on or off. `next_run_at` is when it next fires if enabled,
        so re-enabling never fires a tick that passed while it was off."""
        async with self._cursor() as cur:
            await cur.execute(
                "UPDATE schedules SET enabled = %s, next_run_at = %s WHERE id = %s RETURNING *",
                (enabled, next_run_at, schedule_id),
            )
            row = await cur.fetchone()
        return _schedule_from_row(row) if row is not None else None

    async def delete_schedule(self, schedule_id: UUID) -> bool:
        """Delete a schedule. Jobs it already enqueued are kept and still run."""
        async with self._cursor() as cur:
            await cur.execute("DELETE FROM schedules WHERE id = %s", (schedule_id,))
            return cur.rowcount == 1

    async def enqueue_due_schedules(
        self, next_tick: Callable[[str, datetime], datetime], limit: int = 100
    ) -> int:
        """Enqueue one job for every schedule whose tick has come, and advance it.

        `next_tick(cron, after)` computes the following tick. A schedule that fell
        behind (no worker was running) fires once and then skips to the next tick in
        the future, rather than replaying every tick it missed. Safe to run from every
        worker at once. Returns the number of jobs enqueued.
        """
        enqueued = 0
        async with self._transaction() as cur:
            await cur.execute(_SELECT_DUE_SCHEDULES, {"limit": limit})
            for due in await cur.fetchall():
                await cur.execute(_INSERT_SCHEDULED_JOB, {"schedule_id": due["id"]})
                enqueued += cur.rowcount
                await cur.execute(
                    "UPDATE schedules SET next_run_at = %s, last_enqueued_at = now() WHERE id = %s",
                    (next_tick(due["cron"], due["db_now"]), due["id"]),
                )
        return enqueued

    # -- internals ------------------------------------------------------------------

    async def _retry(
        self,
        cur: AsyncCursor[DictRow],
        job: Job,
        error: str,
        delay_seconds: float,
        outcome: AttemptOutcome,
    ) -> bool:
        params = {
            **_lease_params(job),
            "error": error,
            "delay_seconds": delay_seconds,
            "outcome": outcome.value,
        }
        return await self._settle(cur, _RETRY, params)

    async def _dead_letter(
        self,
        cur: AsyncCursor[DictRow],
        job: Job,
        error: str,
        reason: DeadLetterReason,
        outcome: AttemptOutcome,
    ) -> bool:
        params = {
            **_lease_params(job),
            "error": error,
            "reason": reason.value,
            "outcome": outcome.value,
        }
        return await self._settle(cur, _DEAD_LETTER, params)

    async def _settle(
        self, cur: AsyncCursor[DictRow], statement: LiteralString, params: dict[str, Any]
    ) -> bool:
        """Run a fenced settle statement. If the lease was lost, flag the attempt so the
        duplicate execution is visible, and report False."""
        await cur.execute(statement, params)
        row = await cur.fetchone()
        settled = row is not None and row["settled"] == 1
        if not settled:
            await cur.execute(_MARK_STALE_SETTLE, params)
        return settled

    @asynccontextmanager
    async def _cursor(self) -> AsyncIterator[AsyncCursor[DictRow]]:
        """A cursor on a pooled autocommit connection: each statement is its own transaction."""
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            yield cur

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncCursor[DictRow]]:
        """A cursor inside one explicit transaction, for transitions spanning several statements."""
        async with (
            self._pool.connection() as conn,
            conn.transaction(),
            conn.cursor(row_factory=dict_row) as cur,
        ):
            yield cur


def _lease_params(job: Job) -> dict[str, Any]:
    return {"job_id": job.id, "worker_id": job.locked_by, "attempt": job.attempt}


def _percentiles(values: list[float] | None) -> Percentiles | None:
    """percentile_cont over no rows yields NULL."""
    return Percentiles(p50=values[0], p95=values[1]) if values else None


def _schedule_from_row(row: Mapping[str, Any]) -> Schedule:
    return Schedule(
        id=row["id"],
        name=row["name"],
        cron=row["cron"],
        type=row["job_type"],
        payload=row["payload"],
        priority=row["priority"],
        timeout_seconds=row["timeout_seconds"],
        retry=_retry_policy_from_row(row),
        enabled=row["enabled"],
        next_run_at=row["next_run_at"],
        last_enqueued_at=row["last_enqueued_at"],
        created_at=row["created_at"],
    )


def _retry_policy_from_row(row: Mapping[str, Any]) -> RetryPolicy:
    return RetryPolicy(
        max_retries=row["max_retries"],
        backoff_base_seconds=row["backoff_base_seconds"],
        backoff_cap_seconds=row["backoff_cap_seconds"],
        jitter=row["backoff_jitter"],
    )


def _job_from_row(row: Mapping[str, Any]) -> Job:
    return Job(
        id=row["id"],
        type=row["type"],
        payload=row["payload"],
        status=JobStatus(row["status"]),
        priority=row["priority"],
        timeout_seconds=row["timeout_seconds"],
        retry=_retry_policy_from_row(row),
        attempt=row["attempt"],
        scheduled_for=row["scheduled_for"],
        run_at=row["run_at"],
        locked_by=row["locked_by"],
        lease_expires_at=row["lease_expires_at"],
        last_error=row["last_error"],
        result=row["result"],
        idempotency_key=row["idempotency_key"],
        schedule_id=row["schedule_id"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        finished_at=row["finished_at"],
    )
