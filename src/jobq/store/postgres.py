"""All SQL lives here, and so does every job state transition.

Each transition is a single statement (or a single transaction) guarded by the state it
expects to find, so concurrent API instances and workers cannot corrupt a job: the loser
of a race simply matches zero rows.
"""

from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, LiteralString, Self
from uuid import UUID

from psycopg import AsyncConnection, AsyncCursor
from psycopg.rows import DictRow, TupleRow, dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from jobq.domain.models import (
    AttemptOutcome,
    DeadLetterReason,
    Job,
    JobStatus,
    NewJob,
    RetryPolicy,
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
    def from_url(cls, database_url: str, *, pool_size: int, acquire_timeout_seconds: float) -> Self:
        """Build a store with its own bounded connection pool. Call `open` before use.

        Connections run in autocommit mode and never use server-side prepared
        statements, which keeps every query compatible with PgBouncer transaction pooling.
        """
        pool = AsyncConnectionPool(
            database_url,
            min_size=1,
            max_size=pool_size,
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


def _job_from_row(row: Mapping[str, Any]) -> Job:
    return Job(
        id=row["id"],
        type=row["type"],
        payload=row["payload"],
        status=JobStatus(row["status"]),
        priority=row["priority"],
        timeout_seconds=row["timeout_seconds"],
        retry=RetryPolicy(
            max_retries=row["max_retries"],
            backoff_base_seconds=row["backoff_base_seconds"],
            backoff_cap_seconds=row["backoff_cap_seconds"],
            jitter=row["backoff_jitter"],
        ),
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
