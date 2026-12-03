"""The worker: claims jobs, runs their handlers, and reports what happened.

Delivery is at-least-once. A job is only ever run by the worker holding its lease, and a
result is only accepted from that worker, but a worker can die after a handler's side
effects and before the result is recorded. The job then runs again.
"""

import asyncio
import json
import logging
import os
import random
import socket
import time
from collections.abc import Awaitable, Callable, Coroutine
from datetime import datetime
from typing import Any, Protocol
from uuid import uuid4

from jobq.config import Settings
from jobq.domain.cron import next_tick
from jobq.domain.errors import PermanentError
from jobq.domain.models import AttemptOutcome, DeadLetterReason, Job
from jobq.domain.retry import DeadLetter, FailureDecision, decide_after_failure
from jobq.handlers.registry import HandlerRegistry, JobContext
from jobq.store.postgres import ReapResult
from jobq.worker.periodic import run_periodically, sleep_unless_stopped

logger = logging.getLogger(__name__)

MAX_ERROR_LENGTH = 2000
# Pauses between attempts to record a job's outcome while the database is unreachable.
SETTLE_RETRY_DELAYS_SECONDS = (0.2, 1.0, 3.0)


class JobQueue(Protocol):
    """The storage operations a worker needs. `PostgresJobStore` implements them."""

    async def claim(self, worker_id: str, limit: int, lease_grace_seconds: float) -> list[Job]: ...

    async def complete(self, job: Job, result: Any) -> bool: ...

    async def retry(
        self, job: Job, error: str, delay_seconds: float, outcome: AttemptOutcome
    ) -> bool: ...

    async def dead_letter(
        self, job: Job, error: str, reason: DeadLetterReason, outcome: AttemptOutcome
    ) -> bool: ...

    async def reap_expired(
        self, decide: Callable[[Job], FailureDecision], limit: int = 100
    ) -> ReapResult: ...

    async def enqueue_due_schedules(
        self, next_tick: Callable[[str, datetime], datetime], limit: int = 100
    ) -> int: ...

    async def heartbeat(self, worker_id: str, concurrency: int, in_flight: int) -> None: ...

    async def remove_worker(self, worker_id: str) -> None: ...


def new_worker_id() -> str:
    """Unique per process, and readable enough to trace a job back to a container."""
    return f"{socket.gethostname()}-{os.getpid()}-{uuid4().hex[:8]}"


class Worker:
    def __init__(
        self,
        queue: JobQueue,
        registry: HandlerRegistry,
        settings: Settings,
        *,
        rng: random.Random | None = None,
        worker_id: str | None = None,
    ) -> None:
        self.worker_id = worker_id or new_worker_id()
        self._queue = queue
        self._registry = registry
        self._settings = settings
        self._rng = rng or random.Random()
        self._stop = asyncio.Event()
        self._in_flight: set[asyncio.Task[None]] = set()

    @property
    def in_flight(self) -> int:
        return len(self._in_flight)

    def stop(self) -> None:
        """Begin a graceful shutdown. Safe to call from a signal handler."""
        self._stop.set()

    async def run(self) -> None:
        """Process jobs until `stop` is called, then shut down gracefully."""
        logger.info(
            "worker_started",
            extra={
                "worker_id": self.worker_id,
                "concurrency": self._settings.worker_concurrency,
                "job_types": self._registry.types(),
            },
        )
        chores = [asyncio.create_task(chore) for chore in self._chores()]
        try:
            await self._claim_loop()
            await self._finish_in_flight()
        finally:
            for chore in chores:
                chore.cancel()
            await asyncio.gather(*chores, return_exceptions=True)
        await self._deregister()
        logger.info("worker_stopped", extra={"worker_id": self.worker_id})

    # -- claiming -------------------------------------------------------------------

    async def _claim_loop(self) -> None:
        stopped = asyncio.create_task(self._stop.wait())
        try:
            while not self._stop.is_set():
                free_slots = self._settings.worker_concurrency - len(self._in_flight)
                if free_slots == 0:
                    await asyncio.wait(
                        {*self._in_flight, stopped}, return_when=asyncio.FIRST_COMPLETED
                    )
                    continue
                jobs = await self._claim(free_slots)
                for job in jobs:
                    self._start(job)
                if len(jobs) < free_slots:
                    # The queue is empty, so poll again after a pause. A full batch
                    # means there is a backlog: claim again as soon as a slot frees up.
                    pause = self._settings.worker_poll_interval_seconds
                    await sleep_unless_stopped(self._stop, pause * self._rng.uniform(0.5, 1.5))
        finally:
            stopped.cancel()

    async def _claim(self, limit: int) -> list[Job]:
        try:
            return await self._queue.claim(
                self.worker_id, limit, self._settings.worker_lease_grace_seconds
            )
        except Exception:
            # Most likely the database is unreachable. Keep polling: the connection
            # pool reconnects on its own and the worker recovers without a restart.
            logger.exception("claim_failed", extra={"worker_id": self.worker_id})
            return []

    def _start(self, job: Job) -> None:
        task = asyncio.create_task(self._execute(job), name=f"job-{job.id}")
        self._in_flight.add(task)
        task.add_done_callback(self._in_flight.discard)

    # -- executing ------------------------------------------------------------------

    async def _execute(self, job: Job) -> None:
        started = time.monotonic()
        deadline = asyncio.timeout(job.timeout_seconds)
        try:
            async with deadline:
                result = await self._call_handler(job)
        except asyncio.CancelledError:
            # The worker is shutting down and the grace period ran out. Hand the job
            # back now instead of making it wait for the lease to expire.
            await self._fail(
                job, "interrupted: the worker shut down mid-job", AttemptOutcome.INTERRUPTED
            )
            raise
        except PermanentError as exc:
            await self._fail(job, _describe(exc), AttemptOutcome.FAILED, permanent=True)
        except Exception as exc:
            if isinstance(exc, TimeoutError) and deadline.expired():
                error = f"timed out after {job.timeout_seconds:g}s"
                await self._fail(job, error, AttemptOutcome.TIMED_OUT)
            else:
                logger.warning("handler_raised", extra=self._fields(job), exc_info=exc)
                await self._fail(job, _describe(exc), AttemptOutcome.FAILED)
        else:
            if await self._settle(job, lambda: self._queue.complete(job, result)):
                duration_ms = round((time.monotonic() - started) * 1000)
                logger.info(
                    "job_succeeded", extra={**self._fields(job), "duration_ms": duration_ms}
                )

    async def _call_handler(self, job: Job) -> Any:
        handler = self._registry.get(job.type)
        if handler is None:
            # The API rejects unknown types, so this worker is running older code than
            # the API. Retrying lets a newer worker pick the job up.
            raise LookupError(f"no handler registered for job type {job.type!r}")
        result = await handler(JobContext(job_id=job.id, attempt=job.attempt, payload=job.payload))
        json.dumps(result)  # a result that cannot be stored is a failed attempt
        return result

    async def _fail(
        self, job: Job, error: str, outcome: AttemptOutcome, *, permanent: bool = False
    ) -> None:
        """Record a failed attempt: schedule a retry, or dead-letter the job."""
        decision = decide_after_failure(job.attempt, job.retry, self._rng, permanent=permanent)
        fields = {**self._fields(job), "error": error, "outcome": outcome.value}
        if isinstance(decision, DeadLetter):
            reason = decision.reason
            if await self._settle(
                job, lambda: self._queue.dead_letter(job, error, reason, outcome)
            ):
                logger.error("job_dead_lettered", extra={**fields, "reason": reason.value})
        else:
            delay = decision.delay_seconds
            if await self._settle(job, lambda: self._queue.retry(job, error, delay, outcome)):
                logger.warning(
                    "job_retry_scheduled", extra={**fields, "retry_in_seconds": round(delay, 3)}
                )

    async def _settle(self, job: Job, write: Callable[[], Awaitable[bool]]) -> bool:
        """Record the outcome of an attempt. Returns whether it was accepted.

        The write is retried briefly if the database is unreachable. If it still fails,
        the lease expires and the reaper reschedules the job; that is the duplicate
        execution at-least-once delivery allows for.
        """
        for delay in (*SETTLE_RETRY_DELAYS_SECONDS, None):
            try:
                accepted = await write()
            except Exception:
                if delay is None:
                    logger.exception("settle_failed", extra=self._fields(job))
                    return False
                await asyncio.sleep(delay)
            else:
                if not accepted:
                    # The lease expired while the handler was still running, and the
                    # job now belongs to someone else. The store discarded this result.
                    logger.warning("stale_result_discarded", extra=self._fields(job))
                return accepted
        return False

    # -- shutting down --------------------------------------------------------------

    async def _finish_in_flight(self) -> None:
        if not self._in_flight:
            return
        logger.info(
            "worker_draining", extra={"worker_id": self.worker_id, "in_flight": self.in_flight}
        )
        _, unfinished = await asyncio.wait(
            self._in_flight, timeout=self._settings.worker_shutdown_grace_seconds
        )
        for task in unfinished:
            task.cancel()
        await asyncio.gather(*unfinished, return_exceptions=True)

    # -- background chores ----------------------------------------------------------

    def _chores(self) -> list[Coroutine[Any, Any, None]]:
        """Housekeeping that every worker shares, so none of it needs its own process
        or a leader election. Row locks keep two workers off the same row."""
        schedule: list[tuple[str, float, Callable[[], Awaitable[None]]]] = [
            ("reap_expired_leases", self._settings.worker_reap_interval_seconds, self._reap),
            (
                "enqueue_due_schedules",
                self._settings.worker_schedule_interval_seconds,
                self._enqueue_due_schedules,
            ),
            ("heartbeat", self._settings.worker_heartbeat_interval_seconds, self._heartbeat),
        ]
        return [
            run_periodically(name, interval, action, self._stop, self._rng)
            for name, interval, action in schedule
        ]

    async def _heartbeat(self) -> None:
        await self._queue.heartbeat(
            self.worker_id, self._settings.worker_concurrency, self.in_flight
        )

    async def _deregister(self) -> None:
        """Best effort: if this fails the row simply ages out."""
        try:
            await self._queue.remove_worker(self.worker_id)
        except Exception:
            logger.warning("deregister_failed", extra={"worker_id": self.worker_id}, exc_info=True)

    async def _enqueue_due_schedules(self) -> None:
        enqueued = await self._queue.enqueue_due_schedules(next_tick)
        if enqueued:
            logger.info(
                "scheduled_jobs_enqueued", extra={"worker_id": self.worker_id, "jobs": enqueued}
            )

    async def _reap(self) -> None:
        """Reschedule jobs whose worker died."""
        reaped = await self._queue.reap_expired(
            lambda job: decide_after_failure(job.attempt, job.retry, self._rng)
        )
        if reaped.retried or reaped.dead_lettered:
            logger.warning(
                "expired_leases_reaped",
                extra={
                    "worker_id": self.worker_id,
                    "retried": reaped.retried,
                    "dead_lettered": reaped.dead_lettered,
                },
            )

    def _fields(self, job: Job) -> dict[str, Any]:
        return {
            "worker_id": self.worker_id,
            "job_id": str(job.id),
            "job_type": job.type,
            "attempt": job.attempt,
        }


def _describe(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"[:MAX_ERROR_LENGTH]
