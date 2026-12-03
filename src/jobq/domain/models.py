"""The job model shared by the API, the worker and the store."""

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID


class JobStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    # The last attempt failed and a retry is scheduled. Not terminal.
    FAILED = "failed"
    # Retries are exhausted or the failure was permanent. Terminal.
    DEAD_LETTERED = "dead_lettered"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        return self in _TERMINAL

    @property
    def is_pending(self) -> bool:
        """Waiting for a worker, either for the first time or for a retry."""
        return self in _PENDING


_TERMINAL = frozenset({JobStatus.SUCCEEDED, JobStatus.DEAD_LETTERED, JobStatus.CANCELLED})
_PENDING = frozenset({JobStatus.QUEUED, JobStatus.FAILED})


class AttemptOutcome(StrEnum):
    """How a single execution attempt ended."""

    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    # The worker was shut down while the handler was running.
    INTERRUPTED = "interrupted"
    # The worker never reported back and the reaper took the job away.
    LEASE_EXPIRED = "lease_expired"


class DeadLetterReason(StrEnum):
    RETRIES_EXHAUSTED = "retries_exhausted"
    PERMANENT_ERROR = "permanent_error"


@dataclass(frozen=True)
class RetryPolicy:
    """How a job is retried: `max_retries` retries after the first attempt, spaced by
    capped exponential backoff, optionally with full jitter."""

    max_retries: int = 3
    backoff_base_seconds: float = 1.0
    backoff_cap_seconds: float = 60.0
    jitter: bool = True


@dataclass(frozen=True)
class NewJob:
    """A job as submitted, before the store assigns an id and a status."""

    type: str
    payload: dict[str, Any] = field(default_factory=dict)
    priority: int = 5
    timeout_seconds: float = 30.0
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    # Run no earlier than this. None means as soon as possible.
    run_at: datetime | None = None
    idempotency_key: str | None = None


@dataclass(frozen=True)
class Job:
    id: UUID
    type: str
    payload: dict[str, Any]
    status: JobStatus
    priority: int
    timeout_seconds: float
    retry: RetryPolicy
    attempt: int
    scheduled_for: datetime
    run_at: datetime
    locked_by: str | None
    lease_expires_at: datetime | None
    last_error: str | None
    result: Any
    idempotency_key: str | None
    schedule_id: UUID | None
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None


@dataclass(frozen=True)
class NewSchedule:
    """A recurring job: every time `cron` ticks, one job is enqueued from this template."""

    name: str
    cron: str
    type: str
    payload: dict[str, Any] = field(default_factory=dict)
    priority: int = 5
    timeout_seconds: float = 30.0
    retry: RetryPolicy = field(default_factory=RetryPolicy)


@dataclass(frozen=True)
class Schedule:
    id: UUID
    name: str
    cron: str
    type: str
    payload: dict[str, Any]
    priority: int
    timeout_seconds: float
    retry: RetryPolicy
    enabled: bool
    next_run_at: datetime
    last_enqueued_at: datetime | None
    created_at: datetime


@dataclass(frozen=True)
class QueueDepth:
    """A snapshot of the work the queue is holding."""

    # Could be claimed right now.
    ready: int
    # Waiting for a time: a delayed job, or the backoff before a retry.
    scheduled: int
    running: int
    # In the dead-letter store, not yet requeued.
    dead_lettered: int
    # How long the oldest ready job has been waiting. Zero when nothing is ready.
    oldest_ready_age_seconds: float
    paused: bool

    @property
    def pending(self) -> int:
        """Everything accepted and not yet started."""
        return self.ready + self.scheduled


@dataclass(frozen=True)
class DeadLetterEntry:
    """An entry in the dead-letter store, with the job it belongs to."""

    id: int
    job: Job
    reason: DeadLetterReason
    error: str
    attempts: int
    dead_lettered_at: datetime
