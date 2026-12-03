"""Request and response bodies of the HTTP API."""

from datetime import UTC, datetime
from typing import Any, Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from jobq.domain.cron import next_tick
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


class Backoff(BaseModel):
    """Delay between retries: `base_seconds` doubled per attempt, capped at `cap_seconds`."""

    model_config = ConfigDict(extra="forbid")

    base_seconds: float = Field(default=1.0, ge=0, le=3600)
    cap_seconds: float = Field(default=60.0, ge=0, le=86400)
    jitter: bool = Field(
        default=True, description="Randomize each delay between zero and the computed value."
    )

    @classmethod
    def from_policy(cls, policy: RetryPolicy) -> Self:
        return cls(
            base_seconds=policy.backoff_base_seconds,
            cap_seconds=policy.backoff_cap_seconds,
            jitter=policy.jitter,
        )


class JobSpec(BaseModel):
    """What to run and how to retry it. Shared by job submission and schedules."""

    model_config = ConfigDict(extra="forbid")

    type: str = Field(min_length=1, max_length=100, description="Name of a registered handler.")
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=0, le=9, description="Higher runs first.")
    max_retries: int = Field(default=3, ge=0, le=25, description="Retries after the first attempt.")
    timeout_seconds: float = Field(default=30.0, gt=0, le=3600, description="Per attempt.")
    backoff: Backoff = Field(default_factory=Backoff)

    def retry_policy(self) -> RetryPolicy:
        return RetryPolicy(
            max_retries=self.max_retries,
            backoff_base_seconds=self.backoff.base_seconds,
            backoff_cap_seconds=self.backoff.cap_seconds,
            jitter=self.backoff.jitter,
        )


_RETRY_DEFAULTS: dict[str, Any] = {
    "priority": 5,
    "max_retries": 3,
    "timeout_seconds": 30,
    "backoff": {"base_seconds": 1, "cap_seconds": 60, "jitter": True},
}

# Request bodies offered by the interactive docs at /docs. Each one is accepted as it
# stands (tests/integration/test_docs_examples.py posts every one of them).
SUBMIT_JOB_EXAMPLES: dict[str, dict[str, Any]] = {
    "echo": {
        "summary": "Succeeds at once",
        "value": {
            "type": "echo",
            "payload": {"message": "Hello from DigitalOcean"},
            **_RETRY_DEFAULTS,
        },
    },
    "retries": {
        "summary": "Fails twice, then succeeds on the third attempt",
        "value": {"type": "flaky", "payload": {"fail_times": 2}, **_RETRY_DEFAULTS},
    },
    "timeout": {
        "summary": "Times out, is retried once, then dead-lettered",
        "value": {
            "type": "sleep",
            "payload": {"seconds": 10},
            **_RETRY_DEFAULTS,
            "max_retries": 1,
            "timeout_seconds": 1,
        },
    },
    "permanent_failure": {
        "summary": "Fails for good: dead-lettered without retries",
        "value": {"type": "fail", "payload": {"permanent": True}, **_RETRY_DEFAULTS},
    },
    "slow": {
        "summary": "Runs for 20 seconds (try cancelling it while it runs)",
        "value": {"type": "sleep", "payload": {"seconds": 20}, **_RETRY_DEFAULTS},
    },
    "delayed": {
        "summary": "Runs no earlier than run_at (already past here, so it runs at once)",
        "value": {
            "type": "echo",
            "payload": {"message": "delayed hello"},
            **_RETRY_DEFAULTS,
            "run_at": "2026-01-01T00:00:00Z",
        },
    },
}

CREATE_SCHEDULE_EXAMPLE: dict[str, Any] = {
    "name": "hello-every-minute",
    "cron": "* * * * *",
    "type": "echo",
    "payload": {"message": "scheduled hello"},
    **_RETRY_DEFAULTS,
}


class SubmitJobRequest(JobSpec):
    model_config = ConfigDict(
        json_schema_extra={"examples": [SUBMIT_JOB_EXAMPLES["echo"]["value"]]}
    )

    run_at: AwareDatetime | None = Field(
        default=None, description="Run no earlier than this time. Must include a UTC offset."
    )

    def to_new_job(self, idempotency_key: str | None) -> NewJob:
        return NewJob(
            type=self.type,
            payload=self.payload,
            priority=self.priority,
            timeout_seconds=self.timeout_seconds,
            retry=self.retry_policy(),
            run_at=self.run_at,
            idempotency_key=idempotency_key,
        )


class JobResponse(BaseModel):
    id: UUID
    type: str
    status: JobStatus
    attempt: int = Field(description="Number of times the job has been started.")
    last_error: str | None
    result: Any
    payload: dict[str, Any]
    priority: int
    max_retries: int
    timeout_seconds: float
    backoff: Backoff
    scheduled_for: datetime = Field(description="When the job was first meant to run.")
    run_at: datetime = Field(description="Earliest time of the next attempt.")
    created_at: datetime
    updated_at: datetime
    finished_at: datetime | None
    schedule_id: UUID | None

    @classmethod
    def from_job(cls, job: Job) -> Self:
        return cls(
            id=job.id,
            type=job.type,
            status=job.status,
            attempt=job.attempt,
            last_error=job.last_error,
            result=job.result,
            payload=job.payload,
            priority=job.priority,
            max_retries=job.retry.max_retries,
            timeout_seconds=job.timeout_seconds,
            backoff=Backoff.from_policy(job.retry),
            scheduled_for=job.scheduled_for,
            run_at=job.run_at,
            created_at=job.created_at,
            updated_at=job.updated_at,
            finished_at=job.finished_at,
            schedule_id=job.schedule_id,
        )


class QueueDepthResponse(BaseModel):
    ready: int = Field(description="Jobs a worker could start right now.")
    scheduled: int = Field(description="Jobs waiting for their run time or a retry backoff.")
    running: int
    pending: int = Field(description="ready + scheduled: accepted and not yet started.")
    dead_lettered: int = Field(description="Jobs in the dead-letter store, not requeued.")
    oldest_ready_age_seconds: float = Field(
        description="How long the oldest ready job has waited. Grows when workers fall behind."
    )
    paused: bool

    @classmethod
    def from_depth(cls, depth: QueueDepth) -> Self:
        return cls(
            ready=depth.ready,
            scheduled=depth.scheduled,
            running=depth.running,
            pending=depth.pending,
            dead_lettered=depth.dead_lettered,
            oldest_ready_age_seconds=round(depth.oldest_ready_age_seconds, 3),
            paused=depth.paused,
        )


class DrainResponse(BaseModel):
    cancelled: int = Field(description="Number of waiting jobs that were cancelled.")


class PauseResponse(BaseModel):
    paused: bool


class DeadLetterResponse(BaseModel):
    id: int = Field(description="Entry id. Pass the last one received as `before` to page.")
    reason: DeadLetterReason
    error: str
    attempts: int
    dead_lettered_at: datetime
    job: JobResponse

    @classmethod
    def from_entry(cls, entry: DeadLetterEntry) -> Self:
        return cls(
            id=entry.id,
            reason=entry.reason,
            error=entry.error,
            attempts=entry.attempts,
            dead_lettered_at=entry.dead_lettered_at,
            job=JobResponse.from_job(entry.job),
        )


class DeadLetterListResponse(BaseModel):
    items: list[DeadLetterResponse]
    next_before: int | None = Field(
        description="Pass as `before` to fetch the next page. Null on the last page."
    )


class CreateScheduleRequest(JobSpec):
    """A recurring job. Each time `cron` ticks, one job is enqueued from this template."""

    model_config = ConfigDict(json_schema_extra={"examples": [CREATE_SCHEDULE_EXAMPLE]})

    name: str = Field(min_length=1, max_length=100, description="Unique name of the schedule.")
    cron: str = Field(
        max_length=200,
        description="Five-field cron expression, evaluated in UTC.",
        examples=["*/5 * * * *"],
    )

    @field_validator("cron")
    @classmethod
    def _cron_is_valid(cls, value: str) -> str:
        next_tick(value, datetime.now(UTC))  # raises a ValueError that explains what is wrong
        return value

    def to_new_schedule(self) -> NewSchedule:
        return NewSchedule(
            name=self.name,
            cron=self.cron,
            type=self.type,
            payload=self.payload,
            priority=self.priority,
            timeout_seconds=self.timeout_seconds,
            retry=self.retry_policy(),
        )


class UpdateScheduleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool


class ScheduleResponse(BaseModel):
    id: UUID
    name: str
    cron: str
    enabled: bool
    next_run_at: datetime = Field(description="The next tick, if the schedule is enabled.")
    last_enqueued_at: datetime | None
    created_at: datetime
    type: str
    payload: dict[str, Any]
    priority: int
    max_retries: int
    timeout_seconds: float
    backoff: Backoff

    @classmethod
    def from_schedule(cls, schedule: Schedule) -> Self:
        return cls(
            id=schedule.id,
            name=schedule.name,
            cron=schedule.cron,
            enabled=schedule.enabled,
            next_run_at=schedule.next_run_at,
            last_enqueued_at=schedule.last_enqueued_at,
            created_at=schedule.created_at,
            type=schedule.type,
            payload=schedule.payload,
            priority=schedule.priority,
            max_retries=schedule.retry.max_retries,
            timeout_seconds=schedule.timeout_seconds,
            backoff=Backoff.from_policy(schedule.retry),
        )


class PercentilesResponse(BaseModel):
    p50: float
    p95: float


class WorkersResponse(BaseModel):
    count: int = Field(description="Workers that sent a heartbeat recently.")
    slots: int = Field(description="Jobs those workers can run at once.")
    utilization: float = Field(description="Share of slots running a job, from 0 to 1.")


class QueueStatsResponse(BaseModel):
    window_seconds: float = Field(description="Period the activity figures below cover.")
    depth: QueueDepthResponse
    workers: WorkersResponse
    attempts: dict[AttemptOutcome, int] = Field(description="Attempts ended, by outcome.")
    stale_settles: int = Field(
        description="Results rejected because the lease was lost: duplicate executions."
    )
    jobs_succeeded: int
    jobs_dead_lettered: int
    dead_letter_ratio: float = Field(description="dead-lettered / (succeeded + dead-lettered)")
    latency_seconds: PercentilesResponse | None = Field(
        description="From when a job was due until it succeeded. Null if none finished."
    )
    queue_wait_seconds: PercentilesResponse | None = Field(
        description="How long an attempt waited for a worker."
    )
    run_seconds: PercentilesResponse | None = Field(
        description="How long an attempt spent in its handler."
    )

    @classmethod
    def from_stats(cls, stats: QueueStats) -> Self:
        def seconds(percentiles: Percentiles | None) -> PercentilesResponse | None:
            if percentiles is None:
                return None
            return PercentilesResponse(p50=round(percentiles.p50, 4), p95=round(percentiles.p95, 4))

        return cls(
            window_seconds=stats.window_seconds,
            depth=QueueDepthResponse.from_depth(stats.depth),
            workers=WorkersResponse(
                count=stats.workers,
                slots=stats.worker_slots,
                utilization=round(stats.worker_utilization, 4),
            ),
            attempts=stats.attempts,
            stale_settles=stats.stale_settles,
            jobs_succeeded=stats.jobs_succeeded,
            jobs_dead_lettered=stats.jobs_dead_lettered,
            dead_letter_ratio=round(stats.dead_letter_ratio, 4),
            latency_seconds=seconds(stats.latency),
            queue_wait_seconds=seconds(stats.queue_wait),
            run_seconds=seconds(stats.run_time),
        )
