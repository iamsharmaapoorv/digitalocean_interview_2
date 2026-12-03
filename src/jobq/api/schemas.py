"""Request and response bodies of the HTTP API."""

from datetime import datetime
from typing import Any, Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from jobq.domain.models import Job, JobStatus, NewJob, RetryPolicy


class Backoff(BaseModel):
    """Delay between retries: `base_seconds` doubled per attempt, capped at `cap_seconds`."""

    model_config = ConfigDict(extra="forbid")

    base_seconds: float = Field(default=1.0, ge=0, le=3600)
    cap_seconds: float = Field(default=60.0, ge=0, le=86400)
    jitter: bool = Field(
        default=True, description="Randomize each delay between zero and the computed value."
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


class SubmitJobRequest(JobSpec):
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
            backoff=Backoff(
                base_seconds=job.retry.backoff_base_seconds,
                cap_seconds=job.retry.backoff_cap_seconds,
                jitter=job.retry.jitter,
            ),
            scheduled_for=job.scheduled_for,
            run_at=job.run_at,
            created_at=job.created_at,
            updated_at=job.updated_at,
            finished_at=job.finished_at,
            schedule_id=job.schedule_id,
        )
