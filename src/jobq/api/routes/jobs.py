"""Job submission, status and cancellation."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Header, HTTPException, Response, status

from jobq.api.deps import DepthDep, RegistryDep, SettingsDep, StoreDep, require_api_key
from jobq.api.schemas import SUBMIT_JOB_EXAMPLES, JobResponse, SubmitJobRequest
from jobq.domain.models import JobStatus

router = APIRouter(prefix="/v1/jobs", tags=["jobs"], dependencies=[Depends(require_api_key)])

IDEMPOTENT_REPLAY_HEADER = "Idempotent-Replayed"


@router.post("", status_code=status.HTTP_202_ACCEPTED, response_model=JobResponse)
async def submit_job(
    # The docs page offers these as a drop-down; the first is the default body.
    body: Annotated[SubmitJobRequest, Body(openapi_examples=SUBMIT_JOB_EXAMPLES)],
    response: Response,
    store: StoreDep,
    registry: RegistryDep,
    settings: SettingsDep,
    depth: DepthDep,
    idempotency_key: Annotated[str | None, Header(min_length=1, max_length=255)] = None,
) -> JobResponse:
    """Accept a job and return immediately.

    The job is committed to Postgres before this responds, so a 202 means the job will
    not be lost. Execution happens later, on a worker. Send an `Idempotency-Key` header
    to make a retried submit return the original job instead of creating a second one.

    Answers 429 with `Retry-After` while the queue holds JOBQ_MAX_PENDING jobs or more.
    """
    if body.type not in registry:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"unknown job type {body.type!r}; known types: {registry.types()}",
        )
    if settings.max_pending and depth.pending >= settings.max_pending:
        # Load shedding. Saying no early keeps the backlog, and so the wait of every
        # job already accepted, bounded. The depth is cached, so this costs no query.
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=f"the queue is full ({depth.pending} jobs pending); retry later",
            headers={"Retry-After": str(settings.retry_after_seconds)},
        )
    job, created = await store.enqueue(body.to_new_job(idempotency_key))
    response.headers["Location"] = f"/v1/jobs/{job.id}"
    if not created:
        response.headers[IDEMPOTENT_REPLAY_HEADER] = "true"
    return JobResponse.from_job(job)


@router.get("/{job_id}", response_model=JobResponse)
async def get_job(job_id: UUID, store: StoreDep) -> JobResponse:
    """Current state, attempt count, last error and result of a job."""
    job = await store.get(job_id)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found")
    return JobResponse.from_job(job)


@router.post("/{job_id}/cancel", response_model=JobResponse)
async def cancel_job(job_id: UUID, store: StoreDep) -> JobResponse:
    """Cancel a job that has not started, or is waiting for a retry.

    A running job cannot be cancelled, because the worker executing it would not notice.
    Cancelling an already cancelled job succeeds, so the call is safe to repeat.
    """
    cancelled = await store.cancel(job_id)
    if cancelled is not None:
        return JobResponse.from_job(cancelled)
    job = await store.get(job_id)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found")
    if job.status is JobStatus.CANCELLED:
        return JobResponse.from_job(job)
    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail=f"job is {job.status.value} and can no longer be cancelled",
    )
