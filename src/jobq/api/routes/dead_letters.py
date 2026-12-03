"""The dead-letter store: jobs that failed for good, kept for inspection and replay."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status

from jobq.api.deps import StoreDep, require_api_key
from jobq.api.schemas import DeadLetterListResponse, DeadLetterResponse, JobResponse

router = APIRouter(
    prefix="/v1/dead-letters", tags=["dead letters"], dependencies=[Depends(require_api_key)]
)


@router.get("", response_model=DeadLetterListResponse)
async def list_dead_letters(
    store: StoreDep,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    before: Annotated[int | None, Query(ge=1)] = None,
) -> DeadLetterListResponse:
    """Dead-lettered jobs that have not been requeued, newest first."""
    entries = await store.list_dead_letters(limit=limit, before=before)
    return DeadLetterListResponse(
        items=[DeadLetterResponse.from_entry(entry) for entry in entries],
        next_before=entries[-1].id if len(entries) == limit else None,
    )


@router.post("/{job_id}/requeue", response_model=JobResponse)
async def requeue_dead_letter(job_id: UUID, store: StoreDep) -> JobResponse:
    """Put a dead-lettered job back on the queue with a fresh set of attempts."""
    job = await store.requeue_dead_letter(job_id)
    if job is not None:
        return JobResponse.from_job(job)
    existing = await store.get(job_id)
    if existing is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="job not found")
    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail=f"job is {existing.status.value}, not dead_lettered",
    )
