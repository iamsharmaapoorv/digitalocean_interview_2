"""Operator view and controls of the queue as a whole."""

import logging
from typing import Annotated

from fastapi import APIRouter, Depends, Query

from jobq.api.deps import StoreDep, require_api_key
from jobq.api.schemas import DrainResponse, PauseResponse, QueueDepthResponse

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/queue", tags=["queue"], dependencies=[Depends(require_api_key)])


@router.get("/depth", response_model=QueueDepthResponse)
async def queue_depth(store: StoreDep) -> QueueDepthResponse:
    """How much work is waiting, running and dead-lettered."""
    return QueueDepthResponse.from_depth(await store.depth())


@router.post("/drain", response_model=DrainResponse)
async def drain_queue(
    store: StoreDep,
    job_type: Annotated[
        str | None, Query(alias="type", description="Only cancel jobs of this type.")
    ] = None,
) -> DrainResponse:
    """Cancel every job that has not started. Running jobs are left to finish."""
    cancelled = await store.drain(job_type)
    logger.warning("queue_drained", extra={"cancelled": cancelled, "job_type": job_type})
    return DrainResponse(cancelled=cancelled)


@router.post("/pause", response_model=PauseResponse)
async def pause_queue(store: StoreDep) -> PauseResponse:
    """Stop workers from starting jobs. Submissions are still accepted and queue up."""
    await store.set_paused(True)
    logger.warning("queue_paused")
    return PauseResponse(paused=True)


@router.post("/resume", response_model=PauseResponse)
async def resume_queue(store: StoreDep) -> PauseResponse:
    await store.set_paused(False)
    logger.warning("queue_resumed")
    return PauseResponse(paused=False)
