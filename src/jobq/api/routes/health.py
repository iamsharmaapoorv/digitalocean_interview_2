"""Health endpoints for the platform. They are unauthenticated and reveal no job data."""

import asyncio
import logging

from fastapi import APIRouter, HTTPException, Response, status

from jobq.api.deps import DepthDep, SettingsDep, StoreDep

logger = logging.getLogger(__name__)
router = APIRouter(tags=["health"])

READINESS_TIMEOUT_SECONDS = 2.0


@router.get("/healthz")
async def liveness() -> dict[str, str]:
    """The process is up and its event loop is responsive. Touches nothing else, so a
    database outage does not make the platform restart healthy API containers."""
    return {"status": "ok"}


@router.get("/readyz")
async def readiness(store: StoreDep) -> dict[str, str]:
    """The API can reach Postgres, so it can accept traffic."""
    try:
        async with asyncio.timeout(READINESS_TIMEOUT_SECONDS):
            await store.ping()
    except Exception as exc:
        logger.warning("readiness_failed", extra={"error": repr(exc)})
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="database unavailable"
        ) from exc
    return {"status": "ready"}


@router.get("/healthz/backlog")
async def backlog(depth: DepthDep, settings: SettingsDep, response: Response) -> dict[str, object]:
    """Are the workers keeping up?

    Answers 503 when the oldest ready job has waited longer than
    JOBQ_BACKLOG_MAX_AGE_SECONDS. Meant for an external uptime check, which turns
    "jobs are piling up" into an alert without any metrics stack. It is not wired to
    the platform's health checks: restarting API containers would not shorten a backlog.
    """
    age = round(depth.oldest_ready_age_seconds, 1)
    if age > settings.backlog_max_age_seconds:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "backlogged", "oldest_ready_age_seconds": age}
    return {"status": "ok", "oldest_ready_age_seconds": age}
