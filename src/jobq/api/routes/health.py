"""Health endpoints for the platform. They are unauthenticated and reveal no job data."""

import asyncio
import logging

from fastapi import APIRouter, HTTPException, status

from jobq.api.deps import StoreDep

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
