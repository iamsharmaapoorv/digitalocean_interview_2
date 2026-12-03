"""Turns database trouble into an honest 503 instead of a 500."""

import logging

import psycopg
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

logger = logging.getLogger(__name__)


def install_error_handlers(app: FastAPI, retry_after_seconds: int) -> None:
    @app.exception_handler(psycopg.OperationalError)
    async def database_unavailable(request: Request, exc: psycopg.OperationalError) -> JSONResponse:
        """The pool had no free connection in time, too many requests were already
        waiting for one, or Postgres is unreachable. Nothing was written, so the
        caller can safely retry."""
        logger.warning(
            "database_unavailable",
            extra={"path": request.url.path, "error": f"{type(exc).__name__}: {exc}"},
        )
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={"detail": "the database is busy or unreachable; retry shortly"},
            headers={"Retry-After": str(retry_after_seconds)},
        )
