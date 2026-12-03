"""FastAPI dependencies: shared objects held on the app, and API-key authentication."""

import hmac
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import APIKeyHeader

from jobq.config import Settings
from jobq.handlers.registry import HandlerRegistry
from jobq.store.postgres import PostgresJobStore


def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_store(request: Request) -> PostgresJobStore:
    store: PostgresJobStore = request.app.state.store
    return store


def get_registry(request: Request) -> HandlerRegistry:
    registry: HandlerRegistry = request.app.state.registry
    return registry


SettingsDep = Annotated[Settings, Depends(get_settings)]
StoreDep = Annotated[PostgresJobStore, Depends(get_store)]
RegistryDep = Annotated[HandlerRegistry, Depends(get_registry)]

_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


async def require_api_key(
    settings: SettingsDep, presented: Annotated[str | None, Depends(_api_key_header)]
) -> None:
    """Reject the request unless it carries the configured API key."""
    expected = settings.api_key
    if (
        expected is None
        or presented is None
        # Constant-time comparison, so response timing does not leak the key.
        or not hmac.compare_digest(presented.encode(), expected.get_secret_value().encode())
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing or invalid API key",
            headers={"WWW-Authenticate": "ApiKey"},
        )
