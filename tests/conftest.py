"""Shared fixtures. Integration tests run against a real Postgres, never a fake."""

import asyncio
import os
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import psycopg
import pytest
from fastapi import FastAPI
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row
from pydantic import SecretStr

from jobq.api.app import create_app
from jobq.config import Settings
from jobq.handlers.registry import HandlerRegistry, load_registry
from jobq.store.migrate import apply_migrations, load_migrations
from jobq.store.postgres import PostgresJobStore

MIGRATIONS_DIR = Path(__file__).parent.parent / "migrations"
API_KEY = "test-api-key"


def _create_database_if_missing(url: str) -> None:
    name = conninfo_to_dict(url)["dbname"]
    with psycopg.connect(make_conninfo(url, dbname="postgres"), autocommit=True) as conn:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone()
        if not exists:
            conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(str(name))))


@pytest.fixture(scope="session")
def database_url() -> str:
    """A freshly migrated database, built once per test session."""
    url = os.environ.get("JOBQ_TEST_DATABASE_URL")
    if not url:
        if os.environ.get("CI"):
            pytest.fail("JOBQ_TEST_DATABASE_URL must be set in CI")
        pytest.skip("JOBQ_TEST_DATABASE_URL is not set; run the suite with `make test`")
    _create_database_if_missing(url)
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("DROP SCHEMA public CASCADE")
        conn.execute("CREATE SCHEMA public")
    asyncio.run(apply_migrations(url, load_migrations(MIGRATIONS_DIR)))
    return url


class Database:
    """Direct SQL access for arranging and asserting state the store does not expose."""

    def __init__(self, url: str) -> None:
        self._url = url

    def query(self, statement: str, *params: Any) -> list[dict[str, Any]]:
        with psycopg.connect(self._url, autocommit=True, row_factory=dict_row) as conn:
            cur = conn.execute(statement.encode(), params or None)
            return cur.fetchall() if cur.description else []

    def reset(self) -> None:
        self.query(
            "TRUNCATE jobs, job_attempts, dead_letters, schedules, workers RESTART IDENTITY CASCADE"
        )
        self.query("UPDATE queue_control SET paused = false")


@pytest.fixture
def db(database_url: str) -> Database:
    """An empty database: every test starts from a clean slate."""
    database = Database(database_url)
    database.reset()
    return database


@pytest.fixture
async def store(database_url: str, db: Database) -> AsyncIterator[PostgresJobStore]:
    job_store = PostgresJobStore.from_url(database_url, pool_size=10, acquire_timeout_seconds=5)
    await job_store.open(wait=True)
    yield job_store
    await job_store.close()


@pytest.fixture
def registry() -> HandlerRegistry:
    return load_registry(["jobq.handlers.builtin"])


@pytest.fixture
def settings(database_url: str) -> Settings:
    # Caching is off so that a test sees its own writes; test_spike_controls turns it on.
    return Settings(
        database_url=database_url,
        api_key=SecretStr(API_KEY),
        max_body_bytes=4096,
        depth_cache_seconds=0,
        stats_cache_seconds=0,
    )


@pytest.fixture
def app(settings: Settings, store: PostgresJobStore, registry: HandlerRegistry) -> FastAPI:
    # The store fixture is already open, and the test transport does not run the app's
    # lifespan, so the pool is opened and closed exactly once, by the fixture.
    return create_app(settings, store, registry)


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """An HTTP client that talks to the app in-process and sends the API key."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://jobq.test", headers={"X-API-Key": API_KEY}
    ) as http:
        yield http
