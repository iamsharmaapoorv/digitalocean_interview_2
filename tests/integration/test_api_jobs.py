"""Job submission, status and cancellation over HTTP, against a real Postgres."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI
from pydantic import SecretStr

from jobq.api.app import create_app
from jobq.config import Settings
from jobq.domain.models import AttemptOutcome, DeadLetterReason
from jobq.handlers.registry import HandlerRegistry
from jobq.store.postgres import PostgresJobStore
from tests.conftest import Database

ECHO = {"type": "echo", "payload": {"hello": "world"}}


async def submit(client: httpx.AsyncClient, **overrides: Any) -> dict[str, Any]:
    response = await client.post("/v1/jobs", json={**ECHO, **overrides})
    assert response.status_code == 202, response.text
    body: dict[str, Any] = response.json()
    return body


# -- submit ---------------------------------------------------------------------------


async def test_submit_returns_202_with_an_id_and_persists_the_job(
    client: httpx.AsyncClient, db: Database
) -> None:
    response = await client.post("/v1/jobs", json=ECHO)

    assert response.status_code == 202
    body = response.json()
    assert response.headers["location"] == f"/v1/jobs/{body['id']}"
    assert body["status"] == "queued"
    assert body["attempt"] == 0
    assert body["result"] is None
    assert body["last_error"] is None
    rows = db.query("SELECT id::text, status, payload FROM jobs")
    assert rows == [{"id": body["id"], "status": "queued", "payload": {"hello": "world"}}]


async def test_submit_applies_defaults(client: httpx.AsyncClient) -> None:
    response = await client.post("/v1/jobs", json={"type": "echo"})

    assert response.status_code == 202
    body = response.json()
    assert body["payload"] == {}
    assert body["priority"] == 5
    assert body["max_retries"] == 3
    assert body["timeout_seconds"] == 30.0
    assert body["backoff"] == {"base_seconds": 1.0, "cap_seconds": 60.0, "jitter": True}
    assert body["run_at"] == body["scheduled_for"]


async def test_submit_stores_the_requested_execution_settings(client: httpx.AsyncClient) -> None:
    body = await submit(
        client,
        priority=9,
        max_retries=7,
        timeout_seconds=2.5,
        backoff={"base_seconds": 0.5, "cap_seconds": 10, "jitter": False},
    )

    assert body["priority"] == 9
    assert body["max_retries"] == 7
    assert body["timeout_seconds"] == 2.5
    assert body["backoff"] == {"base_seconds": 0.5, "cap_seconds": 10.0, "jitter": False}


async def test_submit_with_run_at_delays_the_job(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    run_at = datetime.now(UTC) + timedelta(hours=1)

    body = await submit(client, run_at=run_at.isoformat())

    assert datetime.fromisoformat(body["run_at"]) == run_at
    assert datetime.fromisoformat(body["scheduled_for"]) == run_at
    assert await store.claim("worker-1", limit=10, lease_grace_seconds=5) == []


@pytest.mark.parametrize(
    "overrides",
    [
        {"type": ""},
        {"type": "no-such-handler"},
        {"payload": "not an object"},
        {"priority": 10},
        {"priority": -1},
        {"max_retries": -1},
        {"max_retries": 26},
        {"timeout_seconds": 0},
        {"timeout_seconds": 3601},
        {"backoff": {"base_seconds": -1}},
        {"backoff": {"unknown": 1}},
        {"run_at": "2030-01-01T00:00:00"},  # no UTC offset
        {"run_at": "tomorrow"},
        {"unknown_field": 1},
    ],
    ids=lambda overrides: next(iter(overrides)) + "=" + str(next(iter(overrides.values()))),
)
async def test_submit_rejects_invalid_input(
    client: httpx.AsyncClient, db: Database, overrides: dict[str, Any]
) -> None:
    response = await client.post("/v1/jobs", json={**ECHO, **overrides})

    assert response.status_code == 422
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 0}]


async def test_submit_rejects_an_unknown_type_and_names_the_known_ones(
    client: httpx.AsyncClient,
) -> None:
    response = await client.post("/v1/jobs", json={"type": "no-such-handler"})

    assert response.status_code == 422
    assert "no-such-handler" in response.json()["detail"]
    assert "echo" in response.json()["detail"]


async def test_submit_rejects_malformed_json(client: httpx.AsyncClient) -> None:
    response = await client.post(
        "/v1/jobs", content=b"{not json", headers={"Content-Type": "application/json"}
    )

    assert response.status_code == 422


# -- authentication -------------------------------------------------------------------


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "wrong"}, {"X-API-Key": ""}])
async def test_job_endpoints_require_the_api_key(
    app: FastAPI, db: Database, headers: dict[str, str]
) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://jobq.test") as anonymous:
        responses = [
            await anonymous.post("/v1/jobs", json=ECHO, headers=headers),
            await anonymous.get(f"/v1/jobs/{uuid4()}", headers=headers),
            await anonymous.post(f"/v1/jobs/{uuid4()}/cancel", headers=headers),
        ]

    assert [response.status_code for response in responses] == [401, 401, 401]
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 0}]


def test_the_api_refuses_to_start_without_an_api_key(
    database_url: str, store: PostgresJobStore, registry: HandlerRegistry
) -> None:
    with pytest.raises(ValueError, match="JOBQ_API_KEY"):
        create_app(Settings(database_url=database_url, api_key=None), store, registry)


# -- idempotency ----------------------------------------------------------------------


async def test_resubmitting_with_the_same_idempotency_key_returns_the_original_job(
    client: httpx.AsyncClient, db: Database
) -> None:
    headers = {"Idempotency-Key": "order-42"}

    first = await client.post("/v1/jobs", json=ECHO, headers=headers)
    second = await client.post("/v1/jobs", json=ECHO, headers=headers)

    assert first.status_code == second.status_code == 202
    assert first.json()["id"] == second.json()["id"]
    assert "idempotent-replayed" not in first.headers
    assert second.headers["idempotent-replayed"] == "true"
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 1}]


async def test_concurrent_submits_with_one_idempotency_key_create_one_job(
    client: httpx.AsyncClient, db: Database
) -> None:
    headers = {"Idempotency-Key": "order-42"}

    responses = await asyncio.gather(
        *(client.post("/v1/jobs", json=ECHO, headers=headers) for _ in range(10))
    )

    assert {response.status_code for response in responses} == {202}
    assert len({response.json()["id"] for response in responses}) == 1
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 1}]


async def test_different_idempotency_keys_create_different_jobs(
    client: httpx.AsyncClient,
) -> None:
    first = await client.post("/v1/jobs", json=ECHO, headers={"Idempotency-Key": "a"})
    second = await client.post("/v1/jobs", json=ECHO, headers={"Idempotency-Key": "b"})

    assert first.json()["id"] != second.json()["id"]


async def test_an_overlong_idempotency_key_is_rejected(client: httpx.AsyncClient) -> None:
    response = await client.post("/v1/jobs", json=ECHO, headers={"Idempotency-Key": "k" * 256})

    assert response.status_code == 422


# -- payload size ---------------------------------------------------------------------


async def test_a_body_over_the_limit_is_rejected(
    client: httpx.AsyncClient, settings: Settings, db: Database
) -> None:
    oversized = {"type": "echo", "payload": {"blob": "x" * settings.max_body_bytes}}

    response = await client.post("/v1/jobs", json=oversized)

    assert response.status_code == 413
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 0}]


async def test_a_streamed_body_over_the_limit_is_rejected(
    client: httpx.AsyncClient, settings: Settings, db: Database
) -> None:
    """Without a Content-Length header the limit must be enforced while reading."""

    async def chunks() -> AsyncIterator[bytes]:
        yield b'{"type": "echo", "payload": {"blob": "'
        for _ in range(settings.max_body_bytes // 1024 + 1):
            yield b"x" * 1024
        yield b'"}}'

    response = await client.post(
        "/v1/jobs", content=chunks(), headers={"Content-Type": "application/json"}
    )

    assert "content-length" not in response.request.headers
    assert response.status_code == 413
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 0}]


async def test_a_body_just_under_the_limit_is_accepted(
    client: httpx.AsyncClient, settings: Settings
) -> None:
    blob = "x" * (settings.max_body_bytes - 100)

    body = await submit(client, payload={"blob": blob})

    assert body["payload"] == {"blob": blob}


# -- status ---------------------------------------------------------------------------


async def test_get_returns_404_for_an_unknown_job(client: httpx.AsyncClient) -> None:
    response = await client.get(f"/v1/jobs/{uuid4()}")

    assert response.status_code == 404


async def test_get_rejects_a_malformed_id(client: httpx.AsyncClient) -> None:
    response = await client.get("/v1/jobs/not-a-uuid")

    assert response.status_code == 422


async def test_get_reports_a_running_job(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    submitted = await submit(client)
    await store.claim("worker-1", limit=1, lease_grace_seconds=5)

    body = (await client.get(f"/v1/jobs/{submitted['id']}")).json()

    assert body["status"] == "running"
    assert body["attempt"] == 1
    assert body["finished_at"] is None


async def test_get_reports_the_result_of_a_succeeded_job(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    submitted = await submit(client)
    [job] = await store.claim("worker-1", limit=1, lease_grace_seconds=5)
    await store.complete(job, {"answer": 42})

    body = (await client.get(f"/v1/jobs/{submitted['id']}")).json()

    assert body["status"] == "succeeded"
    assert body["attempt"] == 1
    assert body["result"] == {"answer": 42}
    assert body["last_error"] is None
    assert body["finished_at"] is not None


async def test_get_reports_the_last_error_of_a_job_waiting_for_a_retry(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    submitted = await submit(client)
    [job] = await store.claim("worker-1", limit=1, lease_grace_seconds=5)
    await store.retry(job, "boom", delay_seconds=60, outcome=AttemptOutcome.FAILED)

    body = (await client.get(f"/v1/jobs/{submitted['id']}")).json()

    assert body["status"] == "failed"
    assert body["attempt"] == 1
    assert body["last_error"] == "boom"
    assert body["finished_at"] is None
    assert datetime.fromisoformat(body["run_at"]) > datetime.fromisoformat(body["scheduled_for"])


async def test_get_reports_a_dead_lettered_job(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    submitted = await submit(client, max_retries=0)
    [job] = await store.claim("worker-1", limit=1, lease_grace_seconds=5)
    await store.dead_letter(
        job, "boom", DeadLetterReason.RETRIES_EXHAUSTED, outcome=AttemptOutcome.FAILED
    )

    body = (await client.get(f"/v1/jobs/{submitted['id']}")).json()

    assert body["status"] == "dead_lettered"
    assert body["last_error"] == "boom"
    assert body["finished_at"] is not None


# -- cancel ---------------------------------------------------------------------------


async def test_cancel_a_queued_job(client: httpx.AsyncClient, store: PostgresJobStore) -> None:
    submitted = await submit(client)

    response = await client.post(f"/v1/jobs/{submitted['id']}/cancel")

    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"
    assert response.json()["finished_at"] is not None
    assert await store.claim("worker-1", limit=10, lease_grace_seconds=5) == []


async def test_cancel_a_job_waiting_for_a_retry(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    submitted = await submit(client)
    [job] = await store.claim("worker-1", limit=1, lease_grace_seconds=5)
    await store.retry(job, "boom", delay_seconds=0, outcome=AttemptOutcome.FAILED)

    response = await client.post(f"/v1/jobs/{submitted['id']}/cancel")

    assert response.status_code == 200
    assert response.json()["status"] == "cancelled"
    assert await store.claim("worker-1", limit=10, lease_grace_seconds=5) == []


async def test_cancel_is_safe_to_repeat(client: httpx.AsyncClient) -> None:
    submitted = await submit(client)

    first = await client.post(f"/v1/jobs/{submitted['id']}/cancel")
    second = await client.post(f"/v1/jobs/{submitted['id']}/cancel")

    assert first.status_code == second.status_code == 200
    assert second.json()["status"] == "cancelled"
    assert second.json()["finished_at"] == first.json()["finished_at"]


async def test_cancel_a_running_job_is_a_conflict(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    submitted = await submit(client)
    await store.claim("worker-1", limit=1, lease_grace_seconds=5)

    response = await client.post(f"/v1/jobs/{submitted['id']}/cancel")

    assert response.status_code == 409
    assert "running" in response.json()["detail"]
    assert (await client.get(f"/v1/jobs/{submitted['id']}")).json()["status"] == "running"


async def test_cancel_a_finished_job_is_a_conflict(
    client: httpx.AsyncClient, store: PostgresJobStore
) -> None:
    submitted = await submit(client)
    [job] = await store.claim("worker-1", limit=1, lease_grace_seconds=5)
    await store.complete(job, {"ok": True})

    response = await client.post(f"/v1/jobs/{submitted['id']}/cancel")

    assert response.status_code == 409
    assert (await client.get(f"/v1/jobs/{submitted['id']}")).json()["status"] == "succeeded"


async def test_cancel_an_unknown_job_is_not_found(client: httpx.AsyncClient) -> None:
    response = await client.post(f"/v1/jobs/{uuid4()}/cancel")

    assert response.status_code == 404


# -- health ---------------------------------------------------------------------------


async def test_health_endpoints_need_no_api_key(app: FastAPI) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://jobq.test") as anonymous:
        live = await anonymous.get("/healthz")
        ready = await anonymous.get("/readyz")

    assert (live.status_code, live.json()) == (200, {"status": "ok"})
    assert (ready.status_code, ready.json()) == (200, {"status": "ready"})


async def test_readiness_fails_while_the_database_is_unreachable(
    registry: HandlerRegistry,
) -> None:
    # Port 1 refuses connections, which stands in for a database outage.
    settings = Settings(
        database_url="postgresql://jobq:jobq@127.0.0.1:1/jobq", api_key=SecretStr("k")
    )
    unreachable = PostgresJobStore.from_url(
        settings.database_url, pool_size=1, acquire_timeout_seconds=0.2
    )
    await unreachable.open()
    try:
        transport = httpx.ASGITransport(app=create_app(settings, unreachable, registry))
        async with httpx.AsyncClient(transport=transport, base_url="http://jobq.test") as http:
            live = await http.get("/healthz")
            ready = await http.get("/readyz")
    finally:
        await unreachable.close()

    assert live.status_code == 200
    assert ready.status_code == 503
