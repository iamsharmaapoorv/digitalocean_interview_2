"""Recurring jobs: the schedule API, and the scheduler that turns ticks into jobs."""

import asyncio
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

from jobq.config import Settings
from jobq.domain.cron import next_tick
from jobq.domain.models import NewSchedule, RetryPolicy, Schedule
from jobq.handlers.registry import HandlerRegistry
from jobq.store.postgres import PostgresJobStore
from jobq.worker.runner import Worker
from tests.conftest import Database
from tests.support import eventually, running

EVERY_MINUTE = {"name": "heartbeat", "cron": "* * * * *", "type": "echo"}


async def create(client: httpx.AsyncClient, **overrides: Any) -> dict[str, Any]:
    response = await client.post("/v1/schedules", json={**EVERY_MINUTE, **overrides})
    assert response.status_code == 201, response.text
    body: dict[str, Any] = response.json()
    return body


async def add_schedule(store: PostgresJobStore, **overrides: Any) -> Schedule:
    # A yearly cron by default, so a test never straddles a real tick while it runs.
    fields: dict[str, Any] = {"name": "yearly", "cron": "0 0 1 1 *", "type": "echo", **overrides}
    schedule = await store.create_schedule(
        NewSchedule(**fields), next_tick(fields["cron"], datetime.now(UTC))
    )
    assert schedule is not None
    return schedule


def make_due(db: Database, how_long_ago: str = "1 second") -> datetime:
    """Move every schedule's next tick into the past, as if its time had come."""
    [row] = db.query(
        "UPDATE schedules SET next_run_at = date_trunc('minute', now()) - %s::interval "
        "RETURNING next_run_at",
        how_long_ago,
    )
    tick: datetime = row["next_run_at"]
    return tick


# -- API ------------------------------------------------------------------------------


async def test_create_a_schedule(client: httpx.AsyncClient) -> None:
    before = datetime.now(UTC)

    response = await client.post(
        "/v1/schedules",
        json={
            "name": "cleanup",
            "cron": "*/5 * * * *",
            "type": "echo",
            "payload": {"scope": "all"},
            "priority": 2,
            "max_retries": 1,
            "timeout_seconds": 10,
            "backoff": {"base_seconds": 2, "cap_seconds": 20, "jitter": False},
        },
    )

    assert response.status_code == 201
    body = response.json()
    assert response.headers["location"] == f"/v1/schedules/{body['id']}"
    assert body["name"] == "cleanup"
    assert body["cron"] == "*/5 * * * *"
    assert body["enabled"] is True
    assert body["last_enqueued_at"] is None
    assert body["type"] == "echo"
    assert body["payload"] == {"scope": "all"}
    assert body["priority"] == 2
    assert body["max_retries"] == 1
    assert body["timeout_seconds"] == 10
    assert body["backoff"] == {"base_seconds": 2.0, "cap_seconds": 20.0, "jitter": False}
    next_run = datetime.fromisoformat(body["next_run_at"])
    assert next_run > before
    assert next_run.minute % 5 == 0
    assert next_run.second == 0


@pytest.mark.parametrize(
    "overrides",
    [
        {"cron": "not a cron"},
        {"cron": "* * *"},
        {"cron": "99 * * * *"},
        {"cron": "* * * * * *"},
        {"name": ""},
        {"type": "no-such-handler"},
        {"priority": 99},
        {"run_at": "2030-01-01T00:00:00Z"},  # a schedule has a cron, not a run time
    ],
    ids=lambda overrides: str(next(iter(overrides.items()))),
)
async def test_create_rejects_invalid_input(
    client: httpx.AsyncClient, db: Database, overrides: dict[str, Any]
) -> None:
    response = await client.post("/v1/schedules", json={**EVERY_MINUTE, **overrides})

    assert response.status_code == 422
    assert db.query("SELECT count(*) AS n FROM schedules") == [{"n": 0}]


async def test_an_invalid_cron_is_explained(client: httpx.AsyncClient) -> None:
    response = await client.post("/v1/schedules", json={**EVERY_MINUTE, "cron": "99 * * * *"})

    assert "Bad minute" in response.text


async def test_schedule_names_are_unique(client: httpx.AsyncClient, db: Database) -> None:
    await create(client, name="nightly")

    response = await client.post("/v1/schedules", json={**EVERY_MINUTE, "name": "nightly"})

    assert response.status_code == 409
    assert db.query("SELECT count(*) AS n FROM schedules") == [{"n": 1}]


async def test_list_and_get_schedules(client: httpx.AsyncClient) -> None:
    second = await create(client, name="b-second")
    first = await create(client, name="a-first")

    listed = await client.get("/v1/schedules")
    fetched = await client.get(f"/v1/schedules/{first['id']}")

    assert [s["name"] for s in listed.json()] == ["a-first", "b-second"]
    assert fetched.status_code == 200
    assert fetched.json() == first
    assert second["id"] != first["id"]


async def test_get_update_and_delete_an_unknown_schedule_are_not_found(
    client: httpx.AsyncClient,
) -> None:
    missing = f"/v1/schedules/{uuid4()}"

    assert (await client.get(missing)).status_code == 404
    assert (await client.patch(missing, json={"enabled": False})).status_code == 404
    assert (await client.delete(missing)).status_code == 404


async def test_a_disabled_schedule_does_not_fire(
    client: httpx.AsyncClient, store: PostgresJobStore, db: Database
) -> None:
    schedule = await create(client)

    response = await client.patch(f"/v1/schedules/{schedule['id']}", json={"enabled": False})
    make_due(db)

    assert response.status_code == 200
    assert response.json()["enabled"] is False
    assert await store.enqueue_due_schedules(next_tick) == 0
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 0}]


async def test_re_enabling_a_schedule_skips_the_ticks_it_missed(
    client: httpx.AsyncClient, store: PostgresJobStore, db: Database
) -> None:
    schedule = await create(client)
    await client.patch(f"/v1/schedules/{schedule['id']}", json={"enabled": False})
    make_due(db, "3 hours")

    response = await client.patch(f"/v1/schedules/{schedule['id']}", json={"enabled": True})

    assert response.json()["enabled"] is True
    assert datetime.fromisoformat(response.json()["next_run_at"]) > datetime.now(UTC)
    assert await store.enqueue_due_schedules(next_tick) == 0


async def test_deleting_a_schedule_keeps_the_jobs_it_enqueued(
    client: httpx.AsyncClient, store: PostgresJobStore, db: Database
) -> None:
    schedule = await create(client)
    make_due(db)
    await store.enqueue_due_schedules(next_tick)

    response = await client.delete(f"/v1/schedules/{schedule['id']}")

    assert response.status_code == 204
    assert (await client.get("/v1/schedules")).json() == []
    assert db.query("SELECT status, schedule_id FROM jobs") == [
        {"status": "queued", "schedule_id": None}
    ]


async def test_schedule_endpoints_require_the_api_key(app: FastAPI, db: Database) -> None:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://jobq.test") as anonymous:
        responses = [
            await anonymous.post("/v1/schedules", json=EVERY_MINUTE),
            await anonymous.get("/v1/schedules"),
            await anonymous.get(f"/v1/schedules/{uuid4()}"),
            await anonymous.patch(f"/v1/schedules/{uuid4()}", json={"enabled": False}),
            await anonymous.delete(f"/v1/schedules/{uuid4()}"),
        ]

    assert [response.status_code for response in responses] == [401] * 5
    assert db.query("SELECT count(*) AS n FROM schedules") == [{"n": 0}]


# -- the scheduler --------------------------------------------------------------------


async def test_a_due_schedule_enqueues_one_job_from_its_template(
    store: PostgresJobStore, db: Database
) -> None:
    schedule = await add_schedule(
        store,
        payload={"report": "daily"},
        priority=7,
        timeout_seconds=12.0,
        retry=RetryPolicy(max_retries=1, backoff_base_seconds=2, backoff_cap_seconds=8),
    )
    tick = make_due(db)

    enqueued = await store.enqueue_due_schedules(next_tick)

    assert enqueued == 1
    [job] = await store.claim("worker-1", limit=10, lease_grace_seconds=30)
    assert job.type == "echo"
    assert job.payload == {"report": "daily"}
    assert job.priority == 7
    assert job.timeout_seconds == 12.0
    assert job.retry == RetryPolicy(max_retries=1, backoff_base_seconds=2, backoff_cap_seconds=8)
    assert job.schedule_id == schedule.id
    # Latency is measured from the tick, not from whenever the scheduler got to it.
    assert job.scheduled_for == tick


async def test_the_schedule_advances_to_its_next_tick(
    store: PostgresJobStore, db: Database
) -> None:
    schedule = await add_schedule(store, cron="*/10 * * * *")
    make_due(db)

    await store.enqueue_due_schedules(next_tick)

    advanced = await store.get_schedule(schedule.id)
    assert advanced is not None
    assert advanced.next_run_at > datetime.now(UTC)
    assert advanced.next_run_at.minute % 10 == 0
    assert advanced.last_enqueued_at is not None


async def test_a_schedule_that_is_not_due_enqueues_nothing(
    store: PostgresJobStore, db: Database
) -> None:
    await add_schedule(store)

    assert await store.enqueue_due_schedules(next_tick) == 0
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 0}]


async def test_a_tick_is_enqueued_only_once_however_often_the_scheduler_runs(
    store: PostgresJobStore, db: Database
) -> None:
    await add_schedule(store)
    make_due(db)

    counts = [await store.enqueue_due_schedules(next_tick) for _ in range(3)]

    assert counts == [1, 0, 0]


async def test_schedulers_racing_for_one_tick_enqueue_one_job(
    store: PostgresJobStore, db: Database
) -> None:
    await add_schedule(store)
    make_due(db)

    counts = await asyncio.gather(*(store.enqueue_due_schedules(next_tick) for _ in range(10)))

    assert sum(counts) == 1
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 1}]


async def test_the_database_itself_refuses_a_second_job_for_the_same_tick(
    store: PostgresJobStore, db: Database
) -> None:
    """Even if the scheduler were buggy and fired a tick twice, no duplicate is stored."""
    await add_schedule(store)
    tick = make_due(db)
    await store.enqueue_due_schedules(next_tick)

    db.query("UPDATE schedules SET next_run_at = %s", tick)
    again = await store.enqueue_due_schedules(next_tick)

    assert again == 0
    assert db.query("SELECT count(*) AS n FROM jobs") == [{"n": 1}]


async def test_a_schedule_that_fell_behind_fires_once_not_once_per_missed_tick(
    store: PostgresJobStore, db: Database
) -> None:
    schedule = await add_schedule(store, cron="0 * * * *")
    make_due(db, "3 days")  # 72 hourly ticks were missed

    counts = [await store.enqueue_due_schedules(next_tick) for _ in range(3)]

    assert counts == [1, 0, 0]
    caught_up = await store.get_schedule(schedule.id)
    assert caught_up is not None
    assert caught_up.next_run_at > datetime.now(UTC)


async def test_every_due_schedule_fires(store: PostgresJobStore, db: Database) -> None:
    for name in ("one", "two", "three"):
        await add_schedule(store, name=name, payload={"name": name})
    db.query("UPDATE schedules SET next_run_at = now() - interval '1 second'")

    enqueued = await store.enqueue_due_schedules(next_tick)

    assert enqueued == 3
    rows = db.query("SELECT payload->>'name' AS name FROM jobs ORDER BY 1")
    assert [row["name"] for row in rows] == ["one", "three", "two"]


async def test_workers_run_a_scheduled_job_exactly_once(
    database_url: str, store: PostgresJobStore, registry: HandlerRegistry, db: Database
) -> None:
    """End to end: two workers both run the scheduler, and the tick still runs once."""
    await add_schedule(store, payload={"from": "cron"})
    make_due(db)
    settings = Settings(
        database_url=database_url,
        worker_poll_interval_seconds=0.02,
        worker_schedule_interval_seconds=0.02,
    )
    async with running(Worker(store, registry, settings), Worker(store, registry, settings)):
        await eventually(lambda: bool(db.query("SELECT 1 FROM jobs WHERE status = 'succeeded'")))
        await asyncio.sleep(0.2)  # time for a duplicate to show up, if there were one

    assert db.query("SELECT status, attempt, result FROM jobs") == [
        {"status": "succeeded", "attempt": 1, "result": {"from": "cron"}}
    ]
