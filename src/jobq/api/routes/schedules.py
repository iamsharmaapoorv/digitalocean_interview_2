"""Recurring jobs, defined by a cron expression."""

from datetime import UTC, datetime
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Response, status

from jobq.api.deps import RegistryDep, StoreDep, require_api_key
from jobq.api.schemas import CreateScheduleRequest, ScheduleResponse, UpdateScheduleRequest
from jobq.domain.cron import next_tick

router = APIRouter(
    prefix="/v1/schedules", tags=["schedules"], dependencies=[Depends(require_api_key)]
)


def _not_found() -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="schedule not found")


@router.post("", status_code=status.HTTP_201_CREATED, response_model=ScheduleResponse)
async def create_schedule(
    body: CreateScheduleRequest, response: Response, store: StoreDep, registry: RegistryDep
) -> ScheduleResponse:
    """Create a recurring job. Workers enqueue exactly one job for each tick."""
    if body.type not in registry:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"unknown job type {body.type!r}; known types: {registry.types()}",
        )
    first_tick = next_tick(body.cron, datetime.now(UTC))
    schedule = await store.create_schedule(body.to_new_schedule(), first_tick)
    if schedule is None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"a schedule named {body.name!r} already exists",
        )
    response.headers["Location"] = f"/v1/schedules/{schedule.id}"
    return ScheduleResponse.from_schedule(schedule)


@router.get("", response_model=list[ScheduleResponse])
async def list_schedules(store: StoreDep) -> list[ScheduleResponse]:
    return [ScheduleResponse.from_schedule(s) for s in await store.list_schedules()]


@router.get("/{schedule_id}", response_model=ScheduleResponse)
async def get_schedule(schedule_id: UUID, store: StoreDep) -> ScheduleResponse:
    schedule = await store.get_schedule(schedule_id)
    if schedule is None:
        raise _not_found()
    return ScheduleResponse.from_schedule(schedule)


@router.patch("/{schedule_id}", response_model=ScheduleResponse)
async def update_schedule(
    schedule_id: UUID, body: UpdateScheduleRequest, store: StoreDep
) -> ScheduleResponse:
    """Enable or disable a schedule. Ticks that pass while it is disabled are skipped."""
    existing = await store.get_schedule(schedule_id)
    if existing is None:
        raise _not_found()
    upcoming = next_tick(existing.cron, datetime.now(UTC))
    updated = await store.set_schedule_enabled(schedule_id, body.enabled, upcoming)
    if updated is None:  # deleted between the two statements
        raise _not_found()
    return ScheduleResponse.from_schedule(updated)


@router.delete("/{schedule_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_schedule(schedule_id: UUID, store: StoreDep) -> None:
    """Delete a schedule. Jobs it has already enqueued still run."""
    if not await store.delete_schedule(schedule_id):
        raise _not_found()
