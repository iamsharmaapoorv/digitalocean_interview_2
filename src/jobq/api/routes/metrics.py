"""Queue health for monitoring systems and for the worker autoscaler."""

from fastapi import APIRouter, Depends
from fastapi.responses import PlainTextResponse

from jobq.api.deps import SettingsDep, StoreDep, require_api_key
from jobq.api.schemas import QueueStatsResponse
from jobq.config import Settings
from jobq.domain.models import QueueStats
from jobq.observability.metrics import render_prometheus
from jobq.store.postgres import PostgresJobStore

router = APIRouter(tags=["metrics"], dependencies=[Depends(require_api_key)])

PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


async def _stats(store: PostgresJobStore, settings: Settings) -> QueueStats:
    return await store.stats(settings.stats_window_seconds, settings.worker_ttl_seconds)


@router.get("/metrics", response_class=PlainTextResponse)
async def prometheus_metrics(store: StoreDep, settings: SettingsDep) -> PlainTextResponse:
    """Queue depth, worker utilization, latency percentiles and dead-letter rate in the
    Prometheus text format."""
    return PlainTextResponse(
        render_prometheus(await _stats(store, settings)), media_type=PROMETHEUS_CONTENT_TYPE
    )


@router.get("/v1/queue/stats", response_model=QueueStatsResponse)
async def queue_stats(store: StoreDep, settings: SettingsDep) -> QueueStatsResponse:
    """The same numbers as /metrics, as JSON."""
    return QueueStatsResponse.from_stats(await _stats(store, settings))
