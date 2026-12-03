"""Queue health for monitoring systems and for the worker autoscaler."""

from fastapi import APIRouter, Depends
from fastapi.responses import PlainTextResponse

from jobq.api.deps import StatsDep, require_api_key
from jobq.api.schemas import QueueStatsResponse
from jobq.observability.metrics import render_prometheus

router = APIRouter(tags=["metrics"], dependencies=[Depends(require_api_key)])

PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"


@router.get("/metrics", response_class=PlainTextResponse)
async def prometheus_metrics(stats: StatsDep) -> PlainTextResponse:
    """Queue depth, worker utilization, latency percentiles and dead-letter rate in the
    Prometheus text format."""
    return PlainTextResponse(render_prometheus(stats), media_type=PROMETHEUS_CONTENT_TYPE)


@router.get("/v1/queue/stats", response_model=QueueStatsResponse)
async def queue_stats(stats: StatsDep) -> QueueStatsResponse:
    """The same numbers as /metrics, as JSON."""
    return QueueStatsResponse.from_stats(stats)
