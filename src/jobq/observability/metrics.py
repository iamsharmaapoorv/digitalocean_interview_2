"""Renders queue health in the Prometheus text exposition format.

The numbers come from Postgres rather than from in-process counters, so any API instance
gives the same answer and nothing is lost when a container restarts.
"""

import math
from collections.abc import Iterable

from jobq.domain.models import Percentiles, QueueStats

Sample = tuple[str, float]  # (labels, value); labels look like 'state="ready"' or ""


def render_prometheus(stats: QueueStats) -> str:
    depth = stats.depth
    window = f"the last {stats.window_seconds:g}s"
    metrics: list[tuple[str, str, Iterable[Sample]]] = [
        (
            "jobq_queue_jobs",
            "Jobs held by the queue, by state.",
            [
                ('state="ready"', depth.ready),
                ('state="scheduled"', depth.scheduled),
                ('state="running"', depth.running),
                ('state="dead_lettered"', depth.dead_lettered),
            ],
        ),
        (
            "jobq_queue_oldest_ready_age_seconds",
            "How long the oldest ready job has been waiting for a worker.",
            [("", depth.oldest_ready_age_seconds)],
        ),
        ("jobq_queue_paused", "1 while the queue is paused.", [("", float(depth.paused))]),
        ("jobq_workers", "Workers that sent a heartbeat recently.", [("", stats.workers)]),
        ("jobq_worker_slots", "Jobs the live workers can run at once.", [("", stats.worker_slots)]),
        (
            "jobq_worker_utilization",
            "Share of worker slots running a job, from 0 to 1.",
            [("", stats.worker_utilization)],
        ),
        (
            "jobq_job_latency_seconds",
            f"Time from when a job was due until it succeeded, over {window}.",
            _quantiles(stats.latency),
        ),
        (
            "jobq_job_queue_wait_seconds",
            f"Time an attempt waited for a worker, over {window}.",
            _quantiles(stats.queue_wait),
        ),
        (
            "jobq_job_run_seconds",
            f"Time an attempt spent in its handler, over {window}.",
            _quantiles(stats.run_time),
        ),
        (
            "jobq_attempts",
            f"Attempts that ended in {window}, by outcome.",
            [(f'outcome="{outcome.value}"', n) for outcome, n in stats.attempts.items()],
        ),
        (
            "jobq_jobs_succeeded",
            f"Jobs that succeeded in {window}.",
            [("", stats.jobs_succeeded)],
        ),
        (
            "jobq_jobs_dead_lettered",
            f"Jobs moved to the dead-letter store in {window}.",
            [("", stats.jobs_dead_lettered)],
        ),
        (
            "jobq_dead_letter_ratio",
            f"Share of the jobs finished in {window} that were dead-lettered.",
            [("", stats.dead_letter_ratio)],
        ),
        (
            "jobq_stale_settles",
            f"Results rejected in {window} because the lease was lost: duplicate executions.",
            [("", stats.stale_settles)],
        ),
    ]
    lines: list[str] = []
    for name, description, samples in metrics:
        lines += [f"# HELP {name} {description}", f"# TYPE {name} gauge"]
        for labels, value in samples:
            series = f"{name}{{{labels}}}" if labels else name
            lines.append(f"{series} {_format(value)}")
    return "\n".join(lines) + "\n"


def _format(value: float) -> str:
    if isinstance(value, int):
        return str(value)
    return "NaN" if math.isnan(value) else f"{value:.6g}"


def _quantiles(percentiles: Percentiles | None) -> list[Sample]:
    # NaN is the Prometheus convention for "no observations".
    p50, p95 = (percentiles.p50, percentiles.p95) if percentiles else (float("nan"),) * 2
    return [('quantile="0.5"', p50), ('quantile="0.95"', p95)]
