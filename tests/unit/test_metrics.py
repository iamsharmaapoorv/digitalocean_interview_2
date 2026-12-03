import re
from dataclasses import replace

from jobq.domain.models import AttemptOutcome, Percentiles, QueueDepth, QueueStats
from jobq.observability.metrics import render_prometheus

STATS = QueueStats(
    window_seconds=300,
    depth=QueueDepth(
        ready=1234567,
        scheduled=4,
        running=6,
        dead_lettered=2,
        oldest_ready_age_seconds=12.5,
        paused=False,
    ),
    workers=2,
    worker_slots=8,
    attempts={
        AttemptOutcome.SUCCEEDED: 90,
        AttemptOutcome.FAILED: 7,
        AttemptOutcome.TIMED_OUT: 2,
        AttemptOutcome.INTERRUPTED: 0,
        AttemptOutcome.LEASE_EXPIRED: 1,
    },
    stale_settles=1,
    jobs_succeeded=90,
    jobs_dead_lettered=10,
    latency=Percentiles(p50=0.25, p95=1.5),
    queue_wait=Percentiles(p50=0.05, p95=0.4),
    run_time=Percentiles(p50=0.2, p95=1.1),
)
EMPTY = replace(
    STATS,
    workers=0,
    worker_slots=0,
    jobs_succeeded=0,
    jobs_dead_lettered=0,
    latency=None,
    queue_wait=None,
    run_time=None,
)


def test_utilization_is_running_jobs_over_worker_slots() -> None:
    assert STATS.worker_utilization == 0.75
    assert EMPTY.worker_utilization == 0.0  # no workers, and no division by zero


def test_utilization_never_exceeds_one() -> None:
    # A worker that just died still has jobs marked running until their leases expire.
    assert replace(STATS, worker_slots=3).worker_utilization == 1.0


def test_dead_letter_ratio_is_the_share_of_finished_jobs_that_were_dead_lettered() -> None:
    assert STATS.dead_letter_ratio == 0.1
    assert EMPTY.dead_letter_ratio == 0.0


def test_the_four_required_metrics_are_exposed() -> None:
    lines = render_prometheus(STATS).splitlines()

    assert 'jobq_queue_jobs{state="ready"} 1234567' in lines  # exact, not 1.23457e+06
    assert 'jobq_queue_jobs{state="scheduled"} 4' in lines
    assert 'jobq_queue_jobs{state="running"} 6' in lines
    assert "jobq_worker_utilization 0.75" in lines
    assert 'jobq_job_latency_seconds{quantile="0.5"} 0.25' in lines
    assert 'jobq_job_latency_seconds{quantile="0.95"} 1.5' in lines
    assert "jobq_dead_letter_ratio 0.1" in lines
    assert "jobq_jobs_dead_lettered 10" in lines


def test_supporting_metrics_are_exposed() -> None:
    lines = render_prometheus(STATS).splitlines()

    assert 'jobq_queue_jobs{state="dead_lettered"} 2' in lines
    assert "jobq_queue_oldest_ready_age_seconds 12.5" in lines
    assert "jobq_queue_paused 0" in lines
    assert "jobq_workers 2" in lines
    assert "jobq_worker_slots 8" in lines
    assert 'jobq_job_queue_wait_seconds{quantile="0.95"} 0.4' in lines
    assert 'jobq_job_run_seconds{quantile="0.5"} 0.2' in lines
    assert 'jobq_attempts{outcome="timed_out"} 2' in lines
    assert 'jobq_attempts{outcome="lease_expired"} 1' in lines
    assert "jobq_stale_settles 1" in lines


def test_percentiles_without_observations_are_nan() -> None:
    lines = render_prometheus(EMPTY).splitlines()

    assert 'jobq_job_latency_seconds{quantile="0.5"} NaN' in lines
    assert 'jobq_job_run_seconds{quantile="0.95"} NaN' in lines


def test_the_output_is_valid_prometheus_text_format() -> None:
    text = render_prometheus(STATS)
    sample = re.compile(r'^[a-z_]+(\{[a-z_]+="[a-z0-9_.]+"\})? (NaN|[0-9.e+-]+)$')

    assert text.endswith("\n")
    names_with_metadata = set()
    for line in text.splitlines():
        if line.startswith("# HELP ") or line.startswith("# TYPE "):
            names_with_metadata.add(line.split()[2])
        else:
            assert sample.match(line), line
            assert line.split("{")[0].split(" ")[0] in names_with_metadata
