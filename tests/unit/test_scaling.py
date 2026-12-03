import pytest

from jobq.scaling import ScalingPolicy, desired_workers, next_worker_count

# 10 slots per worker at 70% target utilization: 7 usable slots per worker.
POLICY = ScalingPolicy()


def desired(ready: int = 0, running: int = 0, run_seconds: float | None = 1.0) -> int:
    return desired_workers(
        ready=ready, running=running, typical_run_seconds=run_seconds, policy=POLICY
    )


def test_an_idle_queue_keeps_the_minimum() -> None:
    assert desired() == 1


@pytest.mark.parametrize(
    ("running", "expected"), [(1, 1), (7, 1), (8, 2), (14, 2), (15, 3), (21, 3), (22, 4)]
)
def test_running_jobs_need_a_worker_per_seven_busy_slots(running: int, expected: int) -> None:
    assert desired(running=running) == expected


def test_a_backlog_of_short_jobs_needs_few_workers() -> None:
    # 600 one-second jobs drained in 60s take 10 slots: two workers.
    assert desired(ready=600, run_seconds=1.0) == 2


def test_the_same_backlog_of_slow_jobs_needs_more_workers() -> None:
    # 600 two-second jobs drained in 60s take 20 slots: three workers.
    assert desired(ready=600, run_seconds=2.0) == 3


def test_backlog_and_running_jobs_add_up() -> None:
    # 10 slots for the backlog plus 5 busy now.
    assert desired(ready=600, running=5) == 3


def test_a_spike_is_capped_at_the_maximum() -> None:
    assert desired(ready=1_000_000, run_seconds=5.0) == 4


def test_without_a_measured_run_time_the_assumed_one_is_used() -> None:
    assert desired(ready=600, run_seconds=None) == desired(ready=600, run_seconds=1.0)


def test_the_bounds_come_from_the_policy() -> None:
    policy = ScalingPolicy(min_workers=2, max_workers=3)

    idle = desired_workers(ready=0, running=0, typical_run_seconds=1.0, policy=policy)
    flooded = desired_workers(ready=10**6, running=0, typical_run_seconds=1.0, policy=policy)

    assert (idle, flooded) == (2, 3)


def step(current: int, wanted: int, since_change: float) -> int:
    return next_worker_count(
        current=current, desired=wanted, seconds_since_last_change=since_change, policy=POLICY
    )


def test_scaling_up_is_immediate_and_jumps_straight_to_the_target() -> None:
    assert step(current=1, wanted=4, since_change=0) == 4


def test_scaling_down_waits_for_the_cooldown() -> None:
    assert step(current=4, wanted=1, since_change=899) == 4


def test_scaling_down_removes_one_worker_at_a_time() -> None:
    assert step(current=4, wanted=1, since_change=900) == 3


def test_nothing_changes_when_the_count_is_already_right() -> None:
    assert step(current=2, wanted=2, since_change=10_000) == 2
