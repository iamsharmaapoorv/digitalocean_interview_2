"""Decides how many worker instances the queue needs.

Pure functions: the numbers go in, a count comes out. `scripts/autoscale.py` supplies the
numbers from the live queue and applies the result to the platform.
"""

from __future__ import annotations  # keeps the script runnable on older Pythons

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class ScalingPolicy:
    min_workers: int = 1
    max_workers: int = 4
    # Jobs one worker instance runs at once (JOBQ_WORKER_CONCURRENCY).
    slots_per_worker: int = 10
    # Aim to keep workers this busy, which leaves headroom for the next burst.
    target_utilization: float = 0.7
    # A backlog should be worked off within this time.
    target_drain_seconds: float = 60.0
    # Assumed job duration when nothing finished recently and so none was measured.
    assumed_run_seconds: float = 1.0
    # Wait this long after the last change before removing a worker.
    scale_down_cooldown_seconds: float = 900.0


def desired_workers(
    *, ready: int, running: int, typical_run_seconds: float | None, policy: ScalingPolicy
) -> int:
    """How many workers the current load calls for, within the policy's bounds.

    The slots needed are the ones busy now, plus enough to work off the ready backlog
    within the drain target. Jobs waiting for a retry or a run time are not counted:
    more workers would not make them start sooner.
    """
    run_seconds = (
        typical_run_seconds if typical_run_seconds is not None else policy.assumed_run_seconds
    )
    slots = running + ready * run_seconds / policy.target_drain_seconds
    usable_slots_per_worker = policy.slots_per_worker * policy.target_utilization
    workers = math.ceil(slots / usable_slots_per_worker - 1e-9)
    return max(policy.min_workers, min(policy.max_workers, workers))


def next_worker_count(
    *, current: int, desired: int, seconds_since_last_change: float, policy: ScalingPolicy
) -> int:
    """The count to apply now.

    Scaling up is immediate, because a backlog costs latency right away. Scaling down
    is one worker at a time and only after a cooldown, because a dip in a bursty load is
    not the end of it, and every change is a rolling deployment.
    """
    if desired > current:
        return desired
    if desired < current and seconds_since_last_change >= policy.scale_down_cooldown_seconds:
        return current - 1
    return current
