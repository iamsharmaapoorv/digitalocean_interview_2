"""Capped exponential backoff with optional full jitter."""

import random

from jobq.domain.models import RetryPolicy

# 2**63 seconds is far beyond any cap; clamping the exponent keeps the float maths finite.
_MAX_EXPONENT = 63


def backoff_ceiling(attempt: int, policy: RetryPolicy) -> float:
    """Longest delay allowed after failed attempt number `attempt` (1-based).

    Doubles with every attempt, starting at the base, and never exceeds the cap.
    """
    if attempt < 1:
        raise ValueError("attempt is 1-based")
    exponent = min(attempt - 1, _MAX_EXPONENT)
    return min(policy.backoff_cap_seconds, policy.backoff_base_seconds * 2.0**exponent)


def backoff_delay(attempt: int, policy: RetryPolicy, rng: random.Random) -> float:
    """Seconds to wait before retrying after failed attempt number `attempt`.

    With jitter the delay is drawn uniformly from [0, ceiling] ("full jitter"), which
    spreads out jobs that failed together so they do not all retry at the same instant.
    Without jitter the delay is exactly the ceiling.
    """
    ceiling = backoff_ceiling(attempt, policy)
    return rng.uniform(0.0, ceiling) if policy.jitter else ceiling
