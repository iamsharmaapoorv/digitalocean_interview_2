import random

import pytest

from jobq.domain.backoff import backoff_ceiling, backoff_delay
from jobq.domain.models import RetryPolicy


def test_ceiling_doubles_each_attempt_until_the_cap() -> None:
    policy = RetryPolicy(backoff_base_seconds=1.0, backoff_cap_seconds=60.0)

    ceilings = [backoff_ceiling(attempt, policy) for attempt in range(1, 9)]

    assert ceilings == [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0]


def test_ceiling_never_exceeds_a_cap_smaller_than_the_base() -> None:
    policy = RetryPolicy(backoff_base_seconds=10.0, backoff_cap_seconds=3.0)

    assert backoff_ceiling(1, policy) == 3.0


def test_ceiling_stays_finite_for_absurd_attempt_numbers() -> None:
    policy = RetryPolicy(backoff_base_seconds=1.0, backoff_cap_seconds=60.0)

    assert backoff_ceiling(10_000, policy) == 60.0


def test_attempt_numbers_are_one_based() -> None:
    with pytest.raises(ValueError):
        backoff_ceiling(0, RetryPolicy())


def test_delay_without_jitter_is_exactly_the_ceiling() -> None:
    policy = RetryPolicy(backoff_base_seconds=0.5, backoff_cap_seconds=60.0, jitter=False)

    assert backoff_delay(3, policy, random.Random(1)) == 2.0


def test_delay_with_jitter_stays_between_zero_and_the_ceiling() -> None:
    policy = RetryPolicy(backoff_base_seconds=1.0, backoff_cap_seconds=60.0, jitter=True)
    rng = random.Random(42)

    for attempt in range(1, 10):
        ceiling = backoff_ceiling(attempt, policy)
        delays = [backoff_delay(attempt, policy, rng) for _ in range(200)]
        assert all(0.0 <= delay <= ceiling for delay in delays)


def test_jitter_spreads_delays_across_the_whole_range() -> None:
    policy = RetryPolicy(backoff_base_seconds=8.0, backoff_cap_seconds=60.0, jitter=True)
    rng = random.Random(7)

    delays = [backoff_delay(1, policy, rng) for _ in range(1000)]

    # Full jitter is uniform on [0, 8]: samples land in both halves and average near 4.
    assert min(delays) < 1.0
    assert max(delays) > 7.0
    assert 3.5 < sum(delays) / len(delays) < 4.5


def test_jitter_is_reproducible_for_a_given_seed() -> None:
    policy = RetryPolicy(jitter=True)

    first = [backoff_delay(n, policy, random.Random(99)) for n in range(1, 6)]
    second = [backoff_delay(n, policy, random.Random(99)) for n in range(1, 6)]

    assert first == second
