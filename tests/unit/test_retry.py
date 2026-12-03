import random

import pytest

from jobq.domain.models import DeadLetterReason, JobStatus, RetryPolicy
from jobq.domain.retry import DeadLetter, RetryLater, decide_after_failure

RNG = random.Random(0)


def test_a_failure_within_the_retry_budget_is_retried_with_backoff() -> None:
    policy = RetryPolicy(max_retries=3, backoff_base_seconds=2.0, jitter=False)

    assert decide_after_failure(1, policy, RNG) == RetryLater(2.0)
    assert decide_after_failure(2, policy, RNG) == RetryLater(4.0)
    assert decide_after_failure(3, policy, RNG) == RetryLater(8.0)


def test_the_failure_after_the_last_retry_is_dead_lettered() -> None:
    policy = RetryPolicy(max_retries=3)

    decision = decide_after_failure(4, policy, RNG)

    assert decision == DeadLetter(DeadLetterReason.RETRIES_EXHAUSTED)


def test_zero_retries_means_the_first_failure_is_final() -> None:
    decision = decide_after_failure(1, RetryPolicy(max_retries=0), RNG)

    assert decision == DeadLetter(DeadLetterReason.RETRIES_EXHAUSTED)


def test_a_permanent_failure_skips_the_remaining_retries() -> None:
    decision = decide_after_failure(1, RetryPolicy(max_retries=5), RNG, permanent=True)

    assert decision == DeadLetter(DeadLetterReason.PERMANENT_ERROR)


@pytest.mark.parametrize("max_retries", [0, 1, 3, 10])
def test_a_job_that_always_fails_runs_exactly_max_retries_plus_one_times(max_retries: int) -> None:
    policy = RetryPolicy(max_retries=max_retries)
    executions = 0
    while True:
        executions += 1
        if isinstance(decide_after_failure(executions, policy, RNG), DeadLetter):
            break

    assert executions == max_retries + 1


def test_only_final_states_are_terminal() -> None:
    terminal = {status for status in JobStatus if status.is_terminal}

    assert terminal == {JobStatus.SUCCEEDED, JobStatus.DEAD_LETTERED, JobStatus.CANCELLED}


def test_queued_and_retrying_jobs_are_pending() -> None:
    pending = {status for status in JobStatus if status.is_pending}

    assert pending == {JobStatus.QUEUED, JobStatus.FAILED}
