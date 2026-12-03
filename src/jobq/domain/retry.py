"""The single place that decides what happens to a job after a failed attempt."""

import random
from dataclasses import dataclass

from jobq.domain.backoff import backoff_delay
from jobq.domain.models import DeadLetterReason, RetryPolicy


@dataclass(frozen=True)
class RetryLater:
    delay_seconds: float


@dataclass(frozen=True)
class DeadLetter:
    reason: DeadLetterReason


FailureDecision = RetryLater | DeadLetter


def decide_after_failure(
    attempt: int, policy: RetryPolicy, rng: random.Random, *, permanent: bool = False
) -> FailureDecision:
    """Retry with backoff, or give up and dead-letter.

    `attempt` is the number of the attempt that just failed (1-based). A job gets one
    initial attempt plus `max_retries` retries, so it is executed at most
    `max_retries + 1` times. A permanent failure skips the remaining retries.
    """
    if permanent:
        return DeadLetter(DeadLetterReason.PERMANENT_ERROR)
    if attempt > policy.max_retries:
        return DeadLetter(DeadLetterReason.RETRIES_EXHAUSTED)
    return RetryLater(backoff_delay(attempt, policy, rng))
