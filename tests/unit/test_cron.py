from datetime import UTC, datetime, timedelta, timezone

import pytest

from jobq.domain.cron import InvalidCronError, next_tick


def utc(*parts: int) -> datetime:
    return datetime(*parts, tzinfo=UTC)  # type: ignore[misc]


@pytest.mark.parametrize(
    ("expression", "after", "expected"),
    [
        ("* * * * *", utc(2026, 1, 1, 0, 0, 30), utc(2026, 1, 1, 0, 1)),
        ("*/5 * * * *", utc(2026, 1, 1, 0, 2), utc(2026, 1, 1, 0, 5)),
        ("0 9 * * *", utc(2026, 1, 1, 10, 0), utc(2026, 1, 2, 9, 0)),
        ("0 0 1 * *", utc(2026, 1, 15), utc(2026, 2, 1)),
        ("30 6 * * 1", utc(2026, 1, 1), utc(2026, 1, 5, 6, 30)),  # the next Monday
    ],
)
def test_next_tick(expression: str, after: datetime, expected: datetime) -> None:
    assert next_tick(expression, after) == expected


def test_the_next_tick_is_strictly_later_than_the_given_time() -> None:
    on_a_tick = utc(2026, 1, 1, 0, 5)

    assert next_tick("*/5 * * * *", on_a_tick) == utc(2026, 1, 1, 0, 10)


def test_expressions_are_evaluated_in_utc_whatever_the_input_offset() -> None:
    india = timezone(timedelta(hours=5, minutes=30))
    half_past_two_in_india = datetime(2026, 1, 1, 14, 30, tzinfo=india)  # 09:00 UTC

    tick = next_tick("0 12 * * *", half_past_two_in_india)

    assert tick == utc(2026, 1, 1, 12, 0)
    assert tick.utcoffset() == timedelta(0)


@pytest.mark.parametrize(
    "expression",
    [
        "",
        "* * *",
        "* * * * * *",
        "61 * * * *",
        "* 25 * * *",
        "@daily",
        "every minute",
        "0 0 31 2 *",
    ],
)
def test_an_invalid_expression_is_rejected(expression: str) -> None:
    with pytest.raises(InvalidCronError):
        next_tick(expression, utc(2026, 1, 1))
