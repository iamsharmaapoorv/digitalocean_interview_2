"""Cron expressions for recurring jobs: five fields, evaluated in UTC."""

from datetime import UTC, datetime

from cronsim import CronSim, CronSimError


class InvalidCronError(ValueError):
    pass


def next_tick(expression: str, after: datetime) -> datetime:
    """The first time strictly after `after` that matches `expression`.

    Raises InvalidCronError if the expression is not a valid five-field cron line.
    """
    if len(expression.split()) != 5:
        raise InvalidCronError("expected five fields: minute hour day-of-month month day-of-week")
    try:
        return next(CronSim(expression, after.astimezone(UTC)))
    except CronSimError as exc:
        raise InvalidCronError(str(exc)) from exc
    except StopIteration:
        raise InvalidCronError("the expression never matches a date") from None
