import json
import logging
import sys

from jobq.observability.logging import JsonFormatter


def record(message: str, **extra: object) -> logging.LogRecord:
    return logging.makeLogRecord(
        {"name": "jobq.test", "levelname": "INFO", "msg": message, **extra}
    )


def test_a_log_line_is_one_json_object_with_the_event_and_its_fields() -> None:
    line = JsonFormatter().format(record("job_succeeded", job_id="abc", attempt=2))

    entry = json.loads(line)
    assert "\n" not in line
    assert entry["event"] == "job_succeeded"
    assert entry["level"] == "INFO"
    assert entry["logger"] == "jobq.test"
    assert entry["job_id"] == "abc"
    assert entry["attempt"] == 2
    assert entry["ts"].endswith("+00:00")


def test_values_that_are_not_json_types_are_rendered_as_strings() -> None:
    entry = json.loads(JsonFormatter().format(record("event", value={1, 2} - {2})))

    assert entry["value"] == "{1}"


def test_an_exception_is_included_with_its_traceback() -> None:
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        entry = json.loads(JsonFormatter().format(record("failed", exc_info=sys.exc_info())))

    assert "RuntimeError: boom" in entry["exception"]
    assert "Traceback" in entry["exception"]
