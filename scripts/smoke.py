"""End-to-end check of a running deployment: submit a job and wait for its result.

    JOBQ_API_KEY=... python scripts/smoke.py https://your-app.ondigitalocean.app

Exits non-zero if the API is not ready, or if a worker does not finish the job in time.
That makes it a deploy gate: it proves the API, the database and at least one worker
work together. Uses only the standard library, so it runs anywhere Python does.
"""

from __future__ import annotations  # keeps the script runnable on older Pythons

import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid
from typing import Any

TIMEOUT_SECONDS = 90


def call(method: str, url: str, api_key: str, body: dict[str, Any] | None = None) -> Any:
    request = urllib.request.Request(
        url,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"X-API-Key": api_key, "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.loads(response.read())


def wait_until_ready(base_url: str, api_key: str, deadline: float) -> None:
    while True:
        try:
            call("GET", f"{base_url}/readyz", api_key)
            return
        except (urllib.error.URLError, TimeoutError) as exc:
            if time.monotonic() > deadline:
                raise SystemExit(f"FAIL: API never became ready: {exc}") from exc
            time.sleep(2)


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    base_url = sys.argv[1].rstrip("/")
    api_key = os.environ["JOBQ_API_KEY"]
    deadline = time.monotonic() + TIMEOUT_SECONDS

    wait_until_ready(base_url, api_key, deadline)
    print("ok: API is ready")

    token = uuid.uuid4().hex
    job = call(
        "POST", f"{base_url}/v1/jobs", api_key, {"type": "echo", "payload": {"smoke": token}}
    )
    print(f"ok: submitted job {job['id']}")

    while job["status"] not in ("succeeded", "dead_lettered", "cancelled"):
        if time.monotonic() > deadline:
            raise SystemExit(f"FAIL: job still {job['status']} after {TIMEOUT_SECONDS}s")
        time.sleep(1)
        job = call("GET", f"{base_url}/v1/jobs/{job['id']}", api_key)

    if job["status"] != "succeeded" or job["result"] != {"smoke": token}:
        raise SystemExit(f"FAIL: job ended as {job['status']} with result {job['result']}")
    print(f"ok: a worker ran the job (attempt {job['attempt']})")

    stats = call("GET", f"{base_url}/v1/queue/stats", api_key)
    print(f"ok: {stats['workers']['count']} worker(s) alive, {stats['depth']['pending']} pending")


if __name__ == "__main__":
    main()
