"""Offer load to a running deployment and watch the queue absorb and drain it.

    JOBQ_API_KEY=... python scripts/load.py http://localhost:8080 --profile spike --jobs 2000
    JOBQ_API_KEY=... python scripts/load.py http://localhost:8080 --profile steady --rate 20

`spike` submits every job as fast as the API accepts them. `steady` submits at a fixed
rate. Both then print the queue's statistics every few seconds until the backlog is
gone, which shows the worker count and utilization changing while the API tier stays
as it is. Uses only the standard library.
"""

from __future__ import annotations  # keeps the script runnable on older Pythons

import argparse
import json
import os
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any


class Client:
    def __init__(self, base_url: str, api_key: str) -> None:
        self._base_url = base_url.rstrip("/")
        self._headers = {"X-API-Key": api_key, "Content-Type": "application/json"}

    def submit(self, body: dict[str, Any]) -> int:
        """Submit one job and return the HTTP status."""
        request = urllib.request.Request(
            f"{self._base_url}/v1/jobs", data=json.dumps(body).encode(), headers=self._headers
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return int(response.status)
        except urllib.error.HTTPError as exc:
            return exc.code
        except (urllib.error.URLError, TimeoutError):
            return 0  # no answer at all

    def stats(self) -> Any:
        request = urllib.request.Request(f"{self._base_url}/v1/queue/stats", headers=self._headers)
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.loads(response.read())


def submit_spike(client: Client, body: dict[str, Any], jobs: int, concurrency: int) -> Counter[int]:
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        return Counter(pool.map(lambda _: client.submit(body), range(jobs)))


def submit_steady(
    client: Client, body: dict[str, Any], rate: float, duration: float
) -> Counter[int]:
    statuses: Counter[int] = Counter()
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=32) as pool:
        futures = []
        for n in range(int(rate * duration)):
            time.sleep(max(0.0, started + n / rate - time.monotonic()))
            futures.append(pool.submit(client.submit, body))
        statuses.update(future.result() for future in futures)
    return statuses


def watch_until_drained(client: Client, interval: float) -> None:
    print(" t(s)  ready running workers  util oldest(s)  p95(s)")
    started = time.monotonic()
    # The API caches these figures for a few seconds; a reading taken at once could
    # predate the jobs just submitted and look like an empty queue.
    time.sleep(6)
    while True:
        stats = client.stats()
        depth, workers, latency = stats["depth"], stats["workers"], stats["latency_seconds"]
        p95 = latency["p95"] if latency else float("nan")
        print(
            f"{time.monotonic() - started:5.0f} {depth['ready']:6} {depth['running']:7} "
            f"{workers['count']:7} {workers['utilization']:5.2f} "
            f"{depth['oldest_ready_age_seconds']:9.1f} {p95:7.2f}",
            flush=True,
        )
        if depth["ready"] == 0 and depth["running"] == 0:
            return
        time.sleep(interval)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("base_url")
    parser.add_argument("--profile", choices=["spike", "steady"], default="spike")
    parser.add_argument("--jobs", type=int, default=1000, help="spike: number of jobs")
    parser.add_argument("--concurrency", type=int, default=32, help="spike: parallel submitters")
    parser.add_argument("--rate", type=float, default=10.0, help="steady: jobs per second")
    parser.add_argument("--duration", type=float, default=60.0, help="steady: seconds")
    parser.add_argument("--job-seconds", type=float, default=1.0, help="how long each job runs")
    parser.add_argument("--interval", type=float, default=5.0, help="seconds between readings")
    args = parser.parse_args()

    client = Client(args.base_url, os.environ["JOBQ_API_KEY"])
    body = {"type": "sleep", "payload": {"seconds": args.job_seconds}}
    started = time.monotonic()
    if args.profile == "spike":
        statuses = submit_spike(client, body, args.jobs, args.concurrency)
    else:
        statuses = submit_steady(client, body, args.rate, args.duration)
    elapsed = time.monotonic() - started
    total = sum(statuses.values())
    print(f"submitted {total} jobs in {elapsed:.1f}s ({total / elapsed:.0f}/s)")
    print(
        f"  accepted (202): {statuses[202]}   queue full (429): {statuses[429]}   "
        f"database busy (503): {statuses[503]}   other: "
        f"{total - statuses[202] - statuses[429] - statuses[503]}"
    )
    watch_until_drained(client, args.interval)
    print("drained")


if __name__ == "__main__":
    main()
