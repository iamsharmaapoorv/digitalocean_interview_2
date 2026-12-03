"""Scale the worker component of the App Platform app to match the queue backlog.

App Platform can autoscale a service on request load, but it has no signal for a worker
that takes no requests. This script is that signal: it reads the queue's own statistics,
asks `jobq.scaling` how many workers they call for, and changes only the worker's
instance count. The API tier is left alone, which is the point: the two scale separately.

Run by .github/workflows/autoscale.yml every few minutes, or by hand:

    DIGITALOCEAN_ACCESS_TOKEN=... JOBQ_API_KEY=... PYTHONPATH=src python scripts/autoscale.py

Set DRY_RUN=1 to print the decision without applying it.
"""

from __future__ import annotations  # keeps the script runnable on older Pythons

import json
import os
import urllib.request
from datetime import UTC, datetime
from typing import Any

from jobq.scaling import ScalingPolicy, desired_workers, next_worker_count

DO_API = "https://api.digitalocean.com/v2"
APP_NAME = os.environ.get("DO_APP_NAME", "apoorv-jobq")
WORKER_COMPONENT = "worker"


def call(method: str, url: str, headers: dict[str, str], body: Any = None) -> Any:
    request = urllib.request.Request(
        url,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json", **headers},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read())


def seconds_since(timestamp: str) -> float:
    then = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    return (datetime.now(UTC) - then).total_seconds()


def main() -> None:
    do_headers = {"Authorization": f"Bearer {os.environ['DIGITALOCEAN_ACCESS_TOKEN']}"}
    apps = call("GET", f"{DO_API}/apps?per_page=200", do_headers)["apps"]
    app = next(a for a in apps if a["spec"]["name"] == APP_NAME)
    if app.get("in_progress_deployment") or app.get("pending_deployment"):
        print("a deployment is in progress; leaving the worker count alone")
        return

    worker = next(w for w in app["spec"]["workers"] if w["name"] == WORKER_COMPONENT)
    current = int(worker.get("instance_count", 1))
    policy = ScalingPolicy(
        min_workers=int(os.environ.get("MIN_WORKERS", "1")),
        max_workers=int(os.environ.get("MAX_WORKERS", "4")),
    )

    stats = call(
        "GET",
        f"{app['default_ingress']}/v1/queue/stats",
        {"X-API-Key": os.environ["JOBQ_API_KEY"]},
    )
    depth, run_time = stats["depth"], stats["run_seconds"]
    desired = desired_workers(
        ready=depth["ready"],
        running=depth["running"],
        typical_run_seconds=run_time["p50"] if run_time else None,
        policy=policy,
    )
    target = next_worker_count(
        current=current,
        desired=desired,
        seconds_since_last_change=seconds_since(app["last_deployment_active_at"]),
        policy=policy,
    )
    print(
        f"ready={depth['ready']} running={depth['running']} "
        f"oldest_ready_age={depth['oldest_ready_age_seconds']}s "
        f"workers: current={current} desired={desired} applying={target}"
    )
    if target == current:
        return
    if os.environ.get("DRY_RUN"):
        print("dry run: nothing changed")
        return
    # The spec is sent back exactly as it was read, secrets still encrypted, with one
    # number changed. App Platform rolls the worker component to the new count.
    worker["instance_count"] = target
    call("PUT", f"{DO_API}/apps/{app['id']}", do_headers, {"spec": app["spec"]})
    print(f"scaled {WORKER_COMPONENT} from {current} to {target}")


if __name__ == "__main__":
    main()
