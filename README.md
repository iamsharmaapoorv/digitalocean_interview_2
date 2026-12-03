# jobq

A REST API backed by an asynchronous job queue. It accepts work submissions, executes them
with configurable retry and timeout semantics, and exposes the full job lifecycle to callers.
The task it was built for is in [GOAL.md](GOAL.md).

- Live: https://apoorv-jobq-cmgfw.ondigitalocean.app (Swagger UI at `/docs`)
- Design, diagrams and delivery guarantees: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- Demo script and interview Q&A: [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md)

## Run it locally

The only prerequisites are Docker and `make`.

```sh
make up                                   # postgres, migrations, api on :8080, one worker
docker compose up -d --scale worker=3     # more workers; the API is untouched
make test                                 # full suite against a real Postgres
make lint                                 # ruff and mypy
make down                                 # stop and delete the data
```

`scripts/demo.sh` runs a five-step demo against it (one job, 50 jobs, a delayed job,
5,000 jobs with the queue depth, the dead-letter store).

Swagger UI is at http://localhost:8080/docs. Click **Authorize** and enter the API key
(`dev-key` locally). Every `/v1/*` route and `/metrics` needs the `X-API-Key` header;
`/healthz`, `/readyz` and `/healthz/backlog` do not.

```sh
curl -X POST localhost:8080/v1/jobs -H 'X-API-Key: dev-key' -H 'Content-Type: application/json' \
  -d '{"type":"echo","payload":{"hello":"world"}}'
# 202 {"id":"...","status":"queued",...}
curl localhost:8080/v1/jobs/<id> -H 'X-API-Key: dev-key'
```

## API

| Method and path | Purpose |
| --- | --- |
| `POST /v1/jobs` | Submit a job. Returns 202 and the id at once. `Idempotency-Key` header makes a retry return the same job. 429 when the queue is full. |
| `GET /v1/jobs/{id}` | Status, attempt count, last error, result. |
| `POST /v1/jobs/{id}/cancel` | Cancel a job that is not running (409 if it is). |
| `GET /v1/queue/depth` | Ready, scheduled, running, dead-lettered, age of the oldest ready job. |
| `POST /v1/queue/drain?type=` | Cancel every waiting job, optionally of one type. |
| `POST /v1/queue/pause`, `/resume` | Stop and restart claiming. Submissions are still accepted. |
| `GET /v1/dead-letters` | Jobs that ran out of retries, with the reason. |
| `POST /v1/dead-letters/{id}/requeue` | Give a dead-lettered job a fresh retry budget. |
| `POST/GET/PATCH/DELETE /v1/schedules` | Cron schedules (five fields, UTC). |
| `GET /metrics`, `GET /v1/queue/stats` | Prometheus text and the same figures as JSON. |
| `GET /healthz`, `/readyz`, `/healthz/backlog` | Liveness, database reachable, workers keeping up. |

A submission, with every field except `type` optional:

```json
{
  "type": "flaky",
  "payload": {"fail_times": 2},
  "priority": 5,
  "max_retries": 3,
  "timeout_seconds": 30,
  "backoff": {"base_seconds": 1, "cap_seconds": 60, "jitter": true},
  "run_at": "2026-12-03T10:00:00Z"
}
```

Built-in job types for demos: `echo`, `sleep` (`{"seconds": n}`), `flaky`
(`{"fail_times": n}`), `fail` (`{"permanent": true}` skips the retries). A real job type
is an async function registered in a module named in `JOBQ_HANDLER_MODULES`; see
`src/jobq/handlers/builtin.py`.

## Worker configuration

All settings are `JOBQ_*` environment variables, defined in `src/jobq/config.py`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `JOBQ_WORKER_CONCURRENCY` | 10 | Jobs one worker process runs at a time. |
| `JOBQ_WORKER_POLL_INTERVAL_SECONDS` | 1 | Pause between polls when the queue is empty. |
| `JOBQ_WORKER_LEASE_GRACE_SECONDS` | 15 | A lease lasts the job's timeout plus this. After it, the job is presumed abandoned. |
| `JOBQ_WORKER_SHUTDOWN_GRACE_SECONDS` | 25 | On SIGTERM, how long running jobs get to finish before being handed back. |
| `JOBQ_WORKER_REAP_INTERVAL_SECONDS` | 5 | How often each worker looks for abandoned jobs. |
| `JOBQ_WORKER_SCHEDULE_INTERVAL_SECONDS` | 5 | How often each worker enqueues due cron ticks. |
| `JOBQ_WORKER_HEARTBEAT_INTERVAL_SECONDS` | 10 | A worker silent for three intervals stops counting as capacity. |
| `JOBQ_WORKER_DB_POOL_SIZE` | 4 | Postgres connections per worker. |
| `JOBQ_WORKER_HEALTH_PORT` | 8081 | Liveness endpoint; 0 turns it off. |
| `JOBQ_HANDLER_MODULES` | `jobq.handlers.builtin` | Comma-separated modules that register handlers. |

API-side limits: `JOBQ_MAX_PENDING` (10000; 429 beyond it), `JOBQ_API_DB_POOL_SIZE` (5),
`JOBQ_API_DB_ACQUIRE_TIMEOUT_SECONDS` (2; 503 beyond it), `JOBQ_MAX_BODY_BYTES` (256 KiB),
`JOBQ_BACKLOG_MAX_AGE_SECONDS` (60).

## Delivery guarantee

At-least-once. An accepted job runs until it succeeds, is dead-lettered or is cancelled.
It can run more than once (a worker dies mid-job, or stalls past its lease), but never
more than `max_retries + 1` times, and every execution is a row in `job_attempts`.
Suspected duplicates (`lease_expired`) and confirmed ones (`stale_settle`) are counted
in `/metrics`. Handlers get a stable `ctx.job_id` to make side effects idempotent.
Details: [ARCHITECTURE.md](docs/ARCHITECTURE.md#delivery-guarantee-at-least-once).

## Deployment and CI/CD

`.github/workflows/ci.yml` runs on every push: lint, type-check and the full test suite
against Postgres. On `main`, if that passes, it moves the `release` branch to the tested
commit and deploys `.do/app.yaml` to DigitalOcean App Platform (`scripts/deploy.sh`), which builds the
Dockerfile from that branch. The deployment runs the `migrate` job first, and the
pipeline ends with a smoke test (`scripts/smoke.py`) that submits a real job to the live
URL and waits for a worker to finish it.

The app has three components sharing one image and one Postgres:

- `api`: web service, 2 to 4 instances, autoscaled by App Platform on requests per second.
- `worker`: no inbound traffic, 1 to 4 instances, scaled on queue backlog (below).
- `migrate`: pre-deploy job.

Repository secrets used: `DIGITALOCEAN_ACCESS_TOKEN`, `JOBQ_API_KEY`.

## Scaling and sudden spikes

**The API and the workers scale separately**, because they only meet in Postgres.

- *API tier:* App Platform adds instances when requests per second per instance pass 50.
- *Worker tier:* App Platform cannot autoscale a component that takes no requests, so
  `scripts/autoscale.py` does it. Every minute
  (`.github/workflows/autoscale.yml`) it reads `/v1/queue/stats`, computes how many
  workers would clear the backlog in a minute at 70% utilization (`src/jobq/scaling.py`,
  a pure function with unit tests), and changes only the worker's instance count. It
  scales up at once and down one step at a time after a 15-minute cooldown. GitHub's
  cron is best-effort (and has not been reliable on this repo so far), so a check can
  be late; the workflow can also be run by hand. A new worker then takes about a
  minute to start.

What absorbs a spike before more workers arrive:

1. **The queue itself.** Submitting is one INSERT, far cheaper than running the job. A
   burst is stored and worked off; callers already have their 202.
2. **Admission control.** Past `JOBQ_MAX_PENDING` waiting jobs, `POST /v1/jobs` answers
   429 with `Retry-After`. The limit is soft by up to a second of submissions.
3. **Bounded database pools.** A request that cannot get a connection within two seconds
   gets 503 with `Retry-After` instead of queueing without limit.
4. **Jittered backoff**, so a failed burst does not come back as a second burst.
5. **`/healthz/backlog`**, which fails when the oldest ready job is over 60 s old. An
   uptime check watches it.

Measured locally (`scripts/load.py --profile spike --jobs 2000 --job-seconds 0.1`): the
API accepted 2,000 jobs in 2.3 s (about 880/s) with no 429 or 503. One worker drained
them in about 30 s; three workers in about 6 s.

## What breaks first under load

In order, with what to do about each:

1. **Worker capacity.** Jobs wait; nothing fails. Seen as `jobq_queue_oldest_ready_age_seconds`
   rising and `jobq_worker_utilization` at 1. Add workers.
2. **Postgres connections.** The dev database allows 25. The spec budgets 2 per instance,
   so 4 API + 4 worker instances use 16. Past that, new instances cannot connect. Move
   to a managed cluster with a PgBouncer pool before raising the instance limits.
3. **Claim contention.** Many workers polling one index. `SKIP LOCKED` keeps them from
   blocking each other, and each claim takes a batch, but past a few thousand claims per
   second Postgres CPU is the limit. Bigger batches, then partitioning by job type.
4. **Table growth.** Finished jobs are never deleted. The claim index only covers
   waiting rows so claims stay fast, but storage grows and stats queries slow down. A
   retention job is the first thing I would add.
5. **The stats queries.** Percentiles are computed from `job_attempts` on demand and
   cached for 5 s. At high volume they should move to pre-aggregated counters.

## Alternative: Kubernetes (DOKS) instead of App Platform

The same image would run as two Deployments (`api`, `worker`), a migration Job and a
managed Postgres.

| | App Platform (chosen) | Kubernetes (DOKS) |
| --- | --- | --- |
| Operations | No cluster to run. Builds, TLS, load balancer, rollbacks and probes come with it. | You own the cluster, ingress, certificates, upgrades and node pools. |
| Worker autoscaling | Not built in for workers; needs the external scaler in this repo, reacting in minutes. | KEDA scales on a Postgres query (queue depth) in seconds, including to zero. |
| Scheduling control | Fixed instance sizes, no placement control. | Node pools, pod disruption budgets, priority classes, spot-style pools for workers. |
| Graceful shutdown | Termination grace is capped. | `terminationGracePeriodSeconds` can match the longest job. |
| Observability | Platform logs and basic metrics; `/metrics` needs an external scraper. | Prometheus, Grafana and alerting in-cluster, scraping `/metrics` directly. |
| Cost | About $43 a month at rest for this app. | Nodes plus a load balancer plus managed Postgres: higher floor, cheaper per unit at scale. |
| Time to first deploy | One YAML file. | Manifests or a Helm chart, ingress, secrets management, CI credentials. |

**When to switch:** when worker scaling needs to react in seconds, when jobs run longer
than the platform's termination grace, when the worker fleet is big enough that node
pools are cheaper than per-instance pricing, or when the team already runs Kubernetes.
Nothing in the code would change: the worker already handles SIGTERM, exposes liveness
and reports the metric a KEDA scaler would query.

## Cost

At rest: 2 API instances and 1 worker at $12 each, plus the $7 dev database, about $43
a month. At the autoscaling ceiling (4 + 4 instances) about $103. Uptime checks are $1
each.

## Known limits and what I would do next

- **Dev database, not a managed cluster.** The team account was at its database limit.
  No standby node, no point-in-time recovery, 25 connections. This is the one thing to
  change before calling it production.
- **One shared API key.** Fine for a single caller; per-client keys and rate limits next.
- **No retention job** for finished jobs and attempt history.
- **No per-tenant fairness.** One caller can fill the queue for everyone.
- **Running jobs cannot be cancelled.** It would need a cooperative cancel signal.
- **Worker autoscaling reacts in minutes** (see the Kubernetes comparison).
- Next: OpenTelemetry traces linking a submission to its attempts, a webhook on
  completion so callers need not poll, and payload encryption at rest.
