# Demo walkthrough

A script to present from. Every scenario below was run against the local stack and the
output shown is what it printed. The stale-result case is the one exception: it is shown
with a test, because it needs a worker to stall on purpose.

## Before you start

```sh
make up && docker compose up -d --scale worker=2    # api on :8080, two workers
source scripts/demo-lib.sh                          # helpers: submit, show, depth, call, code
```

For the deployed app instead:

```sh
export JOBQ_URL=https://apoorv-jobq-cmgfw.ondigitalocean.app
export JOBQ_API_KEY=$(grep '^JOBQ_API_KEY=' ../.env | cut -d= -f2-)
source scripts/demo-lib.sh
```

In Swagger (`/docs`): click **Authorize**, paste the key, then every route works. Without
it every `/v1` route answers `401 missing or invalid API key`.

## The five-step demo in one command

```sh
scripts/demo.sh        # all five steps, pausing for Enter between them
scripts/demo.sh 4      # only one step
```

| Step | What it does | What to point at |
| --- | --- | --- |
| 1 | Submits one job, fetches its status at once and two seconds later. | 202 and an id immediately; `queued`, then `succeeded` with the result. |
| 2 | Submits 50 one-second jobs, fetches all 50 statuses. | All `queued` at first, all `succeeded` a few seconds later. |
| 3 | Submits a job with `run_at` eight seconds ahead. | `queued` until it is due, then `succeeded`. |
| 4 | Submits 5,000 jobs, prints the queue depth every three seconds. | All 5,000 accepted; `ready` falls as the workers drain it; p50 and p95 latency at the end. |
| 5 | Sends two jobs to the dead-letter store, then lists it. | One `permanent_error` after 1 attempt, one `retries_exhausted` after 2. |

It runs against the local stack unless `JOBQ_URL` and `JOBQ_API_KEY` are set (see
above). Locally, with two workers, the whole run takes about a minute.

## 1. The pitch (one minute)

"It is a job queue where Postgres is the queue, the result store and the dead-letter
store. The API inserts a row and answers 202. Workers claim rows with
`FOR UPDATE SKIP LOCKED`, run a handler under a timeout, and record the outcome. The API
and workers never talk to each other, so they scale and fail independently. The
guarantee is at-least-once, with duplicates bounded by the retry budget and visible in
the attempt history."

Show the first diagram in [ARCHITECTURE.md](ARCHITECTURE.md).

## 2. Codebase tour (three minutes)

Follow one job through the code, in this order:

1. `src/jobq/api/routes/jobs.py`: `POST /v1/jobs`. Auth, admission control (429), the
   idempotency key, then `store.enqueue`. Returns 202.
2. `src/jobq/store/postgres.py`: `_CLAIM`. One statement: pick rows with `SKIP LOCKED`,
   mark them running, bump `attempt`, set the lease, write the attempt row.
3. `src/jobq/worker/runner.py`: `Worker`. Claims up to its free slots, runs the handler
   under `asyncio.timeout`, settles. Also the reaper, scheduler and heartbeat chores.
4. `src/jobq/domain/retry.py` and `backoff.py`: the retry-or-dead-letter decision and
   the jittered delay. Pure functions, unit-tested without a database.
5. `src/jobq/handlers/`: the registry. A new job type is one function.
6. `src/jobq/scaling.py` and `scripts/autoscale.py`: how many workers the backlog needs.
7. `.do/app.yaml` and `.github/workflows/ci.yml`: three components, test then deploy.

## 3. Sunny day

```sh
id=$(submit '{"type":"echo","payload":{"hello":"world"}}'); sleep 2; show $id
# {"type":"echo","status":"succeeded","attempt":1,"result":{"hello":"world"},"last_error":null}
```

Delayed job (`run_at` four seconds ahead; on Linux use `date -u -d '+4 seconds'`):

```sh
at=$(date -u -v+4S +%Y-%m-%dT%H:%M:%SZ)
id=$(submit "{\"type\":\"echo\",\"run_at\":\"$at\"}"); show $id; sleep 6; show $id
# status "queued", then status "succeeded"
```

Cron schedule, every minute:

```sh
call POST /v1/schedules '{"name":"demo","cron":"* * * * *","type":"echo"}' | jq '{id, next_run_at}'
docker compose logs worker | grep scheduled_jobs_enqueued     # after the minute turns
call DELETE /v1/schedules/<id>
```

Metrics: `call GET /metrics | grep -E 'jobq_(workers|worker_utilization|job_latency|dead_letter_ratio)'`.

## 4. Rainy day

Fails twice, succeeds on the third attempt:

```sh
id=$(submit '{"type":"flaky","payload":{"fail_times":2},"backoff":{"base_seconds":0.5}}')
show $id; sleep 4; show $id
# {"status":"failed","attempt":2,...}   "failed" means a retry is scheduled
# {"status":"succeeded","attempt":3,"result":{"succeeded_on_attempt":3},...}
```

Timeout, then dead letter once the retries run out:

```sh
id=$(submit '{"type":"sleep","payload":{"seconds":10},"timeout_seconds":1,"max_retries":1}')
sleep 6; show $id
# {"status":"dead_lettered","attempt":2,"last_error":"timed out after 1s",...}
```

An error that can never succeed skips the retries:

```sh
id=$(submit '{"type":"fail","payload":{"permanent":true}}'); sleep 2; show $id
# {"status":"dead_lettered","attempt":1,"last_error":"PermanentError: this job can never succeed",...}
```

Dead-letter store and requeue:

```sh
call GET /v1/dead-letters | jq -c '.items[] | {job: .job.id, reason, error}'    # retries_exhausted, permanent_error
call POST /v1/dead-letters/$id/requeue | jq -c '{status, attempt}'  # {"status":"queued","attempt":0}
code POST /v1/dead-letters/$id/requeue                              # 409: already requeued
```

## 5. Corner cases

| Case | Command | Result |
| --- | --- | --- |
| Duplicate submit | `submit '{"type":"echo"}' key-1` twice | Same job id both times. |
| Pause | `call POST /v1/queue/pause`, then submit | 202; the job stays `queued`. |
| Cancel a waiting job | `call POST /v1/jobs/$id/cancel` | `cancelled`. Repeating it is 200. |
| Drain | `call POST /v1/queue/drain` | `{"cancelled": N}`. Then `call POST /v1/queue/resume`. |
| Cancel a running job | submit `sleep` 10 s, cancel after 2 s | 409 "job is running and can no longer be cancelled". |
| Malformed id | `code GET /v1/jobs/not-a-uuid` | 422. |
| Unknown job type | `code POST /v1/jobs '{"type":"nope"}'` | 422. |
| No API key | `curl -i $JOBQ_URL/v1/queue/depth` | 401. |

Queue full:

```sh
JOBQ_MAX_PENDING=5 docker compose up -d api && call POST /v1/queue/pause
for i in 1 2 3 4 5 6 7 8; do code POST /v1/jobs '{"type":"echo"}'; done
# 202 six times, then 429 with "retry-after: 5" and
# "the queue is full (6 jobs pending); retry later"
call POST /v1/queue/drain; call POST /v1/queue/resume; docker compose up -d api
```

The limit is soft: the depth is cached for a second, which is why the sixth got in.

Stale result (a worker outlives its lease and reports late):

```sh
make test ARGS="-k outlived_its_lease"
```

The late result is discarded, the attempt is flagged `stale_settle`, and the job's
state is whatever the second worker made it.

## 6. Disaster recovery

**Kill a worker mid-job.**

```sh
id=$(submit '{"type":"sleep","payload":{"seconds":5},"timeout_seconds":10}'); sleep 2
docker kill -s KILL $(docker compose ps -q worker | head -1)   # if it was the idle one, kill the other
show $id            # still "running": nobody knows the worker died
sleep 30; show $id  # attempt 2, succeeded on the surviving worker
```

The lease (timeout 10 s + grace 15 s) expires, a reaper in the other worker records the
attempt as `lease_expired` and reschedules it. Bring the worker back with
`docker compose up -d --scale worker=2`.

**Stop a worker gracefully** (what a deployment or scale-down does).

```sh
id=$(submit '{"type":"sleep","payload":{"seconds":3}}'); sleep 1; docker compose stop worker
docker compose logs worker | grep -E 'worker_draining|worker_stopped'; show $id
# the job finished before the worker exited: succeeded, attempt 1
docker compose up -d --scale worker=2
```

**Kill the API.**

```sh
id=$(submit '{"type":"sleep","payload":{"seconds":5}}'); docker compose kill api
code GET /v1/jobs/$id          # 000: nothing is listening
docker compose up -d api; sleep 6; show $id   # succeeded: the worker never noticed
```

On App Platform the platform restarts the instance, and there are at least two.

**Database outage.**

```sh
id=$(submit '{"type":"sleep","payload":{"seconds":3}}'); docker compose stop postgres
code GET /healthz; code GET /readyz; code POST /v1/jobs '{"type":"echo"}'   # 200, 503, 503
docker compose start postgres; sleep 8
code GET /readyz; code POST /v1/jobs '{"type":"echo"}'; show $id            # 200, 202, succeeded
```

Liveness stays up so nothing is restarted for a fault that a restart would not fix.
The in-flight job still succeeded because the worker retries recording a result. No
container restarted; the pools reconnected. Logs show `claim_failed`,
`database_unavailable` and `readiness_failed` during the gap.

## 7. Scaling demo

```sh
docker compose up -d --scale worker=1
python3 scripts/load.py http://localhost:8080 --profile spike --jobs 2000 --job-seconds 0.1
docker compose up -d --scale worker=3     # same again
```

| Workers | 2,000 jobs accepted in | Drained in | 429 / 503 |
| --- | --- | --- | --- |
| 1 | 2.3 s | about 30 s | 0 / 0 |
| 3 | 2.2 s | about 6 s | 0 / 0 |

The API container was the same single instance in both runs: worker capacity changed,
the API tier did not. On App Platform the same thing is `scripts/autoscale.py` changing
only the worker's `instance_count`.

## 8. Questions to expect

**Why Postgres and not Redis, RabbitMQ or SQS?** One system, so no "written to the
database but not published" gap. Submission is one transaction and every state change is
one guarded statement. It will not match a broker's throughput; for jobs that take
milliseconds to minutes it does not need to. I would move when claims per second, not
job duration, become the limit.

**How do two workers not take the same job?** `FOR UPDATE SKIP LOCKED` in the claim. A
locked row is skipped, not waited on.

**A worker dies mid-job. What happens?** Its lease expires, a reaper in any other worker
turns that into a failed attempt, and the normal retry path takes over. No leader.

**The dead worker was only slow and comes back. Now what?** Fencing: a result is
accepted only if the job is still running, locked by that worker, on that attempt.
Otherwise zero rows match, the result is dropped and the attempt is flagged.

**Is it exactly-once?** No, and it cannot be when handlers have outside side effects.
It is at-least-once, at most `max_retries + 1` executions, each one recorded. Handlers
use the job id as their idempotency key.

**Can a job be lost?** Not after the 202: the row is committed first. The remaining
risk is Postgres losing data, which needs a managed cluster with a standby.

**Why is `failed` not terminal?** It means "last attempt failed, retry scheduled". The
terminal states are succeeded, dead-lettered and cancelled.

**Why jitter?** A downstream outage fails many jobs in the same second. Without jitter
they all retry in the same second and repeat the outage.

**How is a spike handled?** The queue absorbs it (an INSERT is cheap), 429 past the
pending limit, 503 instead of unbounded waiting for connections, and the worker scaler
adds capacity. See "Scaling and sudden spikes" in the README.

**What breaks first?** Worker capacity, then Postgres connections (25 on the dev
database), then claim contention, then table growth.

**How do workers scale separately from the API?** Separate App Platform components. The
API autoscales on requests per second. Workers scale on backlog through the scheduled
scaler, because App Platform has no autoscaling signal for workers.

**Why not Kubernetes?** Less to operate for this size. KEDA would scale workers in
seconds rather than minutes; that is the main reason to switch. The README has the table.

**How do cron jobs not fire twice with several workers?** The schedule row is locked
while its tick is enqueued and `next_run_at` advances in the same transaction, with a
unique index on (schedule, tick) behind it.

**What about a handler that blocks the event loop?** The timeout cannot cancel it. The
worker's liveness endpoint stops answering, the platform restarts it, the lease expires
and the job retries.

**What would you do with another week?** Managed Postgres with a connection pool, a
retention job, per-client keys and rate limits, traces, completion webhooks.

**Where did you deviate from your plan?** A dev database instead of a managed cluster
(account limit), App Platform builds from a `release` branch instead of a registry image
(the registry is shared), and expired leases go through the normal failed-then-backoff
path rather than straight back to queued.
