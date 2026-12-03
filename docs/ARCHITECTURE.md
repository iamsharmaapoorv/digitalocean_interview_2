# Architecture

## The system in one picture

```mermaid
flowchart LR
    client([Client])

    subgraph app["DigitalOcean App Platform"]
        direction TB
        lb[Load balancer]
        api["api service<br/>FastAPI, 2 to 4 instances<br/>scales on requests per second"]
        worker["worker component<br/>1 to 4 instances, 10 jobs each<br/>scales on queue backlog"]
        migrate["migrate job<br/>runs before each deployment"]
    end

    pg[("PostgreSQL<br/>jobs, job_attempts, dead_letters,<br/>schedules, workers, queue_control")]

    gha["GitHub Actions<br/>test, deploy, autoscale"]
    uptime["Uptime checks<br/>/readyz and /healthz/backlog"]

    client -- "POST /v1/jobs: 202 + id" --> lb --> api
    client -- "GET /v1/jobs/{id}" --> lb
    api -- "INSERT job, read status" --> pg
    worker -- "claim: FOR UPDATE SKIP LOCKED" --> pg
    worker -- "settle: result, retry or dead letter" --> pg
    worker -- "reap expired leases,<br/>enqueue cron ticks, heartbeat" --> pg
    migrate --> pg
    gha -- "deploy spec" --> app
    gha -- "read /v1/queue/stats,<br/>set worker instance count" --> app
    uptime --> lb
```

The API and the workers never talk to each other. Both talk only to Postgres, which is
the queue, the result store and the dead-letter store. That is what lets the two tiers
scale, deploy and fail independently.

## Life of a job

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant P as Postgres
    participant W as Worker

    C->>A: POST /v1/jobs (type, payload, retry policy)
    A->>P: INSERT INTO jobs ... (status queued)
    P-->>A: committed
    A-->>C: 202 Accepted + job id
    loop every poll, up to its free slots
        W->>P: claim (SKIP LOCKED): status running, attempt + 1, lease set
    end
    P-->>W: job
    W->>W: run handler under a timeout
    alt handler returned
        W->>P: complete, only if this worker still holds the lease
    else handler failed or timed out, retries left
        W->>P: status failed, run_at = now + backoff with jitter
    else no retries left, or PermanentError
        W->>P: status dead_lettered + row in dead_letters (one statement)
    end
    C->>A: GET /v1/jobs/{id}
    A->>P: SELECT
    A-->>C: status, attempt, last_error, result
```

## Job states

```mermaid
stateDiagram-v2
    [*] --> queued: submit (202)
    queued --> running: claimed by a worker
    running --> succeeded: handler returned
    running --> failed: error, timeout, shutdown or lost worker, retries left
    failed --> running: claimed again after the backoff
    running --> dead_lettered: retries exhausted or PermanentError
    queued --> cancelled: cancel or drain
    failed --> cancelled: cancel or drain
    dead_lettered --> queued: operator requeue (attempts reset)
    succeeded --> [*]
    cancelled --> [*]
```

`failed` is not terminal. It means "the last attempt failed and a retry is scheduled".
The terminal states are `succeeded`, `dead_lettered` and `cancelled`.

A running job cannot be cancelled: the worker executing it would not find out, and
reporting it as cancelled while its side effects carry on would be a lie.

## Why Postgres is the queue

A separate broker (Redis, RabbitMQ, SQS) would add a second system that has to agree
with the database about what happened to each job. The two usual failure modes of that
design are "committed in the database but never published" and "published but the
database write rolled back". With the queue in Postgres:

- **Submitting is one transaction.** The API answers 202 only after the row is
  committed, so an accepted job exists.
- **Every transition is one statement**, guarded by the state it expects. The loser of
  any race matches zero rows.
- **Status, history, results and dead letters are plain SQL**, with no second store to
  reconcile.

The price is throughput: Postgres will not match a dedicated broker. For this workload
(jobs that take from milliseconds to minutes, thousands per minute rather than per
second) that is the right trade. See "What breaks first under load" in the README for
where the ceiling is and what to change when it is reached.

## The mechanics that make it correct

### Claiming: `FOR UPDATE SKIP LOCKED`

A worker claims up to as many jobs as it has free slots, in one statement
(`_CLAIM` in `src/jobq/store/postgres.py`). `SKIP LOCKED` makes concurrent workers pick
disjoint rows instead of waiting on each other. The same statement sets the status,
increments `attempt`, sets the lease and writes the `job_attempts` row, so a claim is
never half done. Order is `priority DESC, run_at, id`, served by a partial index that
only covers claimable rows, so it stays small however many finished jobs exist.

### Leases and the reaper

A claim gives the worker a lease that expires at `timeout + grace` (15 s by default) on
the database's clock. A worker that crashes simply never reports back. Every worker
runs a reaper every few seconds that finds `running` jobs with an expired lease and
treats each as a failed attempt: retry with backoff, or dead-letter if the retry budget
is spent. There is no leader to elect: row locks keep two reapers off the same job.

### Fencing

A result is accepted only `WHERE status = 'running' AND locked_by = <this worker> AND
attempt = <this attempt>`. A worker that stalled, lost its lease and then woke up
matches zero rows: its result is discarded, the attempt is flagged `stale_settle`, and
the job's state is untouched.

### Retries: capped exponential backoff with full jitter

`delay = uniform(0, min(cap, base * 2^(attempt - 1)))`, or the ceiling itself if the
caller turns jitter off (`src/jobq/domain/backoff.py`). Jitter matters when a downstream
outage fails a thousand jobs in the same second: without it they would all come back in
the same second too. One function, `decide_after_failure`, makes the retry-or-dead-letter
decision for every kind of failure, including jobs recovered by the reaper.

### Timeouts

The handler runs under `asyncio.timeout(job.timeout_seconds)`. On expiry the handler is
cancelled and the attempt is recorded as `timed_out`. A handler that blocks the event
loop cannot be cancelled this way; that case is covered by the worker's liveness
endpoint (the platform restarts the container) and then by the lease.

### Graceful shutdown

On SIGTERM a worker stops claiming, gives running jobs a grace period to finish, then
cancels the rest and hands them back as a failed attempt (`interrupted`), so another
worker picks them up at once instead of after the lease runs out. This is what makes
deployments and scale-downs safe.

### Delayed and cron jobs

`run_at` on a submit delays a job. A schedule (`/v1/schedules`) holds a five-field cron
expression in UTC and a job template. Every worker runs the scheduler: it locks due
schedule rows with `SKIP LOCKED`, inserts one job per tick and advances `next_run_at`
in the same transaction. A unique index on `(schedule_id, scheduled_for)` is a second
guarantee that a tick is enqueued once. A schedule that fell behind (no worker was
running) fires once and skips to the next future tick rather than replaying every one
it missed.

## Delivery guarantee: at-least-once

**A job that was accepted runs until it succeeds, is dead-lettered or is cancelled. It
may run more than once. It is never silently dropped.**

### When a job runs twice

Exactly-once execution is impossible when the handler has side effects outside the
database: the worker can always die between the side effect and recording it. The cases:

1. **The worker dies or is killed mid-job** (crash, out of memory, node failure). The
   lease expires and the job is retried. Whatever the first run did before dying has
   happened.
2. **The worker stalls** past its lease (a blocked event loop, a long pause) and then
   finishes. Another worker has already rerun the job. The late result is rejected.
3. **The worker finishes but cannot record the result** because Postgres is unreachable
   for longer than the settle retries (about four seconds). The lease expires and the
   job reruns.

### How duplicates are bounded

`attempt` is incremented when a job is claimed, not when it completes. An execution
that kills its worker still counts. A job therefore executes at most `max_retries + 1`
times, whatever the mix of failures, crashes and timeouts (an operator requeue from the
dead-letter store grants a fresh budget deliberately).

### How duplicates are detected

- `job_attempts` has one row per execution: which worker, when, how it ended. A job
  with more than one attempt has, by definition, been delivered more than once.
- An attempt that ended as `lease_expired` is a **suspected** duplicate: the worker
  vanished, and nobody knows how far it got.
- An attempt flagged `stale_settle` is a **confirmed** duplicate: the worker did finish
  the work, after the job had been given to someone else.
- Both are exported: `jobq_attempts{outcome="lease_expired"}` and `jobq_stale_settles`
  in `/metrics`, and a `stale_result_discarded` log line with the job id.

### What a handler should do about it

Handlers receive `ctx.job_id` (stable across attempts) and `ctx.attempt`. Make the side
effect idempotent with the job id: use it as the idempotency key of the payment call,
the unique key of the row you insert, the name of the file you write.

On the submitting side, the `Idempotency-Key` header makes a retried `POST /v1/jobs`
return the original job instead of creating a second one.

## Why jobs are not lost

| Failure | What happens |
| --- | --- |
| API instance dies after the INSERT, before the 202 | The job exists. The client retries; with an `Idempotency-Key` it gets the same job back. |
| API instance dies before the INSERT | Nothing was accepted; the client sees an error and retries. |
| All API instances are down | Workers keep running what is queued. Nothing is lost; nothing new is accepted. |
| Worker dies mid-job | Lease expires, the reaper reschedules the job. |
| Worker is stopped for a deployment or scale-down | It finishes or hands back its jobs first. |
| All workers are down | Jobs wait in Postgres. `/healthz/backlog` starts failing. |
| Postgres is unreachable | API answers 503 (`/readyz` fails, `/healthz` stays up so nothing is restarted); workers keep polling. Both recover without a restart. |
| Postgres loses data | The one failure this design cannot absorb by itself. Production needs a managed cluster with a standby node and point-in-time recovery. |
| Out of retries | The job goes to the dead-letter store with its error, and can be requeued. |

Each row except the Postgres data-loss one is exercised by a test in
`tests/integration/` or a scenario in [WALKTHROUGH.md](WALKTHROUGH.md).

## Automated, monitored recovery

| Mechanism | Recovers from | How you see it |
| --- | --- | --- |
| Reaper in every worker | Crashed or stalled workers | `expired_leases_reaped` log, `jobq_attempts{outcome="lease_expired"}` |
| Retry with backoff | Transient handler failures | `job_retry_scheduled` log, `jobq_attempts{outcome="failed"}` |
| Dead-letter store and requeue | Poison jobs | `jobq_dead_letter_ratio`, `GET /v1/dead-letters` |
| Readiness and liveness probes | Unreachable database, hung process | App Platform takes the instance out of rotation, or restarts it |
| Worker liveness endpoint | A worker with a stuck event loop | Container restart, `RESTART_COUNT` alert |
| Connection pool reconnects | Database restarts and failovers | `database_unavailable` and `claim_failed` logs, then silence |
| Failed deployment | A bad release | App Platform keeps the previous deployment; `DEPLOYMENT_FAILED` alert |
| Uptime check on `/healthz/backlog` | Workers not keeping up | Email alert when the oldest ready job is over 60 s old |

## Code layout

```
src/jobq/
  domain/        Pure logic, no I/O: the job model, backoff, the retry decision, cron
  store/         PostgresJobStore: every SQL statement and every state transition
  handlers/      HandlerRegistry (job type -> async function) and the built-in handlers
  worker/        Worker (claim, run, settle, shut down), periodic chores, liveness
  api/           FastAPI app factory, one router per resource, schemas, auth
  observability/ JSON logging and the Prometheus renderer
  scaling.py     How many workers the backlog calls for (pure)
  config.py      Every setting, read from JOBQ_* environment variables
migrations/      SQL, applied in order by jobq-migrate
scripts/         smoke test, load generator, autoscaler, demo helpers
tests/           unit (no I/O) and integration (real Postgres, real workers)
```

### Design principles, where they show

- **Single responsibility.** The domain decides (should this retry?), the store
  persists (one statement per transition), the worker orchestrates, the API translates
  HTTP. The retry decision can be unit-tested without a database, and the store without
  a worker.
- **Open/closed.** A new job type is a new function registered in a module listed in
  `JOBQ_HANDLER_MODULES`. Nothing in the worker or the API changes.
- **Dependency inversion.** The worker depends on a `JobQueue` protocol and takes its
  random source as a parameter. Tests pass a store wrapper that fails on demand
  (`Blip` in `tests/integration/test_worker.py`) and a seeded RNG.
- **Interface segregation.** `JobQueue` lists only the eight operations a worker needs,
  not everything the store can do.
- **DRY.** One fencing clause shared by all three settle statements. One
  `decide_after_failure` for worker-reported failures and reaped leases. One `JobSpec`
  schema for submissions and schedules. One periodic-task helper for reaper, scheduler
  and heartbeat.
- **YAGNI.** No ORM, no broker, no leader election, no plugin framework, no metrics
  library: SQL in one file, a dict of handlers, a small Prometheus renderer. No
  retention job and no per-tenant fairness yet, because nothing asked for them; both are
  listed under further work in the README.
