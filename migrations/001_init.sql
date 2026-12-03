-- Initial schema. Postgres is both the queue and the result store, so a job exists
-- from the moment its row commits until it is deliberately deleted.

-- Recurring job definitions. The scheduler turns each due tick into one row in `jobs`.
CREATE TABLE schedules (
    id                   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name                 text NOT NULL UNIQUE,
    cron                 text NOT NULL,
    job_type             text NOT NULL,
    payload              jsonb NOT NULL DEFAULT '{}'::jsonb,
    priority             integer NOT NULL,
    max_retries          integer NOT NULL CHECK (max_retries >= 0),
    timeout_seconds      double precision NOT NULL CHECK (timeout_seconds > 0),
    backoff_base_seconds double precision NOT NULL CHECK (backoff_base_seconds >= 0),
    backoff_cap_seconds  double precision NOT NULL CHECK (backoff_cap_seconds >= 0),
    backoff_jitter       boolean NOT NULL,
    enabled              boolean NOT NULL DEFAULT true,
    next_run_at          timestamptz NOT NULL,
    last_enqueued_at     timestamptz,
    created_at           timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX schedules_due ON schedules (next_run_at) WHERE enabled;

CREATE TABLE jobs (
    id                   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    type                 text NOT NULL,
    payload              jsonb NOT NULL DEFAULT '{}'::jsonb,
    status               text NOT NULL DEFAULT 'queued' CHECK (status IN
                             ('queued', 'running', 'succeeded', 'failed', 'dead_lettered', 'cancelled')),
    priority             integer NOT NULL,
    max_retries          integer NOT NULL CHECK (max_retries >= 0),
    timeout_seconds      double precision NOT NULL CHECK (timeout_seconds > 0),
    backoff_base_seconds double precision NOT NULL CHECK (backoff_base_seconds >= 0),
    backoff_cap_seconds  double precision NOT NULL CHECK (backoff_cap_seconds >= 0),
    backoff_jitter       boolean NOT NULL,
    -- Number of times the job has been claimed. Incremented at claim, not at completion,
    -- so an attempt that kills its worker still counts against the retry budget.
    attempt              integer NOT NULL DEFAULT 0,
    -- When the job was first meant to run. Never changes; latency is measured from here.
    scheduled_for        timestamptz NOT NULL DEFAULT now(),
    -- Earliest time the job may next be claimed. Retries move it forward.
    run_at               timestamptz NOT NULL DEFAULT now(),
    locked_by            text,
    lease_expires_at     timestamptz,
    last_error           text,
    result               jsonb,
    idempotency_key      text,
    schedule_id          uuid REFERENCES schedules (id) ON DELETE SET NULL,
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    finished_at          timestamptz,
    -- A job holds a lease exactly while it is running.
    CONSTRAINT jobs_lease_matches_status CHECK (
        (status = 'running') = (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)
    )
);

-- A client retrying a submit with the same key gets the original job back.
CREATE UNIQUE INDEX jobs_idempotency_key ON jobs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- A cron tick is enqueued at most once, however many schedulers race for it.
CREATE UNIQUE INDEX jobs_schedule_tick ON jobs (schedule_id, scheduled_for)
    WHERE schedule_id IS NOT NULL;

-- Matches the ORDER BY of the claim query; covers only rows that can be claimed.
CREATE INDEX jobs_claimable ON jobs (priority DESC, run_at, id)
    WHERE status IN ('queued', 'failed');

-- Lets the reaper find expired leases without scanning the table.
CREATE INDEX jobs_running_lease ON jobs (lease_expires_at) WHERE status = 'running';

-- Feeds the end-to-end latency metric.
CREATE INDEX jobs_succeeded_at ON jobs (finished_at) WHERE status = 'succeeded';

-- One row per claim. This is the execution history: it makes duplicate executions
-- visible and feeds the queue-wait and run-time metrics.
CREATE TABLE job_attempts (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id       uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt      integer NOT NULL,
    worker_id    text NOT NULL,
    eligible_at  timestamptz NOT NULL,
    started_at   timestamptz NOT NULL DEFAULT now(),
    finished_at  timestamptz,
    outcome      text CHECK (outcome IN
                     ('succeeded', 'failed', 'timed_out', 'interrupted', 'lease_expired')),
    error        text,
    -- Set when the worker reported a result after its lease had been taken away.
    stale_settle boolean NOT NULL DEFAULT false
);

CREATE INDEX job_attempts_job ON job_attempts (job_id, attempt);
CREATE INDEX job_attempts_finished_at ON job_attempts (finished_at) WHERE finished_at IS NOT NULL;

-- The dead-letter store. A row is written in the same transaction that marks the job
-- dead_lettered, and stays as history after an operator requeues the job.
CREATE TABLE dead_letters (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id           uuid NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    reason           text NOT NULL CHECK (reason IN ('retries_exhausted', 'permanent_error')),
    error            text,
    attempts         integer NOT NULL,
    dead_lettered_at timestamptz NOT NULL DEFAULT now(),
    requeued_at      timestamptz
);

CREATE UNIQUE INDEX dead_letters_open ON dead_letters (job_id) WHERE requeued_at IS NULL;
CREATE INDEX dead_letters_at ON dead_letters (dead_lettered_at);

-- Worker heartbeats, used for the utilization metric.
CREATE TABLE workers (
    worker_id         text PRIMARY KEY,
    concurrency       integer NOT NULL,
    in_flight         integer NOT NULL,
    started_at        timestamptz NOT NULL DEFAULT now(),
    last_heartbeat_at timestamptz NOT NULL DEFAULT now()
);

-- Single-row switch that stops workers from claiming new jobs.
CREATE TABLE queue_control (
    id         boolean PRIMARY KEY DEFAULT true CHECK (id),
    paused     boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO queue_control DEFAULT VALUES;
