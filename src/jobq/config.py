"""Runtime configuration, read once from JOBQ_* environment variables."""

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Every tunable of the API and worker processes.

    Each field maps to an environment variable with the JOBQ_ prefix, for example
    `database_url` is read from JOBQ_DATABASE_URL.
    """

    model_config = SettingsConfigDict(env_prefix="JOBQ_", extra="ignore", frozen=True)

    database_url: str
    log_level: str = "INFO"
    # Comma-separated modules that register job handlers. Loaded by the API and the workers.
    handler_modules: str = "jobq.handlers.builtin"
    # How often each worker reports that it is alive. Read by the API as well: a worker
    # that has been silent for three intervals no longer counts towards capacity.
    worker_heartbeat_interval_seconds: float = Field(default=10.0, gt=0)

    # -- API ------------------------------------------------------------------------
    # Shared secret that callers send in the X-API-Key header. Required by the API only.
    api_key: SecretStr | None = None
    port: int = 8080
    # Upper bound on Postgres connections held by one API process.
    api_db_pool_size: int = Field(default=5, ge=1)
    # How long a request waits for a free connection before the API answers 503.
    api_db_acquire_timeout_seconds: float = Field(default=2.0, gt=0)
    # Largest request body accepted, which bounds the size of a job payload.
    max_body_bytes: int = Field(default=256 * 1024, ge=1)
    # Requests allowed to wait for a connection. Beyond this the API answers 503 at once
    # rather than letting requests pile up behind a saturated database.
    api_db_max_waiting: int = Field(default=100, ge=0)
    # Period covered by the latency percentiles and rates in /metrics.
    stats_window_seconds: float = Field(default=300.0, gt=0)
    # Submissions are refused with 429 while this many jobs are waiting. 0 = no limit.
    max_pending: int = Field(default=10_000, ge=0)
    # Sent as Retry-After with 429 and 503 responses.
    retry_after_seconds: int = Field(default=5, ge=1)
    # How stale the depth used for admission control and health checks may be.
    depth_cache_seconds: float = Field(default=1.0, ge=0)
    stats_cache_seconds: float = Field(default=5.0, ge=0)
    # /healthz/backlog fails when the oldest ready job has waited longer than this.
    backlog_max_age_seconds: float = Field(default=60.0, gt=0)

    # -- Worker ---------------------------------------------------------------------
    # Jobs one worker process runs at the same time.
    worker_concurrency: int = Field(default=10, ge=1)
    # Pause between polls while the queue is empty. Bounds the idle pickup latency.
    worker_poll_interval_seconds: float = Field(default=1.0, gt=0)
    # A lease lasts for the job's timeout plus this margin. Once it expires the job is
    # presumed abandoned and handed to another worker.
    worker_lease_grace_seconds: float = Field(default=15.0, ge=0)
    # On SIGTERM, how long running jobs get to finish before they are interrupted and
    # rescheduled. Keep it below the platform's termination grace period.
    worker_shutdown_grace_seconds: float = Field(default=25.0, ge=0)
    # How often each worker looks for jobs abandoned by a crashed worker.
    worker_reap_interval_seconds: float = Field(default=5.0, gt=0)
    # How often each worker checks for cron schedules that are due. A tick is enqueued
    # at most this long after its time.
    worker_schedule_interval_seconds: float = Field(default=5.0, gt=0)
    worker_db_pool_size: int = Field(default=4, ge=1)
    worker_db_acquire_timeout_seconds: float = Field(default=10.0, gt=0)
    # Port of the worker's liveness endpoint, probed by the platform. 0 turns it off.
    worker_health_port: int = Field(default=8081, ge=0)

    @property
    def worker_ttl_seconds(self) -> float:
        return 3 * self.worker_heartbeat_interval_seconds

    @property
    def handler_module_names(self) -> list[str]:
        return [name.strip() for name in self.handler_modules.split(",") if name.strip()]
