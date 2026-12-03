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

    @property
    def handler_module_names(self) -> list[str]:
        return [name.strip() for name in self.handler_modules.split(",") if name.strip()]
