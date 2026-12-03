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

    @property
    def handler_module_names(self) -> list[str]:
        return [name.strip() for name in self.handler_modules.split(",") if name.strip()]
