"""Runtime configuration, read once from JOBQ_* environment variables."""

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Every tunable of the API and worker processes.

    Each field maps to an environment variable with the JOBQ_ prefix, for example
    `database_url` is read from JOBQ_DATABASE_URL.
    """

    model_config = SettingsConfigDict(env_prefix="JOBQ_", extra="ignore", frozen=True)

    database_url: str
    api_key: SecretStr | None = None
    log_level: str = "INFO"
