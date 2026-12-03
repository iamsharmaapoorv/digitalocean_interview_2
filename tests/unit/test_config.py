import pytest
from pydantic import ValidationError

from jobq.config import Settings


def test_settings_are_read_from_prefixed_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JOBQ_DATABASE_URL", "postgresql://u:p@db/jobq")
    monkeypatch.setenv("JOBQ_API_KEY", "s3cret")

    settings = Settings()

    assert settings.database_url == "postgresql://u:p@db/jobq"
    assert settings.api_key is not None
    assert settings.api_key.get_secret_value() == "s3cret"


def test_api_key_is_not_leaked_by_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JOBQ_DATABASE_URL", "postgresql://u:p@db/jobq")
    monkeypatch.setenv("JOBQ_API_KEY", "s3cret")

    assert "s3cret" not in repr(Settings())


def test_database_url_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("JOBQ_DATABASE_URL", raising=False)

    with pytest.raises(ValidationError):
        Settings()
