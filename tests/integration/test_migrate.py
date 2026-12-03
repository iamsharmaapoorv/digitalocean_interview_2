from jobq.store.migrate import apply_migrations, load_migrations
from tests.conftest import MIGRATIONS_DIR, Database

MIGRATIONS = load_migrations(MIGRATIONS_DIR)


async def test_migrations_are_applied_once(database_url: str, db: Database) -> None:
    # The session fixture already migrated this database, so a second run is a no-op.
    assert await apply_migrations(database_url, MIGRATIONS) == []

    versions = db.query("SELECT version FROM schema_migrations ORDER BY version")
    assert versions == [{"version": migration.version} for migration in MIGRATIONS]


async def test_queue_control_holds_exactly_one_row(db: Database) -> None:
    assert db.query("SELECT paused FROM queue_control") == [{"paused": False}]
