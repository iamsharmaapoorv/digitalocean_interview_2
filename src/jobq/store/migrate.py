"""Applies the SQL files in `migrations/` in filename order, each exactly once.

Run as `jobq-migrate` before the API and workers start. It is safe to run from several
places at once: an advisory lock makes concurrent runs take turns, and the applied
versions are recorded in the same transaction as the schema changes.
"""

import asyncio
import logging
import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from psycopg import AsyncConnection

logger = logging.getLogger(__name__)

# Arbitrary constant identifying "the jobq migration lock" among advisory locks.
_ADVISORY_LOCK_KEY = 7_062_019_417


@dataclass(frozen=True)
class Migration:
    version: str
    sql: bytes


def load_migrations(directory: Path) -> list[Migration]:
    """Read every `*.sql` file in `directory`, ordered by filename."""
    migrations = [
        Migration(path.name, path.read_bytes()) for path in sorted(directory.glob("*.sql"))
    ]
    if not migrations:
        raise FileNotFoundError(f"no migration files found in {directory.resolve()}")
    return migrations


async def apply_migrations(database_url: str, migrations: Sequence[Migration]) -> list[str]:
    """Apply every pending migration and return the versions that were applied."""
    applied: list[str] = []
    async with await AsyncConnection.connect(database_url) as conn, conn.transaction():
        # Recorded in the deploy log: max_connections is the limit that the connection
        # pools of all API and worker instances together must stay under.
        cur = await conn.execute(
            "SELECT current_setting('server_version'), current_setting('max_connections')"
        )
        logger.info("connected to PostgreSQL %s (max_connections=%s)", *await cur.fetchone() or ())
        await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_ADVISORY_LOCK_KEY,))
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " version text PRIMARY KEY,"
            " applied_at timestamptz NOT NULL DEFAULT now())"
        )
        cur = await conn.execute("SELECT version FROM schema_migrations")
        done = {row[0] for row in await cur.fetchall()}
        for migration in migrations:
            if migration.version in done:
                continue
            # Sent as bytes without parameters so one file may hold several statements.
            await conn.execute(migration.sql)
            await conn.execute(
                "INSERT INTO schema_migrations (version) VALUES (%s)", (migration.version,)
            )
            applied.append(migration.version)
    return applied


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    database_url = os.environ["JOBQ_DATABASE_URL"]
    directory = Path(os.environ.get("JOBQ_MIGRATIONS_DIR", "migrations"))
    applied = asyncio.run(apply_migrations(database_url, load_migrations(directory)))
    logger.info("migrations applied: %s", ", ".join(applied) if applied else "none (up to date)")


if __name__ == "__main__":
    main()
