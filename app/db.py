"""Connection pool and plain-SQL migrations."""

import os
import pathlib

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

DEFAULT_DATABASE_URL = "postgresql://crawler:crawler@localhost:5433/crawler"
REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
DEFAULT_MIGRATIONS_DIR = REPO_ROOT / "migrations"
POOL_OPEN_TIMEOUT_SECONDS = 10
# Arbitrary app-wide advisory lock key; must simply be the same in every process.
MIGRATION_LOCK_KEY = 724_001


def database_url() -> str:
    return os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)


def migrations_dir() -> pathlib.Path:
    return pathlib.Path(os.environ.get("MIGRATIONS_DIR", str(DEFAULT_MIGRATIONS_DIR)))


async def create_pool() -> AsyncConnectionPool:
    pool = AsyncConnectionPool(
        database_url(), kwargs={"row_factory": dict_row}, open=False
    )
    await pool.open(wait=True, timeout=POOL_OPEN_TIMEOUT_SECONDS)
    return pool


async def run_migrations(pool: AsyncConnectionPool) -> None:
    """Apply migrations/*.sql in filename order, exactly once each.

    The whole thing runs in one transaction behind an advisory lock: api and
    worker boot concurrently, and without the lock both would see an empty
    schema_migrations and race the same CREATE TABLEs.
    """
    async with pool.connection() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_KEY,)
            )
            await conn.execute(
                """
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    filename   TEXT PRIMARY KEY,
                    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
            cur = await conn.execute("SELECT filename FROM schema_migrations")
            applied = {row["filename"] for row in await cur.fetchall()}
            for path in sorted(migrations_dir().glob("*.sql")):
                if path.name in applied:
                    continue
                await conn.execute(path.read_text())
                await conn.execute(
                    "INSERT INTO schema_migrations (filename) VALUES (%s)",
                    (path.name,),
                )
