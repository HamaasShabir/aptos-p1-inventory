"""Postgres pool, transaction helper and the migration runner (python -m app.db)."""
import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg

from app import config

MIGRATIONS_DIR = Path(__file__).parent / "migrations"


async def create_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        config.DATABASE_URL, min_size=1, max_size=config.DB_POOL_SIZE
    )


@asynccontextmanager
async def transaction(pool: asyncpg.Pool):
    """One connection, one READ COMMITTED transaction. An exception rolls it back."""
    async with pool.acquire() as conn:
        async with conn.transaction():
            yield conn


async def migrate(database_url: str) -> None:
    """Apply migrations/*.sql in filename order, each one exactly once."""
    conn = await asyncpg.connect(database_url)
    try:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " filename text PRIMARY KEY,"
            " applied_at timestamptz NOT NULL DEFAULT now())"
        )
        rows = await conn.fetch("SELECT filename FROM schema_migrations")
        applied = {row["filename"] for row in rows}
        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if path.name in applied:
                print(f"migration already applied: {path.name}")
                continue
            # The schema change and its record commit together or not at all.
            async with conn.transaction():
                await conn.execute(path.read_text())
                await conn.execute(
                    "INSERT INTO schema_migrations (filename) VALUES ($1)", path.name
                )
            print(f"migration applied: {path.name}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(migrate(config.DATABASE_URL))
