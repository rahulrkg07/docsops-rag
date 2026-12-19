"""Postgres connection pool + idempotent schema migration."""

from pathlib import Path

import asyncpg
from pgvector.asyncpg import register_vector

from app.config import Settings

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


async def _init_connection(conn: asyncpg.Connection) -> None:
    await register_vector(conn)


async def create_pool(settings: Settings) -> asyncpg.Pool:
    # The extension must exist before register_vector can find the type.
    conn = await asyncpg.connect(settings.database_url)
    try:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    finally:
        await conn.close()

    pool = await asyncpg.create_pool(
        settings.database_url,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        init=_init_connection,
    )
    await migrate(pool, settings.embedding_dim)
    return pool


async def migrate(pool: asyncpg.Pool, dim: int) -> None:
    sql = SCHEMA_PATH.read_text().replace("{dim}", str(int(dim)))
    async with pool.acquire() as conn:
        # Serialize concurrent migrations from several API/worker replicas starting at once.
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(727274)")
            await conn.execute(sql)
            existing = await conn.fetchval(
                """SELECT atttypmod FROM pg_attribute
                   WHERE attrelid = 'chunks'::regclass AND attname = 'embedding'"""
            )
            if existing is not None and existing != dim:
                raise RuntimeError(
                    f"chunks.embedding has dimension {existing} but the embedder produces {dim}. "
                    "Re-create the database or switch embedders."
                )
