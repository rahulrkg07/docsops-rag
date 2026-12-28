"""Postgres connection pool + idempotent schema migration."""

from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg
from pgvector.asyncpg import register_vector

from app.config import Settings

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


async def _init_connection(conn: asyncpg.Connection) -> None:
    await register_vector(conn)


# libpq options asyncpg doesn't understand. Hosted Postgres providers (e.g. Neon) include
# them in their copy-paste connection strings; asyncpg would send them as server settings
# and fail to connect.
_UNSUPPORTED_DSN_PARAMS = {"channel_binding"}


def normalize_dsn(dsn: str) -> tuple[str, dict]:
    """Returns (dsn asyncpg accepts, extra connect kwargs)."""
    parts = urlsplit(dsn)
    query = [(k, v) for k, v in parse_qsl(parts.query) if k not in _UNSUPPORTED_DSN_PARAMS]
    clean = urlunsplit(parts._replace(query=urlencode(query)))
    extra = {}
    # PgBouncer-style poolers in transaction mode can't keep prepared statements per client.
    if "pooler" in (parts.hostname or "") or "pgbouncer=true" in parts.query:
        extra["statement_cache_size"] = 0
    return clean, extra


async def create_pool(settings: Settings) -> asyncpg.Pool:
    dsn, extra = normalize_dsn(settings.database_url)
    # The extension must exist before register_vector can find the type.
    conn = await asyncpg.connect(dsn, **extra)
    try:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
    finally:
        await conn.close()

    pool = await asyncpg.create_pool(
        dsn,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        init=_init_connection,
        **extra,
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
