"""Incremental, idempotent indexing.

Key properties (each one is an interview talking point):
  * Idempotent upsert: re-uploading identical content is a no-op (document-level SHA-256).
  * Incremental re-index: when a doc changes, only chunks whose content hash changed are
    re-embedded; unchanged chunks reuse their stored vectors. Editing one paragraph of a
    50-page runbook re-embeds 1-2 chunks, not 200.
  * Optimistic concurrency: every edit bumps `documents.version`; a worker holding a stale
    job (an older version) discards it instead of overwriting newer content.
  * Atomic swap: old chunks are replaced in one transaction, so readers never see a
    half-indexed document.
"""

import hashlib
import uuid
from dataclasses import dataclass
from typing import Protocol

import asyncpg

from app.config import Settings
from app.ingestion.chunker import chunk_text
from app.observability import EMBEDDINGS, log
from app.retrieval.embeddings import Embedder


class IndexInvalidator(Protocol):
    async def bump_generation(self, tenant_id: str) -> int: ...


@dataclass
class UpsertResult:
    document_id: uuid.UUID
    version: int
    changed: bool


@dataclass
class IndexResult:
    document_id: uuid.UUID
    status: str  # ready | stale | missing
    chunks: int = 0
    embedded: int = 0
    reused: int = 0


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


async def upsert_document(
    pool: asyncpg.Pool, tenant_id: str, source_uri: str, title: str, text: str
) -> UpsertResult:
    content_hash = sha256(text)
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            """SELECT id, version, content_hash, status FROM documents
               WHERE tenant_id = $1 AND source_uri = $2 FOR UPDATE""",
            tenant_id,
            source_uri,
        )
        if row is None:
            doc_id = uuid.uuid4()
            # ON CONFLICT covers the race where two uploads of a new URI arrive together.
            rec = await conn.fetchrow(
                """INSERT INTO documents (id, tenant_id, source_uri, title, raw_text, content_hash)
                   VALUES ($1, $2, $3, $4, $5, $6)
                   ON CONFLICT (tenant_id, source_uri) DO UPDATE
                     SET raw_text = EXCLUDED.raw_text, title = EXCLUDED.title,
                         content_hash = EXCLUDED.content_hash,
                         version = documents.version + 1, status = 'queued', updated_at = now()
                   RETURNING id, version""",
                doc_id,
                tenant_id,
                source_uri,
                title,
                text,
                content_hash,
            )
            return UpsertResult(rec["id"], rec["version"], changed=True)

        if row["content_hash"] == content_hash and row["status"] != "failed":
            return UpsertResult(row["id"], row["version"], changed=False)

        version = await conn.fetchval(
            """UPDATE documents
               SET raw_text = $2, title = $3, content_hash = $4, version = version + 1,
                   status = 'queued', error = NULL, updated_at = now()
               WHERE id = $1 RETURNING version""",
            row["id"],
            text,
            title,
            content_hash,
        )
        return UpsertResult(row["id"], version, changed=True)


async def index_document(
    pool: asyncpg.Pool,
    embedder: Embedder,
    settings: Settings,
    document_id: uuid.UUID,
    expected_version: int | None = None,
    invalidator: IndexInvalidator | None = None,
) -> IndexResult:
    doc = await pool.fetchrow(
        "SELECT tenant_id, raw_text, version FROM documents WHERE id = $1", document_id
    )
    if doc is None:
        return IndexResult(document_id, "missing")
    if expected_version is not None and doc["version"] != expected_version:
        log.info(
            "skip stale job doc=%s job_v=%s cur_v=%s", document_id, expected_version, doc["version"]
        )
        return IndexResult(document_id, "stale")

    version = doc["version"]
    await pool.execute(
        "UPDATE documents SET status = 'processing', updated_at = now() "
        "WHERE id = $1 AND version = $2",
        document_id,
        version,
    )

    chunks = chunk_text(doc["raw_text"], settings.chunk_max_tokens, settings.chunk_overlap_tokens)

    # Reuse embeddings for chunks whose content didn't change since the last index.
    existing = {
        r["content_hash"]: r["embedding"]
        for r in await pool.fetch(
            "SELECT content_hash, embedding FROM chunks WHERE document_id = $1", document_id
        )
    }
    to_embed = [c for c in chunks if c.content_hash not in existing]
    new_vectors = await embedder.embed_documents([c.embedding_text for c in to_embed])
    vectors = dict(existing)
    vectors.update({c.content_hash: v for c, v in zip(to_embed, new_vectors, strict=True)})
    reused = len(chunks) - len(to_embed)
    EMBEDDINGS.labels("computed").inc(len(to_embed))
    EMBEDDINGS.labels("reused").inc(reused)

    async with pool.acquire() as conn, conn.transaction():
        current = await conn.fetchval(
            "SELECT version FROM documents WHERE id = $1 FOR UPDATE", document_id
        )
        if current != version:  # a newer upload landed while we were embedding
            return IndexResult(document_id, "stale")
        await conn.execute("DELETE FROM chunks WHERE document_id = $1", document_id)
        await conn.executemany(
            """INSERT INTO chunks (document_id, tenant_id, ordinal, heading_path, content,
                                   content_hash, token_count, embedding)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8)""",
            [
                (
                    document_id,
                    doc["tenant_id"],
                    c.ordinal,
                    c.heading_path,
                    c.content,
                    c.content_hash,
                    c.token_count,
                    vectors[c.content_hash],
                )
                for c in chunks
            ],
        )
        await conn.execute(
            """UPDATE documents SET status = 'ready', chunk_count = $2, error = NULL,
                      updated_at = now() WHERE id = $1""",
            document_id,
            len(chunks),
        )

    # The index changed, so every cached answer for this tenant may now be wrong.
    if invalidator is not None:
        await invalidator.bump_generation(doc["tenant_id"])

    return IndexResult(document_id, "ready", len(chunks), len(to_embed), reused)


async def mark_failed(pool: asyncpg.Pool, document_id: uuid.UUID, error: str) -> None:
    await pool.execute(
        "UPDATE documents SET status = 'failed', error = $2, updated_at = now() WHERE id = $1",
        document_id,
        error[:2000],
    )


async def delete_document(
    pool: asyncpg.Pool,
    tenant_id: str,
    document_id: uuid.UUID,
    invalidator: IndexInvalidator | None = None,
) -> bool:
    deleted = await pool.execute(
        "DELETE FROM documents WHERE id = $1 AND tenant_id = $2", document_id, tenant_id
    )
    ok = deleted.endswith(" 1")
    if ok and invalidator is not None:
        await invalidator.bump_generation(tenant_id)
    return ok
