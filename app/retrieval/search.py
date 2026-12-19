"""Hybrid retrieval: dense vectors (pgvector HNSW) + sparse keywords (Postgres FTS),
fused with Reciprocal Rank Fusion.

Why hybrid? Dense embeddings are great at paraphrase ("service keeps crashing" ~ "pod in
CrashLoopBackOff") but weak on exact identifiers that engineering docs are full of: error
codes, config keys, hostnames, ticket IDs like `INC-2291`. BM25-style keyword search is the
opposite. RRF combines ranked lists without having to calibrate their incomparable scores:

    rrf(d) = sum over retrievers r of  1 / (k + rank_r(d))
"""

import asyncio
import re
from dataclasses import dataclass, field

import asyncpg
import numpy as np

from app.config import Settings
from app.retrieval.embeddings import Embedder
from app.retrieval.reranker import Reranker


@dataclass
class RetrievedChunk:
    chunk_id: int
    document_id: str
    title: str
    source_uri: str
    heading_path: str
    content: str
    score: float
    # Rank per retriever, e.g. {"vector": 3, "keyword": 1}. Handy for debugging and eval.
    ranks: dict[str, float] = field(default_factory=dict)


_SELECT = """c.id, c.document_id::text AS document_id, d.title, d.source_uri,
             c.heading_path, c.content"""

_WORD = re.compile(r"[A-Za-z0-9_]+")


def to_or_tsquery(query: str) -> str:
    """Natural-language question -> OR'ed tsquery. websearch_to_tsquery ANDs every term, which
    is too strict for questions ("how do I rotate the TLS cert?" would need every word to
    match). Keeping only [A-Za-z0-9_] tokens also makes the string injection-safe for
    to_tsquery; values still go through bind parameters."""
    terms = {t.lower() for t in _WORD.findall(query) if len(t) > 1}
    return " | ".join(sorted(terms))


async def vector_search(
    pool: asyncpg.Pool, tenant_id: str, qvec: np.ndarray, k: int, ef_search: int
) -> list[RetrievedChunk]:
    async with pool.acquire() as conn, conn.transaction():
        # A larger ef_search gives better HNSW recall when the tenant filter discards
        # candidates. SET LOCAL scopes it to this transaction only.
        await conn.execute(f"SET LOCAL hnsw.ef_search = {int(ef_search)}")
        rows = await conn.fetch(
            f"""SELECT {_SELECT}, 1 - (c.embedding <=> $1) AS score
                FROM chunks c JOIN documents d ON d.id = c.document_id
                WHERE c.tenant_id = $2
                ORDER BY c.embedding <=> $1
                LIMIT $3""",
            qvec,
            tenant_id,
            k,
        )
    return [_row(r, "vector", i) for i, r in enumerate(rows, 1)]


async def keyword_search(
    pool: asyncpg.Pool, tenant_id: str, query: str, k: int
) -> list[RetrievedChunk]:
    tsq = to_or_tsquery(query)
    if not tsq:
        return []
    rows = await pool.fetch(
        f"""SELECT {_SELECT}, ts_rank_cd(c.tsv, q, 32) AS score
            FROM chunks c JOIN documents d ON d.id = c.document_id,
                 to_tsquery('english', $1) q
            WHERE c.tenant_id = $2 AND c.tsv @@ q
            ORDER BY score DESC
            LIMIT $3""",
        tsq,
        tenant_id,
        k,
    )
    return [_row(r, "keyword", i) for i, r in enumerate(rows, 1)]


def reciprocal_rank_fusion(
    result_lists: dict[str, list[RetrievedChunk]], k: int = 60
) -> list[RetrievedChunk]:
    fused: dict[int, RetrievedChunk] = {}
    for name, results in result_lists.items():
        for rank, chunk in enumerate(results, 1):
            entry = fused.get(chunk.chunk_id)
            if entry is None:
                entry = RetrievedChunk(**{**chunk.__dict__, "score": 0.0, "ranks": {}})
                fused[chunk.chunk_id] = entry
            entry.score += 1.0 / (k + rank)
            entry.ranks[name] = rank
    return sorted(fused.values(), key=lambda c: c.score, reverse=True)


class Retriever:
    def __init__(
        self, pool: asyncpg.Pool, embedder: Embedder, reranker: Reranker, settings: Settings
    ):
        self.pool = pool
        self.embedder = embedder
        self.reranker = reranker
        self.s = settings

    async def retrieve(
        self,
        tenant_id: str,
        query: str,
        qvec: np.ndarray,
        mode: str | None = None,
        top_k: int | None = None,
        rerank: bool | None = None,
    ) -> list[RetrievedChunk]:
        mode = mode or self.s.retrieval_mode
        top_k = top_k or self.s.top_k
        n = self.s.candidate_k

        if mode == "vector":
            candidates = await vector_search(self.pool, tenant_id, qvec, n, self.s.hnsw_ef_search)
        elif mode == "keyword":
            candidates = await keyword_search(self.pool, tenant_id, query, n)
        else:
            # Both retrievers run concurrently on separate pooled connections.
            dense, sparse = await asyncio.gather(
                vector_search(self.pool, tenant_id, qvec, n, self.s.hnsw_ef_search),
                keyword_search(self.pool, tenant_id, query, n),
            )
            candidates = reciprocal_rank_fusion({"vector": dense, "keyword": sparse}, self.s.rrf_k)

        use_rerank = self.reranker.enabled if rerank is None else (rerank and self.reranker.enabled)
        if use_rerank and candidates:
            candidates = await self.reranker.rerank(query, candidates[:n])
        return candidates[:top_k]


def _row(r: asyncpg.Record, retriever: str, rank: int) -> RetrievedChunk:
    return RetrievedChunk(
        chunk_id=r["id"],
        document_id=r["document_id"],
        title=r["title"],
        source_uri=r["source_uri"],
        heading_path=r["heading_path"],
        content=r["content"],
        score=float(r["score"]),
        ranks={retriever: rank},
    )
