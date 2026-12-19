"""Second-stage reranking.

Bi-encoder retrieval (embeddings) scores the query and the chunk independently. A cross-encoder
reads them *together*, so it is far more precise but too slow to run over the whole corpus.
The standard pattern: retrieve ~30 cheap candidates, rerank them, keep the top 6.
"""

import asyncio
from typing import TYPE_CHECKING, Protocol

from app.config import Settings

if TYPE_CHECKING:
    from app.retrieval.search import RetrievedChunk


class Reranker(Protocol):
    enabled: bool

    async def rerank(
        self, query: str, chunks: list["RetrievedChunk"]
    ) -> list["RetrievedChunk"]: ...


class NoopReranker:
    enabled = False

    async def rerank(self, query, chunks):
        return chunks


class CrossEncoderReranker:
    enabled = True

    def __init__(self, model_name: str):
        from fastembed.rerank.cross_encoder import TextCrossEncoder

        self._model = TextCrossEncoder(model_name)

    async def rerank(self, query, chunks):
        docs = [f"{c.heading_path}\n{c.content}" for c in chunks]
        scores = await asyncio.to_thread(lambda: list(self._model.rerank(query, docs)))
        for c, s in zip(chunks, scores, strict=True):
            c.ranks["rerank_score"] = float(s)
            c.score = float(s)
        return sorted(chunks, key=lambda c: c.score, reverse=True)


def build_reranker(settings: Settings) -> Reranker:
    if settings.reranker == "cross-encoder":
        return CrossEncoderReranker(settings.reranker_model)
    return NoopReranker()
