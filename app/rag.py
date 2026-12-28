"""Query orchestration: embed -> cache -> single-flight -> retrieve -> generate -> cite -> cache."""

import hashlib
import re
import time
from collections.abc import AsyncIterator
from typing import Any

from app.cache.semantic_cache import SemanticCache
from app.config import Settings
from app.generation.llm import LLM, LLMRefusal
from app.generation.prompts import SYSTEM_PROMPT
from app.observability import LLM_ERRORS, Timings, log
from app.ratelimit import DailyBudget
from app.retrieval.embeddings import Embedder
from app.retrieval.search import RetrievedChunk, Retriever

_CITE = re.compile(r"\[(\d{1,2})\]")
GENERATION_UNAVAILABLE = (
    "Answers are temporarily unavailable. The sources found for your question are shown below."
)
BUDGET_EXHAUSTED = (
    "This demo has reached its daily question limit. Previously asked questions are still "
    "answered from the cache; please try again tomorrow."
)
NO_CONTEXT_ANSWER = "I couldn't find anything relevant in the indexed documentation."


class RAGService:
    def __init__(
        self,
        settings: Settings,
        embedder: Embedder,
        retriever: Retriever,
        llm: LLM,
        cache: SemanticCache,
        budget: DailyBudget | None = None,
    ):
        self.s = settings
        self.embedder = embedder
        self.retriever = retriever
        self.llm = llm
        self.cache = cache
        self.budget = budget

    def config_key(self, mode: str, top_k: int, rerank: bool) -> str:
        """Answers depend on retrieval params, model and prompt, so all of them are part of
        the cache namespace. Changing the prompt automatically starts a fresh cache."""
        material = f"{mode}|{top_k}|{rerank}|{self.llm.name}|{self.s.llm_model}|{SYSTEM_PROMPT}"
        return hashlib.sha256(material.encode()).hexdigest()[:12]

    async def answer_stream(
        self,
        tenant_id: str,
        question: str,
        mode: str | None = None,
        top_k: int | None = None,
        rerank: bool | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        t = Timings()
        start = time.perf_counter()
        mode = mode or self.s.retrieval_mode
        top_k = top_k or self.s.top_k
        rerank = self.retriever.reranker.enabled if rerank is None else rerank

        with t.stage("embed_query"):
            qvec = await self.embedder.embed_query(question)

        with t.stage("cache_lookup"):
            ns = await self.cache.namespace(tenant_id, self.config_key(mode, top_k, rerank))
            hit = await self.cache.lookup(ns, question, qvec)
        if hit is not None:
            yield self._cached_event(hit, t, start)
            return

        lock_token, coalesced = await self.cache.acquire_or_wait(ns, question)
        if coalesced is not None:
            yield self._cached_event(coalesced, t, start)
            return

        try:
            with t.stage("retrieve"):
                chunks = await self.retriever.retrieve(
                    tenant_id, question, qvec, mode, top_k, rerank
                )
            yield {"type": "sources", "sources": [_source(i, c) for i, c in enumerate(chunks, 1)]}

            if not chunks:
                yield {"type": "token", "text": NO_CONTEXT_ANSWER}
                yield self._done(NO_CONTEXT_ANSWER, [], t, start, cache="miss")
                return

            # The budget is spent only here, right before the paid call: cache hits stay free
            # and keep working after the daily limit is reached.
            if self.budget is not None and not await self.budget.consume():
                yield {"type": "error", "message": BUDGET_EXHAUSTED}
                return

            parts: list[str] = []
            gen_start = time.perf_counter()
            try:
                async for text in self.llm.stream_answer(question, chunks):
                    if not parts:
                        t["ttft"] = round((time.perf_counter() - gen_start) * 1000, 2)
                    parts.append(text)
                    yield {"type": "token", "text": text}
            except LLMRefusal as e:
                log.warning("refusal tenant=%s: %s", tenant_id, e)
                yield {"type": "error", "message": "The model declined to answer this question."}
                return
            except Exception:  # noqa: BLE001 - missing key, no credit, provider outage...
                # Never surface provider internals (or a broken stream) to visitors. Operators
                # see the full traceback in the logs and the error counter in /metrics.
                log.exception("generation failed tenant=%s", tenant_id)
                LLM_ERRORS.inc()
                yield {"type": "error", "message": GENERATION_UNAVAILABLE}
                return
            t["generate"] = round((time.perf_counter() - gen_start) * 1000, 2)

            answer = "".join(parts)
            done = self._done(answer, chunks, t, start, cache="miss")
            # Only cache grounded answers. An uncited answer is a likely failure mode and
            # shouldn't be amplified to every user who asks something similar.
            if done["grounded"]:
                await self.cache.put(
                    ns,
                    question,
                    qvec,
                    {
                        "answer": answer,
                        "citations": done["citations"],
                        "grounded": True,
                        "cached_at": time.time(),
                    },
                )
            yield done
        finally:
            await self.cache.release(ns, question, lock_token)

    async def answer(self, tenant_id: str, question: str, **kw) -> dict[str, Any]:
        """Non-streaming convenience wrapper."""
        result: dict[str, Any] = {}
        sources: list = []
        async for ev in self.answer_stream(tenant_id, question, **kw):
            if ev["type"] == "sources":
                sources = ev["sources"]
            elif ev["type"] in ("done", "error"):
                result = ev
        result.setdefault("sources", sources)
        return result

    # ---------- helpers ----------
    def _done(
        self, answer: str, chunks: list[RetrievedChunk], t: Timings, start: float, cache: str
    ) -> dict[str, Any]:
        cited = {int(n) for n in _CITE.findall(answer)}
        citations = [_source(i, c) for i, c in enumerate(chunks, 1) if i in cited]
        t["total"] = round((time.perf_counter() - start) * 1000, 2)
        return {
            "type": "done",
            "answer": answer,
            "citations": citations,
            "grounded": bool(citations),
            "cache": cache,
            "timings_ms": dict(t),
        }

    def _cached_event(self, hit, t: Timings, start: float) -> dict[str, Any]:
        t["total"] = round((time.perf_counter() - start) * 1000, 2)
        v = hit.value
        return {
            "type": "done",
            "answer": v["answer"],
            "citations": v["citations"],
            "grounded": v.get("grounded", True),
            "cache": hit.kind,
            "cache_similarity": round(hit.similarity, 4),
            "timings_ms": dict(t),
        }


def _source(index: int, c: RetrievedChunk) -> dict[str, Any]:
    return {
        "index": index,
        "document_id": c.document_id,
        "title": c.title,
        "source_uri": c.source_uri,
        "section": c.heading_path,
        "snippet": c.content[:300],
        "score": round(c.score, 5),
        "ranks": c.ranks,
    }
