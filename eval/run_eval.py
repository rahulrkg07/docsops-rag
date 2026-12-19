"""Offline evaluation harness.

Retrieval metrics (no LLM needed, run on every PR in CI):
    hit@k    - fraction of questions with at least one relevant chunk in the top k
    MRR@10   - mean reciprocal rank of the first relevant chunk
    nDCG@5   - rank-aware quality with binary relevance
    latency  - p50 / p95 retrieval time

A chunk counts as relevant if it comes from the labeled source document *and* contains the
labeled evidence string. That's stricter than document-level matching, because it checks
that we retrieved the right passage, not just the right file.

Generation metrics (--generate; needs an LLM):
    citation accuracy - answer cites at least one chunk from the labeled source
    groundedness      - answer contains at least one citation at all
    faithfulness      - LLM-as-judge 1-5 score: is every claim supported by the context? (--judge)

Usage:
    python -m eval.run_eval                         # retrieval comparison across modes
    python -m eval.run_eval --rerank                # also evaluate hybrid + cross-encoder
    python -m eval.run_eval --generate --judge      # end-to-end answer quality (uses Claude)
"""

import argparse
import asyncio
import json
import math
import re
import statistics
import time
from pathlib import Path

from app.config import get_settings
from app.db import create_pool
from app.ingestion.parsers import guess_title, parse_bytes
from app.ingestion.pipeline import index_document, upsert_document
from app.retrieval.embeddings import build_embedder
from app.retrieval.reranker import NoopReranker, build_reranker
from app.retrieval.search import Retriever

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "sample_docs"
DATASET = Path(__file__).with_name("dataset.jsonl")
RESULTS = Path(__file__).with_name("results")

JUDGE_SYSTEM = """You grade answers produced by a retrieval-augmented assistant. Given the \
retrieved context and the answer, rate FAITHFULNESS from 1 to 5: 5 means every claim in the \
answer is directly supported by the context, 1 means the answer is mostly unsupported or \
contradicts the context. Respond with exactly one line: SCORE: <1-5> | REASON: <short reason>"""


def is_relevant(chunk, item) -> bool:
    return (
        chunk.source_uri == item["source"]
        and item["evidence"].lower() in (chunk.heading_path + " " + chunk.content).lower()
    )


def ndcg_at_k(rels: list[int], k: int) -> float:
    dcg = sum(r / math.log2(i + 2) for i, r in enumerate(rels[:k]))
    ideal = sorted(rels, reverse=True)[:k]
    idcg = sum(r / math.log2(i + 2) for i, r in enumerate(ideal))
    return dcg / idcg if idcg else 0.0


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(round(p / 100 * (len(s) - 1))))]


async def ingest_corpus(pool, embedder, settings, tenant: str) -> None:
    for path in sorted(DOCS.glob("*.md")):
        text = parse_bytes(path.name, path.read_bytes())
        up = await upsert_document(pool, tenant, path.name, guess_title(path.name, text), text)
        if up.changed:
            await index_document(pool, embedder, settings, up.document_id, up.version)


async def eval_retrieval(retriever, tenant, dataset, mode, rerank) -> dict:
    per_q, latencies = [], []
    for item in dataset:
        qvec = await retriever.embedder.embed_query(item["question"])
        t0 = time.perf_counter()
        results = await retriever.retrieve(
            tenant, item["question"], qvec, mode=mode, top_k=10, rerank=rerank
        )
        latencies.append((time.perf_counter() - t0) * 1000)
        rels = [1 if is_relevant(c, item) else 0 for c in results]
        first = next((i for i, r in enumerate(rels, 1) if r), None)
        # For nDCG, the ideal list includes every relevant chunk we know about in the top 10.
        per_q.append(
            {
                "id": item["id"],
                "type": item["type"],
                "first_relevant_rank": first,
                "hit@1": int(first is not None and first <= 1),
                "hit@3": int(first is not None and first <= 3),
                "hit@5": int(first is not None and first <= 5),
                "rr": 1 / first if first else 0.0,
                "ndcg@5": ndcg_at_k(rels, 5),
            }
        )

    def agg(rows):
        n = len(rows) or 1
        return {
            k: round(sum(r[k] for r in rows) / n, 3)
            for k in ("hit@1", "hit@3", "hit@5", "rr", "ndcg@5")
        }

    by_type = {
        t: agg([r for r in per_q if r["type"] == t]) for t in sorted({r["type"] for r in per_q})
    }
    return {
        "overall": agg(per_q),
        "by_type": by_type,
        "latency_ms": {
            "p50": round(statistics.median(latencies), 2),
            "p95": round(pct(latencies, 95), 2),
        },
        "per_question": per_q,
    }


async def eval_generation(settings, pool, embedder, retriever, tenant, dataset, judge: bool):
    from app.cache.semantic_cache import SemanticCache
    from app.generation.llm import build_llm
    from app.generation.prompts import build_user_prompt
    from app.rag import RAGService

    class _NoCache(SemanticCache):  # measure the model, not the cache
        def __init__(self):
            pass

        async def namespace(self, *a):
            return "eval"

        async def lookup(self, *a):
            return None

        async def acquire_or_wait(self, *a):
            return None, None

        async def put(self, *a):
            return None

        async def release(self, *a):
            return None

    llm = build_llm(settings)
    rag = RAGService(settings, embedder, retriever, llm, _NoCache())
    rows = []
    for item in dataset:
        res = await rag.answer(tenant, item["question"])
        cited_sources = {c["source_uri"] for c in res.get("citations", [])}
        row = {
            "id": item["id"],
            "grounded": int(bool(res.get("grounded"))),
            "citation_accuracy": int(item["source"] in cited_sources),
            "ttft_ms": res.get("timings_ms", {}).get("ttft"),
            "total_ms": res.get("timings_ms", {}).get("total"),
        }
        if judge:
            qvec = await embedder.embed_query(item["question"])
            chunks = await retriever.retrieve(tenant, item["question"], qvec)
            verdict = await llm.complete(
                JUDGE_SYSTEM,
                f"{build_user_prompt(item['question'], chunks)}\n\nANSWER:\n{res.get('answer')}",
                max_tokens=1024,
            )
            m = re.search(r"SCORE:\s*([1-5])", verdict)
            row["faithfulness"] = int(m.group(1)) if m else None
        rows.append(row)
        print(
            f"  {item['id']}: cited_ok={row['citation_accuracy']} "
            f"faithfulness={row.get('faithfulness', '-')}"
        )

    def mean(key):
        vals = [r[key] for r in rows if r.get(key) is not None]
        return round(sum(vals) / len(vals), 3) if vals else None

    return {
        "llm": llm.name,
        "grounded_rate": mean("grounded"),
        "citation_accuracy": mean("citation_accuracy"),
        "faithfulness_avg": mean("faithfulness"),
        "ttft_p50_ms": round(statistics.median([r["ttft_ms"] for r in rows if r["ttft_ms"]]), 1)
        if any(r["ttft_ms"] for r in rows)
        else None,
        "per_question": rows,
    }


def print_table(results: dict) -> str:
    lines = [
        "| Mode | hit@1 | hit@3 | hit@5 | MRR@10 | nDCG@5 | identifier hit@3 | "
        "paraphrase hit@3 | p50 ms | p95 ms |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]
    for name, r in results.items():
        o, bt, lat = r["overall"], r["by_type"], r["latency_ms"]
        lines.append(
            f"| {name} | {o['hit@1']:.3f} | {o['hit@3']:.3f} | {o['hit@5']:.3f} | {o['rr']:.3f} "
            f"| {o['ndcg@5']:.3f} | {bt.get('identifier', {}).get('hit@3', 0):.3f} "
            f"| {bt.get('paraphrase', {}).get('hit@3', 0):.3f} | {lat['p50']} | {lat['p95']} |"
        )
    table = "\n".join(lines)
    print(table)
    return table


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rerank", action="store_true", help="include hybrid + cross-encoder")
    ap.add_argument("--generate", action="store_true", help="evaluate end-to-end answers")
    ap.add_argument("--judge", action="store_true", help="LLM-as-judge faithfulness")
    args = ap.parse_args()

    settings = get_settings()
    if args.rerank:
        settings = replace_settings(settings, reranker="cross-encoder")
    tenant = f"eval-{settings.embedder}"
    pool = await create_pool(settings)
    embedder = build_embedder(settings)
    reranker = build_reranker(settings) if args.rerank else NoopReranker()
    retriever = Retriever(pool, embedder, reranker, settings)

    try:
        await ingest_corpus(pool, embedder, settings, tenant)
        dataset = [json.loads(line) for line in DATASET.read_text().splitlines() if line.strip()]
        print(f"embedder={settings.embedder} questions={len(dataset)}\n")

        configs = [
            ("vector", "vector", False),
            ("keyword (BM25)", "keyword", False),
            ("hybrid (RRF)", "hybrid", False),
        ]
        if args.rerank:
            configs.append(("hybrid + rerank", "hybrid", True))
        results = {
            name: await eval_retrieval(retriever, tenant, dataset, mode, rr)
            for name, mode, rr in configs
        }
        table = print_table(results)

        out = {
            "embedder": settings.embedder,
            "embedding_model": settings.embedding_model,
            "retrieval": results,
            "table": table,
        }
        if args.generate:
            print("\nGeneration eval:")
            gen = await eval_generation(
                settings, pool, embedder, retriever, tenant, dataset, args.judge
            )
            print(json.dumps({k: v for k, v in gen.items() if k != "per_question"}, indent=2))
            out["generation"] = gen

        RESULTS.mkdir(exist_ok=True)
        path = RESULTS / f"eval-{settings.embedder}-{int(time.time())}.json"
        path.write_text(json.dumps(out, indent=2))
        print(f"\nwrote {path.relative_to(ROOT)}")
    finally:
        await pool.close()


def replace_settings(settings, **changes):
    return settings.model_copy(update=changes)


if __name__ == "__main__":
    asyncio.run(main())
