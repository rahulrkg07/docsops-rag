# Interview Guide: How to Present DocsOps RAG

## 1. Resume entry

Fill in the `X`/`Y` values from your own `make eval` run with the real embedder and reranker. **Never put a number on your resume that you can't reproduce on demand**: interviewers at Meta, Google and Stripe will ask how you measured it.

**DocsOps RAG: Production-Grade Retrieval-Augmented Generation Engine** | Python, FastAPI, PostgreSQL/pgvector, Redis, Claude API, Docker | [github link]

- Built a multi-tenant RAG service over engineering docs with **hybrid retrieval** (pgvector HNSW + Postgres full-text search fused via Reciprocal Rank Fusion) and cross-encoder reranking, raising hit@3 from **X** (vector-only) to **Y** on a 28-question labeled benchmark.
- Designed an **asynchronous ingestion pipeline** on Redis Streams consumer groups with at-least-once delivery, crash recovery (XAUTOCLAIM), a dead-letter queue and **version-checked idempotent indexing**, so duplicate or stale jobs never overwrite newer content.
- Implemented **incremental re-indexing** with per-chunk content hashing. Editing one section re-embeds only the affected chunks instead of the whole document.
- Built a **two-level semantic cache** (exact + embedding similarity) with O(1) generation-based invalidation and **single-flight request coalescing** that cuts N concurrent identical misses to one LLM call (verified by tests).
- Created an **evaluation harness** (hit@k, MRR, nDCG, citation accuracy, LLM-as-judge faithfulness) wired into CI as a regression gate, plus Prometheus metrics for per-stage latency and cache hit rate.

Pick 3 or 4 bullets if space is tight. The first, second and fourth show the most range.

**Tip:** this project pairs well with your HPE story. The single-flight cache is the same PENDING→VALID idea as your
distributed object-store cache, applied across processes with Redis. Say that explicitly in interviews, because it shows
you transfer systems knowledge into new domains.

## 2. The two-minute pitch

> "Engineers lose a lot of time during incidents searching runbooks and old postmortems. I built DocsOps, a RAG engine
> that answers questions over that material with citations. I treated it as a production system rather than a demo.
> **Retrieval quality** is measured with a labeled eval set, and I found that pure vector search misses exact identifiers
> like error codes, so I added BM25-style keyword search and fused the two with RRF. That moved hit@3 from X to Y.
> **Ingestion** is asynchronous through Redis Streams, and every job is idempotent and version-checked, so retries and
> races are safe. Edits only re-embed changed chunks. **Cost and latency** are handled with a semantic cache that is
> invalidated in O(1) with generation counters, and single-flight locking so a burst of identical questions makes one LLM call.
> Everything is observable through Prometheus and gated in CI by the eval."

## 3. Likely deep-dive questions (with answer sketches)

**Q: Walk me through what happens when a user asks a question.**
Rate limit → embed query → cache L1/L2 → single-flight lock → concurrent vector + keyword search → RRF → rerank →
stream from LLM → extract citations → cache if grounded. Know the latency of each stage from `timings_ms`.

**Q: Why RRF instead of a weighted sum of scores?**
Cosine similarity and ts_rank live on different, query-dependent scales. Normalizing them is brittle. RRF only uses
ranks, needs no tuning beyond k=60, and is robust. Trade-off: it throws away score magnitude (a 0.99 match and a
0.51 match at rank 1 look the same).

**Q: How do you know your RAG system is good?**
Separate retrieval from generation. Retrieval: hit@k, MRR and nDCG against labeled evidence passages. Generation: citation
accuracy, groundedness, and LLM-as-judge faithfulness. Caveat: LLM judges are biased (they favor verbose answers and their
own style), so calibrate them on a small human-labeled set. Cut metrics by question type: hybrid wins on identifiers.

**Q: What if two uploads of the same doc race?**
Each upsert bumps `version` under a row lock. Jobs carry the version. The worker re-checks the version inside the swap
transaction with `SELECT ... FOR UPDATE`, so the older job sees the mismatch and returns `stale`. The final state always
reflects the latest upload. Tested in `test_worker_processes_queue_and_skips_stale_versions`.

**Q: What happens if a worker crashes mid-job?**
The message stays in the consumer group's pending list. Another worker's `XAUTOCLAIM` takes it after the idle timeout.
Re-running is safe because indexing is idempotent. A poison message goes to the DLQ after N attempts, so it can't block the queue.

**Q: Why is your cache safe? Couldn't it serve stale answers?**
Every key includes the tenant's index generation. Any re-index or delete INCRs it, so old entries are unreachable before
the indexing call returns. The config hash (model, prompt, retrieval params) is also in the key, so a prompt change never
serves answers produced by the old prompt.

**Q: What are the risks of a semantic cache?**
False hits: "restart service A" vs "restart service B" can be very similar in embedding space. Mitigations: a high threshold,
tenant scoping, caching only grounded answers, and logging similarity for tuning. For high-stakes domains, disable L2 or
require entity overlap.

**Q: How does multi-tenancy work, and what are its limits?**
`tenant_id` is on every row and every query, and on cache keys and rate limits. The limit: HNSW is a single global index,
so a tenant filter is applied after the approximate search. For a small tenant inside a huge index, recall can suffer. Fixes:
raise `ef_search` (done), use iterative scans (pgvector 0.8), or partition per tenant.

**Q: How would you scale this to 100× traffic?** See the "Scaling to 100×" table in the README. Lead with *measuring
first*: which stage dominates p99? Usually it's the LLM, so caching and model routing come first.

**Q: How do you handle hallucinations?**
The prompt requires citations and an explicit "not in the docs" answer. `grounded=false` flags uncited answers, and those are
never cached. The eval measures faithfulness. Next step: claim-level verification against the cited chunk.

**Q: Why chunk size 300 with 50 overlap?**
It's a trade-off between precision (small chunks rank better) and context (large chunks answer more). Heading-aware splitting
matters more than the exact size. Show that you'd tune it with the eval harness rather than guess.

## 4. Learning path (understand every line before the interview)

Work through the code in this order. Each step is a self-contained concept:

1. `app/ingestion/chunker.py` + `tests/test_chunker.py`: chunking strategies
2. `app/retrieval/embeddings.py`: what an embedding is, normalization, cosine similarity
3. `app/retrieval/search.py`: HNSW, tsvector/BM25, RRF. Run each `mode` and compare the `ranks` field.
4. `eval/run_eval.py`: run it, then break something (e.g. set `top_k=1`) and watch the metrics drop
5. `app/generation/`: prompt design for grounding and citations, streaming
6. `app/cache/semantic_cache.py` + `tests/test_cache.py`: cache design and single-flight
7. `app/ingestion/pipeline.py` + `worker.py`: idempotency, versioning, at-least-once delivery
8. `app/rag.py`: how it all composes

## 5. Make it count

- [ ] Run `make eval` with the real embedder and reranker, and put **your** numbers in the README and on your resume
- [ ] Run `make eval-full` once with Claude to get faithfulness and citation accuracy
- [ ] Deploy it (a small EC2 instance with Docker Compose works, since you already know AWS) and put the live link on your resume
- [ ] Record a 60-second demo GIF of the UI for the README
- [ ] Add one roadmap feature yourself (query rewriting or conversation memory) so you can say "I extended it with..."
- [ ] Write a short blog post: "What I learned evaluating hybrid search for RAG". Recruiters and interviewers read these.
