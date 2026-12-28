# DocsOps RAG

**A production-grade, multi-tenant RAG engine for engineering knowledge: runbooks, postmortems and design docs.**
Ask *"checkout is slow, what do I check first?"* and get a grounded, cited answer pulled from your team's own docs, streamed in real time.

**Live demo:** _add your Render URL here after deploying (see [docs/DEPLOY.md](docs/DEPLOY.md))_ · **How it works:** [docs/how-it-works.html](docs/how-it-works.html) (interactive walkthrough; open it locally in a browser)

Most RAG demos are a single script: embed a PDF, query a vector store, call an LLM. This project focuses on the parts that matter once real users and real data show up:

| Concern | What DocsOps does |
|---|---|
| **Retrieval quality** | Hybrid search (pgvector HNSW + Postgres full-text) fused with Reciprocal Rank Fusion, an optional cross-encoder reranker, and structure-aware chunking with heading context |
| **Measurable quality** | An eval harness (hit@k, MRR, nDCG, latency, citation accuracy, LLM-as-judge faithfulness) gated in CI |
| **Ingestion at scale** | Async Redis Streams pipeline with consumer groups, crash recovery (`XAUTOCLAIM`), retries and a dead-letter queue |
| **Cost** | Incremental re-indexing (only changed chunks are re-embedded) and a two-level semantic cache |
| **Correctness under concurrency** | Optimistic versioning for stale jobs, atomic chunk swaps, single-flight cache fills, O(1) cache invalidation |
| **Multi-tenancy** | Tenant-scoped storage, retrieval, cache namespaces and rate limits |
| **Operability** | Prometheus metrics per pipeline stage, health checks, graceful worker shutdown, Docker Compose, CI |
| **Vendor independence** | Pluggable embedder / reranker / LLM interfaces (Claude by default, fully offline mode for tests) |

---

## Architecture

```mermaid
flowchart LR
    subgraph Ingestion
        U[Upload API] -->|upsert + version++| PG[(Postgres<br/>documents)]
        U -->|XADD job| RS[[Redis Stream]]
        RS -->|XREADGROUP| W1[Worker 1]
        RS -->|XREADGROUP| W2[Worker N]
        W1 & W2 -->|chunk, diff hashes,<br/>embed changed only| CH[(chunks<br/>pgvector HNSW + GIN tsvector)]
        W1 & W2 -->|INCR generation| RC
        RS -.->|max attempts| DLQ[[Dead-letter stream]]
    end

    subgraph Query
        Q[Query API] --> RL{Rate limit}
        RL --> E[Embed query]
        E --> RC{{Semantic cache<br/>L1 exact / L2 cosine}}
        RC -->|hit| A[Answer + citations]
        RC -->|miss| SF[Single-flight lock]
        SF --> V[Vector search]
        SF --> K[BM25 keyword search]
        V & K --> F[RRF fusion]
        F --> RR[Cross-encoder rerank]
        RR --> LLM[Claude, streaming]
        LLM --> A
        A -->|grounded only| RC
    end
    CH --- V & K
```

### Request lifecycle (query)

1. **Rate limit**: a per-tenant sliding window in Redis (an atomic Lua script, shared by all replicas).
2. **Embed the query** with a local ONNX model (`bge-small-en-v1.5`, about 5 ms on CPU).
3. **Semantic cache.** L1 is an exact match on the normalized query. L2 is cosine similarity ≥ 0.92 against recent questions. Both are namespaced by `tenant : index-generation : config-hash`.
4. **Single-flight.** On a miss, one request takes a short `SET NX PX` lock and does the work. Concurrent identical requests wait for its result instead of making duplicate LLM calls.
5. **Hybrid retrieval.** Vector and keyword searches run concurrently, then RRF merges the two ranked lists without needing comparable scores.
6. **Rerank** about 30 candidates down to the top 6 with a cross-encoder (optional).
7. **Generate** with Claude over SSE. The prompt enforces citations and an "I don't know" answer when the context lacks the information.
8. **Post-process.** Cited `[n]` markers are extracted and mapped to sources. Only *grounded* answers are cached.

### Ingestion lifecycle

1. `upsert_document` hashes the whole document. Identical re-uploads are a no-op. A change bumps `version`.
2. A job `{document_id, version}` goes onto a Redis Stream, and a worker in the consumer group picks it up.
3. The worker chunks the document by markdown structure, hashes each chunk, and **reuses stored embeddings for unchanged chunks**.
4. In one transaction it re-checks the version (a newer upload wins), deletes the old chunks, inserts the new ones and marks the document `ready`.
5. It `INCR`s the tenant's cache generation, which instantly invalidates every cached answer for that tenant.
6. Failures stay un-acked and are re-claimed after an idle timeout. After N attempts the job moves to the DLQ and the document is marked `failed`.

---

## Quickstart

### Option A: Docker (everything)

```bash
cp .env.example .env          # set ANTHROPIC_API_KEY
docker compose up --build -d
make seed                     # index sample_docs/ into tenant "demo"
open http://localhost:8000    # web UI
```

### Option B: local dev

```bash
make install && source .venv/bin/activate
docker compose up -d postgres redis
make run      # API on :8000
make worker   # in another terminal
make seed
```

For Claude credentials, run `ant auth login` (browser sign-in, so no key in files), or set `ANTHROPIC_API_KEY`.
To run with **no API key at all**, set `DOCSOPS_LLM_PROVIDER=extractive`.

### API

```bash
# Upload a file (md, txt, html, pdf). Re-uploading the same URI updates it incrementally.
curl -F "file=@sample_docs/runbook-kafka-consumer-lag.md" localhost:8000/v1/tenants/demo/documents

# Upload raw text
curl -X POST localhost:8000/v1/tenants/demo/documents/text \
  -H 'content-type: application/json' \
  -d '{"source_uri": "wiki/redis.md", "content": "# Redis\n\n## Failover\n..."}'

# Ask (JSON)
curl -X POST localhost:8000/v1/tenants/demo/query -H 'content-type: application/json' \
  -d '{"question": "Why do consumers log CommitFailedException?"}'

# Ask (streaming SSE), choosing the retrieval mode
curl -N -X POST localhost:8000/v1/tenants/demo/query -H 'content-type: application/json' \
  -d '{"question": "How do I force the TLS cert to renew?", "mode": "hybrid", "stream": true}'
```

The response includes `answer`, `citations[]` (document, section, snippet, and the rank from each retriever), `grounded`, `cache` (`miss` / `exact` / `semantic` / `coalesced`) and `timings_ms` per stage.

Other endpoints: `GET/DELETE /v1/tenants/{t}/documents/{id}`, `GET /v1/tenants/{t}/documents`, `GET /healthz`, `GET /metrics`. Interactive docs are at `/docs`.

---

### Deploying a public demo

`render.yaml` deploys the app plus Redis on Render's free tier, with Postgres on Neon. A public deployment is locked down:
uploads need an admin token, Claude calls are capped per day and rate-limited per visitor, and cached answers stay free.
Step-by-step guide: **[docs/DEPLOY.md](docs/DEPLOY.md)**.

---

## Evaluation

```bash
make eval        # retrieval: vector vs BM25 vs hybrid vs hybrid+rerank
make eval-full   # + end-to-end answers with Claude, citation accuracy, LLM-as-judge faithfulness
```

The dataset (`eval/dataset.jsonl`) has 28 labeled questions over the sample corpus, split into
**identifier** questions (exact tokens such as `DB_POOL_MAX` or `CommitFailedException`) and
**paraphrase** questions ("checkout is really slow, what should I check first?"). A retrieved chunk counts as relevant
only if it comes from the right document **and** contains the labeled evidence, so the eval checks passages, not just files.

Results are written to `eval/results/*.json`. CI runs the retrieval eval on every push and fails the build if hybrid hit@5 drops below a floor.

<!-- Replace this table with your own `make eval` output using the real embedder + reranker. -->
**Baseline from CI** (hash embedder, a lexical stand-in used so CI needs no model download):

| Mode | hit@1 | hit@3 | hit@5 | MRR@10 | nDCG@5 | identifier hit@3 | paraphrase hit@3 |
|---|---|---|---|---|---|---|---|
| vector | 0.429 | 0.714 | 0.786 | 0.587 | 0.616 | 0.778 | 0.684 |
| keyword (BM25) | 0.643 | 0.857 | 0.929 | 0.746 | 0.777 | 0.889 | 0.842 |
| hybrid (RRF) | 0.643 | 0.786 | 0.893 | 0.736 | 0.756 | **1.000** | 0.684 |

> The hash embedder has no semantic understanding, so "vector" here is just a weaker keyword matcher.
> Run `make eval` with `DOCSOPS_EMBEDDER=local` (bge-small) and `--rerank` to get the real comparison.
> Replace this table with that run's output.

---

## Design decisions and trade-offs

**Why Postgres + pgvector instead of a dedicated vector DB?**
Documents, chunks, vectors and the full-text index live in one transactional store. That makes atomic re-indexing
(swap all of a document's chunks in one transaction) and tenant filtering trivial, and keeps operational overhead to
one database. HNSW in pgvector handles millions of vectors comfortably. Past roughly 10M vectors per tenant, or with
very high QPS, I'd move to a dedicated engine (Qdrant, Vespa or OpenSearch) behind the same `Retriever` interface.

**Why hybrid retrieval?** Engineering docs are full of identifiers (error codes, config keys, ticket IDs) that
embeddings blur together, and full of paraphrase that keyword search misses. RRF needs no score calibration and no
training data. A cross-encoder then fixes the ordering of the top candidates.

**Why heading-aware chunking?** A chunk like "Scale to 12 replicas" is useless without knowing it sits under
*Payments Runbook > Mitigation*. The heading path is stored, weighted higher in the tsvector (`setweight 'A'`),
and prepended before embedding.

**Why Redis Streams instead of Kafka for ingestion?** The ingestion volume is modest, and Redis is already in the stack for
caching. Streams provide consumer groups, acknowledgements and pending-entry reclaim, which is everything needed for
at-least-once delivery. Idempotent, version-checked processing makes duplicate delivery harmless. Kafka would be the
choice for replayable, high-throughput, multi-consumer event logs.

**Cache invalidation with generations.** Deleting every key that *might* depend on a changed document is
expensive and racy. Instead each tenant has a generation counter that is part of every cache key. Bumping it is
one `INCR`, old entries become unreachable immediately, and they expire via TTL.

**Semantic cache risks.** A high similarity threshold (0.92) and per-tenant namespaces limit false hits, and only grounded
answers are cached. The L2 lookup is a capped linear scan (≤ 500 vectors per namespace, a matrix-vector product
taking well under a millisecond). At larger scale it would move to a Redis vector index.

**Prompt-injection posture.** Retrieved text is wrapped in `<document>` tags, and the system prompt tells the model to treat it
as reference material, not instructions. Model output is rendered as text in the UI, never as HTML.

---

## Scaling to 100×

| Bottleneck | Change |
|---|---|
| Embedding throughput | Batch across documents in workers. Move to GPU or a hosted embedding API. Scale workers horizontally (the consumer group shards the work). |
| Vector search latency | Partition `chunks` by tenant, tune HNSW `m` / `ef_construction`, use read replicas, or move to a dedicated vector store |
| Large tenants | Shard by `tenant_id`, with a dedicated index per large tenant |
| LLM cost and latency | Semantic cache, smaller models for easy queries (a router), prompt caching for long shared prefixes |
| Hot tenants | Per-tenant rate limits and fair-share queues |

## Project layout

```
app/
  main.py                 FastAPI routes (ingest, query, SSE, health, metrics)
  rag.py                  query orchestration: cache → single-flight → retrieve → generate → cite
  config.py               all settings via env vars
  ingestion/              parsers, structure-aware chunker, incremental pipeline, stream worker
  retrieval/              embedders, vector + keyword search, RRF fusion, reranker
  generation/             prompts, LLM providers (Claude, offline extractive)
  cache/semantic_cache.py two-level cache, generation invalidation, single-flight
  ratelimit.py            sliding-window limiter (Redis + Lua)
eval/                     labeled dataset + metrics harness
tests/                    unit + integration tests (real Postgres and Redis)
sample_docs/              fictional runbooks, postmortems and design docs
```

## Roadmap

- [ ] Query rewriting / HyDE for vague questions, multi-query retrieval
- [ ] Conversation memory (follow-up questions)
- [ ] Connectors: GitHub wiki, Confluence, Google Drive with webhook-driven re-indexing
- [ ] Per-document ACLs enforced at retrieval time
- [ ] OpenTelemetry tracing across API → worker → LLM
- [ ] Kubernetes Helm chart with HPA on stream lag
