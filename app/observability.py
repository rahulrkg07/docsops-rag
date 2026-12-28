"""Prometheus metrics + a tiny stage timer used across the request path."""

import logging
import time
from contextlib import contextmanager

from prometheus_client import Counter, Histogram

STAGE_LATENCY = Histogram(
    "rag_stage_latency_seconds",
    "Latency of each pipeline stage",
    ["stage"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
CACHE_EVENTS = Counter("rag_cache_events_total", "Semantic cache outcomes", ["result"])
INGEST_JOBS = Counter("rag_ingest_jobs_total", "Ingestion jobs by outcome", ["status"])
EMBEDDINGS = Counter("rag_embeddings_total", "Chunk embeddings computed vs reused", ["kind"])
LLM_TOKENS = Counter("rag_llm_tokens_total", "LLM tokens", ["direction"])
LLM_ERRORS = Counter("rag_llm_errors_total", "Failed LLM calls (auth, credit, outage)")
RATE_LIMITED = Counter("rag_rate_limited_total", "Requests rejected by the rate limiter")

log = logging.getLogger("docsops")


class Timings(dict):
    """Collects per-stage milliseconds for one request and mirrors them into Prometheus."""

    @contextmanager
    def stage(self, name: str):
        start = time.perf_counter()
        try:
            yield
        finally:
            elapsed = time.perf_counter() - start
            STAGE_LATENCY.labels(name).observe(elapsed)
            self[name] = round(self.get(name, 0.0) + elapsed * 1000, 2)


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
