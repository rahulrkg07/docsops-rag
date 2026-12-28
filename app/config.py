"""Central configuration. Every knob is an env var so the same image runs in dev, CI and prod."""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="DOCSOPS_", extra="ignore")

    # --- infrastructure ---
    database_url: str = "postgresql://postgres:postgres@localhost:5432/docsops"
    redis_url: str = "redis://localhost:6379/0"
    db_pool_min: int = 2
    db_pool_max: int = 10

    # --- ingestion ---
    # "queue": API enqueues to a Redis Stream, workers embed asynchronously (production).
    # "inline": API ingests synchronously (handy for demos and the eval harness).
    ingest_mode: Literal["queue", "inline"] = "queue"
    ingest_stream: str = "docsops:ingest"
    ingest_group: str = "ingest-workers"
    ingest_dlq_stream: str = "docsops:ingest:dlq"
    ingest_max_attempts: int = 3
    ingest_claim_idle_ms: int = 60_000  # reclaim jobs from crashed workers after 60s
    chunk_max_tokens: int = 300
    chunk_overlap_tokens: int = 50
    max_upload_bytes: int = 10 * 1024 * 1024

    # --- embeddings ---
    # "local": fastembed ONNX model (BAAI/bge-small-en-v1.5, 384-d). "hash": deterministic
    # feature-hashing embedder for tests/CI with zero downloads.
    embedder: Literal["local", "hash"] = "local"
    embedding_model: str = "BAAI/bge-small-en-v1.5"
    embedding_dim: int = 384

    # --- retrieval ---
    retrieval_mode: Literal["vector", "keyword", "hybrid"] = "hybrid"
    candidate_k: int = 30  # candidates fetched from each retriever before fusion
    top_k: int = 6  # chunks passed to the LLM
    rrf_k: int = 60
    reranker: Literal["none", "cross-encoder"] = "none"
    reranker_model: str = "Xenova/ms-marco-MiniLM-L-6-v2"
    hnsw_ef_search: int = 100

    # --- generation ---
    llm_provider: Literal["claude", "extractive"] = "claude"
    llm_model: str = "claude-opus-5-5"
    llm_effort: Literal["low", "medium", "high", "xhigh", "max"] = "medium"
    llm_max_tokens: int = 4096

    # --- semantic cache ---
    cache_enabled: bool = True
    cache_ttl_seconds: int = 3600
    cache_similarity_threshold: float = 0.92
    cache_max_entries_per_tenant: int = 500
    cache_lock_ttl_ms: int = 30_000
    cache_lock_wait_ms: int = 15_000

    # --- rate limiting / public-demo protection ---
    rate_limit_per_minute: int = 120  # per tenant, across all replicas
    rate_limit_per_ip_per_minute: int = 0  # 0 = off. Per client IP (public demos).
    # How many reverse proxies sit in front of the app. With 1 (e.g. Render, Fly), the client
    # IP is the last X-Forwarded-For entry, the one the trusted proxy appended. 0 = use the
    # socket peer address and ignore the header (it can be spoofed).
    trusted_proxy_hops: int = 0
    daily_query_limit: int = 0  # 0 = unlimited. Global cap on LLM-backed queries per UTC day.

    # When set, uploads and deletes require the header `X-Admin-Token: <value>`. Queries stay
    # public. Use this for any deployment that strangers can reach.
    admin_token: str | None = None

    # Index these markdown files into this tenant at startup (idempotent: unchanged files are
    # skipped). Handy for demos on hosts with ephemeral or resettable storage.
    seed_tenant: str | None = None
    seed_dir: str = "sample_docs"


@lru_cache
def get_settings() -> Settings:
    return Settings()
