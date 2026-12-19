-- DocsOps RAG schema. {dim} is substituted with the embedding dimension at startup.
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS documents (
    id            UUID PRIMARY KEY,
    tenant_id     TEXT        NOT NULL,
    source_uri    TEXT        NOT NULL,
    title         TEXT        NOT NULL,
    raw_text      TEXT        NOT NULL,
    content_hash  TEXT        NOT NULL,
    version       INT         NOT NULL DEFAULT 1,
    status        TEXT        NOT NULL DEFAULT 'queued',  -- queued | processing | ready | failed
    error         TEXT,
    chunk_count   INT         NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, source_uri)
);

CREATE TABLE IF NOT EXISTS chunks (
    id            BIGSERIAL PRIMARY KEY,
    document_id   UUID        NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    tenant_id     TEXT        NOT NULL,
    ordinal       INT         NOT NULL,
    heading_path  TEXT        NOT NULL DEFAULT '',
    content       TEXT        NOT NULL,
    content_hash  TEXT        NOT NULL,
    token_count   INT         NOT NULL,
    embedding     vector({dim}) NOT NULL,
    -- Full-text index over heading + body, maintained by Postgres itself.
    tsv           tsvector GENERATED ALWAYS AS (
                      setweight(to_tsvector('english', heading_path), 'A') ||
                      setweight(to_tsvector('english', content), 'B')
                  ) STORED
);

CREATE INDEX IF NOT EXISTS chunks_embedding_hnsw ON chunks USING hnsw (embedding vector_cosine_ops);
CREATE INDEX IF NOT EXISTS chunks_tsv_gin ON chunks USING gin (tsv);
CREATE INDEX IF NOT EXISTS chunks_tenant_idx ON chunks (tenant_id);
CREATE INDEX IF NOT EXISTS chunks_doc_idx ON chunks (document_id);
