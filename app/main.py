"""FastAPI service. Run: uvicorn app.main:app --reload"""

import json
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

import redis.asyncio as redis
from fastapi import Depends, FastAPI, File, Form, HTTPException, UploadFile
from fastapi import Path as PathParam
from fastapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from app.cache.semantic_cache import SemanticCache
from app.config import get_settings
from app.db import create_pool
from app.generation.llm import build_llm
from app.ingestion.parsers import UnsupportedFileType, guess_title, normalize_text, parse_bytes
from app.ingestion.pipeline import delete_document, index_document, upsert_document
from app.ingestion.worker import enqueue
from app.observability import RATE_LIMITED, configure_logging
from app.rag import RAGService
from app.ratelimit import RateLimiter
from app.retrieval.embeddings import build_embedder
from app.retrieval.reranker import build_reranker
from app.retrieval.search import Retriever

TENANT_RE = r"^[A-Za-z0-9_-]{1,64}$"
STATIC = Path(__file__).with_name("static")


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    s = get_settings()
    pool = await create_pool(s)
    r = redis.from_url(s.redis_url)
    embedder = build_embedder(s)
    cache = SemanticCache(r, s)
    retriever = Retriever(pool, embedder, build_reranker(s), s)
    app.state.settings = s
    app.state.pool = pool
    app.state.redis = r
    app.state.embedder = embedder
    app.state.cache = cache
    app.state.limiter = RateLimiter(r, s.rate_limit_per_minute)
    app.state.rag = RAGService(s, embedder, retriever, build_llm(s), cache)
    try:
        yield
    finally:
        await pool.close()
        await r.aclose()


app = FastAPI(title="DocsOps RAG", version="0.1.0", lifespan=lifespan)
Tenant = PathParam(..., pattern=TENANT_RE)


# ---------------------------------------------------------------- ingestion
class TextDocument(BaseModel):
    source_uri: str = Field(..., min_length=1, max_length=1024)
    content: str = Field(..., min_length=1)
    title: str | None = None


async def _ingest(tenant: str, source_uri: str, title: str, text: str) -> dict:
    s, pool = app.state.settings, app.state.pool
    if not text.strip():
        raise HTTPException(422, "document has no extractable text")
    up = await upsert_document(pool, tenant, source_uri, title, text)
    body = {"document_id": str(up.document_id), "version": up.version, "changed": up.changed}
    if not up.changed:
        return {**body, "status": "unchanged"}
    if s.ingest_mode == "inline":
        res = await index_document(
            pool, app.state.embedder, s, up.document_id, up.version, invalidator=app.state.cache
        )
        return {
            **body,
            "status": res.status,
            "chunks": res.chunks,
            "embedded": res.embedded,
            "reused": res.reused,
        }
    await enqueue(app.state.redis, s, up.document_id, up.version)
    return {**body, "status": "queued"}


@app.post("/v1/tenants/{tenant}/documents", status_code=202)
async def upload_document(
    tenant: str = Tenant,
    file: UploadFile = File(...),
    source_uri: str | None = Form(None),
):
    data = await file.read(app.state.settings.max_upload_bytes + 1)
    if len(data) > app.state.settings.max_upload_bytes:
        raise HTTPException(413, "file too large")
    try:
        text = parse_bytes(file.filename or "upload.txt", data)
    except UnsupportedFileType as e:
        raise HTTPException(415, str(e)) from e
    uri = source_uri or file.filename or str(uuid.uuid4())
    return await _ingest(tenant, uri, guess_title(uri, text), text)


@app.post("/v1/tenants/{tenant}/documents/text", status_code=202)
async def upload_text(doc: TextDocument, tenant: str = Tenant):
    text = normalize_text(doc.content)
    return await _ingest(
        tenant, doc.source_uri, doc.title or guess_title(doc.source_uri, text), text
    )


@app.get("/v1/tenants/{tenant}/documents")
async def list_documents(tenant: str = Tenant, limit: int = 100, offset: int = 0):
    rows = await app.state.pool.fetch(
        """SELECT id, source_uri, title, version, status, error, chunk_count, updated_at
           FROM documents WHERE tenant_id = $1 ORDER BY updated_at DESC LIMIT $2 OFFSET $3""",
        tenant,
        min(limit, 500),
        offset,
    )
    return [
        {**dict(r), "id": str(r["id"]), "updated_at": r["updated_at"].isoformat()} for r in rows
    ]


@app.get("/v1/tenants/{tenant}/documents/{document_id}")
async def get_document(document_id: uuid.UUID, tenant: str = Tenant):
    r = await app.state.pool.fetchrow(
        """SELECT id, source_uri, title, version, status, error, chunk_count, updated_at
           FROM documents WHERE id = $1 AND tenant_id = $2""",
        document_id,
        tenant,
    )
    if r is None:
        raise HTTPException(404, "document not found")
    return {**dict(r), "id": str(r["id"]), "updated_at": r["updated_at"].isoformat()}


@app.delete("/v1/tenants/{tenant}/documents/{document_id}", status_code=204)
async def remove_document(document_id: uuid.UUID, tenant: str = Tenant):
    if not await delete_document(app.state.pool, tenant, document_id, app.state.cache):
        raise HTTPException(404, "document not found")
    return Response(status_code=204)


# ---------------------------------------------------------------- query
class QueryRequest(BaseModel):
    question: str = Field(..., min_length=2, max_length=2000)
    mode: Literal["vector", "keyword", "hybrid"] | None = None
    top_k: int | None = Field(None, ge=1, le=20)
    rerank: bool | None = None
    stream: bool = False


async def rate_limited(tenant: str = Tenant) -> str:
    if not await app.state.limiter.allow(tenant):
        RATE_LIMITED.inc()
        raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": "60"})
    return tenant


@app.post("/v1/tenants/{tenant}/query")
async def query(req: QueryRequest, tenant: str = Depends(rate_limited)):
    rag: RAGService = app.state.rag
    kw = {"mode": req.mode, "top_k": req.top_k, "rerank": req.rerank}
    if not req.stream:
        result = await rag.answer(tenant, req.question, **kw)
        if result.get("type") == "error":
            return JSONResponse(result, status_code=422)
        return result

    async def sse():
        # Server-Sent Events: one JSON event per line; the UI renders tokens as they arrive.
        async for ev in rag.answer_stream(tenant, req.question, **kw):
            yield f"event: {ev['type']}\ndata: {json.dumps(ev)}\n\n"

    return StreamingResponse(
        sse(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ---------------------------------------------------------------- ops
@app.get("/healthz")
async def healthz():
    try:
        await app.state.pool.fetchval("SELECT 1")
        await app.state.redis.ping()
    except Exception as e:  # noqa: BLE001
        return JSONResponse({"status": "unhealthy", "error": str(e)}, status_code=503)
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/")
async def ui():
    return FileResponse(STATIC / "index.html")
