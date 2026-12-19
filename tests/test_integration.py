"""End-to-end tests through the real HTTP API, Postgres (pgvector) and Redis."""

import asyncio
import json

import pytest

from tests.conftest import needs_services

pytestmark = needs_services

RUNBOOK = """# Runbook: Payments Latency

## Diagnosis

Check `pool.waiting` on payments-api. If pool.waiting is above 20 the connection pool is
saturated.

## Mitigation

Scale the deployment to 12 replicas. Never raise DB_POOL_MAX above 40 per replica.
"""

OTHER = """# Kafka Lag

## Mitigation

Lower max.poll.records to 100 to stop CommitFailedException rebalance storms.
"""


async def _put(client, tenant, uri, content):
    r = await client.post(
        f"/v1/tenants/{tenant}/documents/text", json={"source_uri": uri, "content": content}
    )
    assert r.status_code == 202, r.text
    return r.json()


async def _ask(client, tenant, question, **kw):
    r = await client.post(f"/v1/tenants/{tenant}/query", json={"question": question, **kw})
    assert r.status_code == 200, r.text
    return r.json()


async def test_ingest_and_query_with_citations(app_client, tenant):
    res = await _put(app_client, tenant, "payments.md", RUNBOOK)
    assert res["status"] == "ready" and res["chunks"] >= 2 and res["reused"] == 0
    await _put(app_client, tenant, "kafka.md", OTHER)

    out = await _ask(app_client, tenant, "What is the limit for DB_POOL_MAX?")
    assert out["grounded"] is True
    assert out["citations"][0]["source_uri"] == "payments.md"
    assert "40" in out["answer"]
    assert set(out["timings_ms"]) >= {"embed_query", "retrieve", "total"}


async def test_reupload_identical_is_noop_and_edit_reuses_embeddings(app_client, tenant):
    first = await _put(app_client, tenant, "payments.md", RUNBOOK)
    again = await _put(app_client, tenant, "payments.md", RUNBOOK)
    assert again["status"] == "unchanged" and again["version"] == first["version"]

    edited = await _put(
        app_client, tenant, "payments.md", RUNBOOK.replace("12 replicas", "16 replicas")
    )
    assert edited["version"] == first["version"] + 1
    assert edited["reused"] >= 1  # the Diagnosis section was not re-embedded
    assert edited["embedded"] == 1  # only the edited Mitigation chunk was


async def test_cache_hit_then_invalidated_by_reindex(app_client, tenant):
    await _put(app_client, tenant, "payments.md", RUNBOOK)
    q = "How many replicas should payments-api scale to?"
    a1 = await _ask(app_client, tenant, q)
    a2 = await _ask(app_client, tenant, q)
    assert a1["cache"] == "miss" and a2["cache"] == "exact"
    assert "12" in a2["answer"]

    await _put(app_client, tenant, "payments.md", RUNBOOK.replace("12 replicas", "16 replicas"))
    a3 = await _ask(app_client, tenant, q)
    assert a3["cache"] == "miss"  # the generation bump made the old answer unreachable
    assert "16" in a3["answer"] and "12" not in a3["answer"]


async def test_tenant_isolation(app_client, tenant):
    await _put(app_client, tenant, "payments.md", RUNBOOK)
    out = await _ask(app_client, tenant + "-other", "What is DB_POOL_MAX?")
    assert out["citations"] == [] and out["sources"] == []


async def test_streaming_sse(app_client, tenant):
    await _put(app_client, tenant, "kafka.md", OTHER)
    events = []
    async with app_client.stream(
        "POST",
        f"/v1/tenants/{tenant}/query",
        json={"question": "How do I stop CommitFailedException?", "stream": True},
    ) as r:
        assert r.headers["content-type"].startswith("text/event-stream")
        async for line in r.aiter_lines():
            if line.startswith("data: "):
                events.append(json.loads(line[6:]))
    types = [e["type"] for e in events]
    assert types[0] == "sources" and "token" in types and types[-1] == "done"


async def test_delete_document(app_client, tenant):
    doc = await _put(app_client, tenant, "kafka.md", OTHER)
    r = await app_client.delete(f"/v1/tenants/{tenant}/documents/{doc['document_id']}")
    assert r.status_code == 204
    listing = (await app_client.get(f"/v1/tenants/{tenant}/documents")).json()
    assert listing == []


async def test_file_upload_and_validation(app_client, tenant):
    r = await app_client.post(
        f"/v1/tenants/{tenant}/documents",
        files={"file": ("guide.md", RUNBOOK.encode(), "text/markdown")},
    )
    assert r.status_code == 202 and r.json()["status"] == "ready"
    r = await app_client.post(
        f"/v1/tenants/{tenant}/documents",
        files={"file": ("bin.exe", b"\x00\x01", "application/octet-stream")},
    )
    assert r.status_code == 415
    r = await app_client.post("/v1/tenants/bad%20tenant!/query", json={"question": "hi there"})
    assert r.status_code == 422


async def test_health_and_metrics(app_client):
    assert (await app_client.get("/healthz")).json() == {"status": "ok"}
    body = (await app_client.get("/metrics")).text
    assert "rag_stage_latency_seconds" in body


# ------------------------------------------------------------------ queue + worker
@pytest.fixture
async def worker_env(app_client):
    import uuid as _uuid

    from app.ingestion.worker import Worker
    from app.main import app

    s = app.state.settings.model_copy(
        update={
            "ingest_stream": f"test:ingest:{_uuid.uuid4().hex[:6]}",
            "ingest_dlq_stream": f"test:dlq:{_uuid.uuid4().hex[:6]}",
            "ingest_claim_idle_ms": 50,
            "ingest_max_attempts": 2,
        }
    )
    w = Worker(s, app.state.pool, app.state.redis, app.state.embedder, app.state.cache)
    return s, w, app


async def _run_worker_briefly(w, seconds=1.5):
    task = asyncio.create_task(w.run())
    await asyncio.sleep(seconds)
    w.stop()
    await asyncio.wait_for(task, 5)


async def test_worker_processes_queue_and_skips_stale_versions(worker_env, tenant):
    from app.ingestion.pipeline import upsert_document
    from app.ingestion.worker import enqueue

    s, w, app = worker_env
    pool = app.state.pool
    v1 = await upsert_document(pool, tenant, "doc.md", "Doc", RUNBOOK)
    await enqueue(app.state.redis, s, v1.document_id, v1.version)
    v2 = await upsert_document(pool, tenant, "doc.md", "Doc", RUNBOOK + "\nExtra line.")
    await enqueue(app.state.redis, s, v2.document_id, v2.version)

    await _run_worker_briefly(w)

    row = await pool.fetchrow(
        "SELECT status, version, chunk_count FROM documents WHERE id=$1", v1.document_id
    )
    assert row["status"] == "ready" and row["version"] == 2 and row["chunk_count"] >= 2
    pending = await app.state.redis.xpending(s.ingest_stream, s.ingest_group)
    assert pending["pending"] == 0  # both jobs acked (the stale one as a no-op)


async def test_worker_dead_letters_poison_jobs(worker_env, tenant, monkeypatch):
    from app.ingestion import worker as worker_mod
    from app.ingestion.pipeline import upsert_document
    from app.ingestion.worker import enqueue

    s, w, app = worker_env

    async def boom(*a, **kw):
        raise RuntimeError("embedding service down")

    monkeypatch.setattr(worker_mod, "index_document", boom)
    up = await upsert_document(app.state.pool, tenant, "poison.md", "P", OTHER)
    await enqueue(app.state.redis, s, up.document_id, up.version)

    await _run_worker_briefly(w, seconds=2.5)  # attempt 1, reclaim after idle, attempt 2

    assert await app.state.redis.xlen(s.ingest_dlq_stream) == 1
    status = await app.state.pool.fetchval(
        "SELECT status FROM documents WHERE id=$1", up.document_id
    )
    assert status == "failed"
