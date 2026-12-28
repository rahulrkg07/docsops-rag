"""Protections for public deployments: admin token, per-IP limit, daily budget, seeding."""

from contextlib import contextmanager
from datetime import UTC, datetime

from app.db import normalize_dsn
from app.ratelimit import DailyBudget, RateLimiter
from tests.conftest import needs_services


def test_normalize_dsn_strips_unsupported_params_and_handles_poolers():
    dsn, extra = normalize_dsn(
        "postgresql://u:p@ep-x-123.us-east-2.aws.neon.tech/db?sslmode=require&channel_binding=require"
    )
    assert dsn == "postgresql://u:p@ep-x-123.us-east-2.aws.neon.tech/db?sslmode=require"
    assert extra == {}
    _, extra = normalize_dsn("postgresql://u:p@ep-x-123-pooler.neon.tech/db?sslmode=require")
    assert extra == {"statement_cache_size": 0}


@contextmanager
def _settings(app, **changes):
    old = app.state.settings
    app.state.settings = old.model_copy(update=changes)
    try:
        yield
    finally:
        app.state.settings = old


@needs_services
async def test_admin_token_guards_writes_but_not_queries(app_client, tenant):
    from app.main import app

    body = {"source_uri": "a.md", "content": "# A\n\nSome text about pools."}
    url = f"/v1/tenants/{tenant}/documents/text"
    with _settings(app, admin_token="s3cret"):
        assert (await app_client.post(url, json=body)).status_code == 401
        bad = await app_client.post(url, json=body, headers={"X-Admin-Token": "nope"})
        assert bad.status_code == 401
        ok = await app_client.post(url, json=body, headers={"X-Admin-Token": "s3cret"})
        assert ok.status_code == 202
        q = await app_client.post(f"/v1/tenants/{tenant}/query", json={"question": "pools?"})
        assert q.status_code == 200
        assert (await app_client.get("/v1/info")).json()["read_only"] is True


@needs_services
async def test_per_ip_limit_uses_trusted_proxy_hop(app_client, tenant):
    from app.main import app

    old = app.state.ip_limiter
    app.state.ip_limiter = RateLimiter(app.state.redis, limit_per_minute=2)
    try:
        with _settings(app, trusted_proxy_hops=1):
            url = f"/v1/tenants/{tenant}/query"
            # A client can put anything at the front of X-Forwarded-For, but the last entry is
            # appended by the trusted proxy, so spoofing the first value doesn't help.
            codes = []
            for i in range(3):
                h = {"X-Forwarded-For": f"1.2.3.{i}, 203.0.113.{hash(tenant) % 250}"}
                r = await app_client.post(url, json={"question": "hello there"}, headers=h)
                codes.append(r.status_code)
            assert codes == [200, 200, 429]
    finally:
        app.state.ip_limiter = old


@needs_services
async def test_daily_budget_blocks_llm_calls_but_not_cache_hits(app_client, tenant):
    from app.main import app

    await app_client.post(
        f"/v1/tenants/{tenant}/documents/text",
        json={"source_uri": "p.md", "content": "# Pool\n\nNever raise DB_POOL_MAX above 40."},
    )
    rag = app.state.rag
    old = rag.budget
    await app.state.redis.delete(f"docsops:budget:{datetime.now(UTC):%Y-%m-%d}")
    rag.budget = DailyBudget(app.state.redis, limit_per_day=1)
    try:
        url = f"/v1/tenants/{tenant}/query"
        first = await app_client.post(url, json={"question": "What is the DB_POOL_MAX limit?"})
        assert first.json()["cache"] == "miss"
        again = await app_client.post(url, json={"question": "What is the DB_POOL_MAX limit?"})
        assert again.json()["cache"] == "exact"  # cached answers don't spend budget
        new = await app_client.post(url, json={"question": "Which section talks about pools?"})
        assert new.status_code == 422 and "daily question limit" in new.json()["message"]
    finally:
        rag.budget = old
        await app.state.redis.delete(f"docsops:budget:{datetime.now(UTC):%Y-%m-%d}")


@needs_services
async def test_seed_is_idempotent(app_client, tenant, tmp_path):
    from app.main import app, seed

    (tmp_path / "one.md").write_text("# One\n\nFirst doc.")
    (tmp_path / "two.md").write_text("# Two\n\nSecond doc.")
    await seed(tenant, tmp_path)
    await seed(tenant, tmp_path)  # second run: everything unchanged
    rows = await app.state.pool.fetch(
        "SELECT source_uri, version, status FROM documents WHERE tenant_id=$1 ORDER BY 1", tenant
    )
    assert [(r["source_uri"], r["version"], r["status"]) for r in rows] == [
        ("one.md", 1, "ready"),
        ("two.md", 1, "ready"),
    ]


@needs_services
async def test_llm_failure_returns_clean_error_not_500(app_client, tenant):
    from app.main import app

    class BrokenLLM:
        name = "broken"

        async def stream_answer(self, question, chunks):
            raise TypeError("Could not resolve authentication method")
            yield  # pragma: no cover - makes this an async generator

    await app_client.post(
        f"/v1/tenants/{tenant}/documents/text",
        json={"source_uri": "p.md", "content": "# Pool\n\nNever raise DB_POOL_MAX above 40."},
    )
    rag = app.state.rag
    old = rag.llm
    rag.llm = BrokenLLM()
    try:
        r = await app_client.post(f"/v1/tenants/{tenant}/query", json={"question": "DB_POOL_MAX?"})
        assert r.status_code == 422
        body = r.json()
        assert body["type"] == "error" and "temporarily unavailable" in body["message"]
        assert "authentication" not in body["message"]  # no provider internals leak out
        assert body["sources"]  # retrieval still worked and is shown
    finally:
        rag.llm = old
