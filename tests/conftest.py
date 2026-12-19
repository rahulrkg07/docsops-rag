import os
import uuid

import pytest

# Tests always use the deterministic embedder and the offline LLM: no downloads, no API spend.
os.environ.setdefault("DOCSOPS_EMBEDDER", "hash")
os.environ.setdefault("DOCSOPS_LLM_PROVIDER", "extractive")
os.environ.setdefault("DOCSOPS_INGEST_MODE", "inline")
os.environ.setdefault("DOCSOPS_REDIS_URL", "redis://localhost:6379/15")
os.environ.setdefault(
    "DOCSOPS_DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/docsops"
)


def _services_up() -> bool:
    import asyncio

    import asyncpg
    import redis

    try:
        redis.from_url(os.environ["DOCSOPS_REDIS_URL"]).ping()

        async def pg():
            c = await asyncpg.connect(os.environ["DOCSOPS_DATABASE_URL"], timeout=2)
            await c.close()

        asyncio.run(pg())
        return True
    except Exception:  # noqa: BLE001
        return False


SERVICES_UP = _services_up()
needs_services = pytest.mark.skipif(not SERVICES_UP, reason="Postgres/Redis not available")


@pytest.fixture
def tenant() -> str:
    return f"t-{uuid.uuid4().hex[:10]}"


@pytest.fixture
async def redis_client():
    import redis.asyncio as redis

    r = redis.from_url(os.environ["DOCSOPS_REDIS_URL"])
    yield r
    await r.aclose()


@pytest.fixture(scope="session")
async def app_client():
    """The real FastAPI app with its real lifespan, talking to real Postgres + Redis."""
    import httpx

    from app.config import get_settings
    from app.main import app, lifespan

    get_settings.cache_clear()
    async with lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client
