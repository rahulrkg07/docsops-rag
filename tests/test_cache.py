import asyncio

import numpy as np
import pytest

from app.cache.semantic_cache import SemanticCache, _qhash, normalize_query
from app.config import Settings
from app.ratelimit import RateLimiter
from tests.conftest import needs_services

pytestmark = needs_services


def _vec(*xs) -> np.ndarray:
    v = np.zeros(8, dtype=np.float32)
    v[: len(xs)] = xs
    return v


@pytest.fixture
def settings() -> Settings:
    return Settings(
        cache_similarity_threshold=0.9, cache_max_entries_per_tenant=3, cache_lock_wait_ms=3000
    )


async def test_exact_then_semantic_then_miss(redis_client, settings, tenant):
    cache = SemanticCache(redis_client, settings)
    ns = await cache.namespace(tenant, "cfg")
    await cache.put(ns, "How do I restart payments?", _vec(1, 0), {"answer": "A"})

    hit = await cache.lookup(ns, "  how do I RESTART payments  ", _vec(0, 1))
    assert hit.kind == "exact" and hit.value["answer"] == "A"

    hit = await cache.lookup(ns, "payments restart procedure", _vec(0.99, 0.05))
    assert hit.kind == "semantic" and hit.similarity > 0.9

    assert await cache.lookup(ns, "unrelated", _vec(0, 1)) is None


async def test_generation_bump_invalidates_everything(redis_client, settings, tenant):
    cache = SemanticCache(redis_client, settings)
    ns = await cache.namespace(tenant, "cfg")
    await cache.put(ns, "q", _vec(1), {"answer": "old"})
    await cache.bump_generation(tenant)
    ns2 = await cache.namespace(tenant, "cfg")
    assert ns2 != ns
    assert await cache.lookup(ns2, "q", _vec(1)) is None


async def test_lru_eviction_bounds_namespace(redis_client, settings, tenant):
    cache = SemanticCache(redis_client, settings)
    ns = await cache.namespace(tenant, "cfg")
    for i in range(5):
        await cache.put(ns, f"question {i}", _vec(*([0] * i), 1), {"answer": str(i)})
    assert await redis_client.zcard(f"{ns}:lru") == 3
    assert await cache.lookup(ns, "question 0", _vec(0, 0, 0, 0, 0, 0, 0, 1)) is None
    assert (await cache.lookup(ns, "question 4", _vec(0, 0, 0, 0, 1))).value["answer"] == "4"


async def test_single_flight_coalesces_concurrent_misses(redis_client, settings, tenant):
    """10 concurrent identical misses -> exactly one leader does the expensive work."""
    cache = SemanticCache(redis_client, settings)
    ns = await cache.namespace(tenant, "cfg")
    expensive_calls = 0

    async def request():
        nonlocal expensive_calls
        token, hit = await cache.acquire_or_wait(ns, "same question")
        if hit is not None:
            return hit.kind
        expensive_calls += 1
        await asyncio.sleep(0.2)  # simulated LLM call
        await cache.put(ns, "same question", _vec(1), {"answer": "x"})
        await cache.release(ns, "same question", token)
        return "leader"

    kinds = await asyncio.gather(*(request() for _ in range(10)))
    assert expensive_calls == 1
    assert kinds.count("leader") == 1 and kinds.count("coalesced") == 9


async def test_release_only_deletes_own_lock(redis_client, settings, tenant):
    cache = SemanticCache(redis_client, settings)
    ns = await cache.namespace(tenant, "cfg")
    token, _ = await cache.acquire_or_wait(ns, "q")
    await cache.release(ns, "q", "someone-elses-token")
    assert await redis_client.exists(f"{ns}:lock:{_qhash('q')}")
    await cache.release(ns, "q", token)


async def test_rate_limiter(redis_client, tenant):
    rl = RateLimiter(redis_client, limit_per_minute=3)
    results = [await rl.allow(tenant) for _ in range(5)]
    assert results == [True, True, True, False, False]
    assert await rl.allow(tenant + "-other")  # limits are per tenant


def test_normalize_query():
    assert normalize_query("  How   do I fix it?? ") == "how do i fix it"
