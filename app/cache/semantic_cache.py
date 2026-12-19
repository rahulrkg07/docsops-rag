"""Two-level semantic answer cache on Redis, with single-flight stampede protection.

    L1  exact:    sha256(normalized query) -> answer             O(1)
    L2  semantic: cosine(query_vec, cached_vecs) >= threshold    O(n) per tenant, n is capped

Invalidation is O(1) via generation numbers: every key lives under
`docsops:cache:{tenant}:{generation}:...`. Re-indexing any document INCRs the tenant's
generation, so all older entries become unreachable at once and simply age out via TTL.
No scans, no fan-out deletes, and nothing stale is ever served after a doc changes.

Single-flight: when N identical queries miss at the same moment, one request (the leader)
takes a short Redis lock (SET NX PX) and calls the LLM. Followers poll L1 for the leader's
result instead of making N expensive LLM calls. It's the same PENDING -> VALID idea as a
thread-safe cache-miss fill, applied across processes.
"""

import asyncio
import hashlib
import json
import re
import secrets
import time
from dataclasses import dataclass

import numpy as np
import redis.asyncio as redis

from app.config import Settings
from app.observability import CACHE_EVENTS

# Compare-and-delete so a leader whose lock already expired can't delete someone else's lock.
_RELEASE_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end
"""


def normalize_query(q: str) -> str:
    return re.sub(r"\s+", " ", q.strip().lower()).rstrip("?!. ")


@dataclass
class CacheHit:
    kind: str  # exact | semantic | coalesced
    value: dict
    similarity: float = 1.0


class SemanticCache:
    def __init__(self, r: redis.Redis, settings: Settings):
        self.r = r
        self.s = settings
        self._release = r.register_script(_RELEASE_LUA)

    # ---------- generations (index versioning) ----------
    async def generation(self, tenant_id: str) -> int:
        v = await self.r.get(f"docsops:gen:{tenant_id}")
        return int(v) if v else 0

    async def bump_generation(self, tenant_id: str) -> int:
        return await self.r.incr(f"docsops:gen:{tenant_id}")

    async def namespace(self, tenant_id: str, config_key: str) -> str:
        return f"docsops:cache:{tenant_id}:{await self.generation(tenant_id)}:{config_key}"

    # ---------- lookup ----------
    async def lookup(self, ns: str, query: str, qvec: np.ndarray) -> CacheHit | None:
        if not self.s.cache_enabled:
            return None
        exact = await self._get_exact(ns, query)
        if exact is not None:
            CACHE_EVENTS.labels("exact_hit").inc()
            return CacheHit("exact", exact)

        sem = await self._get_semantic(ns, qvec)
        if sem is not None:
            CACHE_EVENTS.labels("semantic_hit").inc()
            return sem
        CACHE_EVENTS.labels("miss").inc()
        return None

    async def _get_exact(self, ns: str, query: str) -> dict | None:
        entry_id = await self.r.get(f"{ns}:exact:{_qhash(query)}")
        if entry_id is None:
            return None
        raw = await self.r.hget(f"{ns}:entries", entry_id)
        if raw is None:
            return None
        await self.r.zadd(f"{ns}:lru", {entry_id: time.time()})
        return json.loads(raw)

    async def _get_semantic(self, ns: str, qvec: np.ndarray) -> CacheHit | None:
        vecs = await self.r.hgetall(f"{ns}:vecs")
        if not vecs:
            return None
        ids = list(vecs.keys())
        matrix = np.stack([np.frombuffer(vecs[i], dtype=np.float32) for i in ids])
        q = qvec.astype(np.float32)
        q = q / (np.linalg.norm(q) or 1.0)
        sims = matrix @ q  # cached vectors are stored normalized
        best = int(np.argmax(sims))
        if float(sims[best]) < self.s.cache_similarity_threshold:
            return None
        raw = await self.r.hget(f"{ns}:entries", ids[best])
        if raw is None:
            return None
        await self.r.zadd(f"{ns}:lru", {ids[best]: time.time()})
        return CacheHit("semantic", json.loads(raw), float(sims[best]))

    # ---------- write ----------
    async def put(self, ns: str, query: str, qvec: np.ndarray, value: dict) -> None:
        if not self.s.cache_enabled:
            return
        entry_id = _qhash(query)
        q = qvec.astype(np.float32)
        q = q / (np.linalg.norm(q) or 1.0)
        ttl = self.s.cache_ttl_seconds
        keys = [f"{ns}:entries", f"{ns}:vecs", f"{ns}:lru", f"{ns}:exact:{entry_id}"]
        async with self.r.pipeline(transaction=True) as p:
            p.hset(keys[0], entry_id, json.dumps(value))
            p.hset(keys[1], entry_id, q.tobytes())
            p.zadd(keys[2], {entry_id: time.time()})
            p.set(keys[3], entry_id, ex=ttl)
            for k in keys[:3]:
                p.expire(k, ttl)
            await p.execute()
        await self._evict(ns)

    async def _evict(self, ns: str) -> None:
        """Bound L2 scan cost: keep only the most recently used N entries per namespace."""
        overflow = await self.r.zcard(f"{ns}:lru") - self.s.cache_max_entries_per_tenant
        if overflow <= 0:
            return
        victims = await self.r.zrange(f"{ns}:lru", 0, overflow - 1)
        if victims:
            async with self.r.pipeline(transaction=True) as p:
                p.zrem(f"{ns}:lru", *victims)
                p.hdel(f"{ns}:entries", *victims)
                p.hdel(f"{ns}:vecs", *victims)
                for v in victims:
                    p.delete(f"{ns}:exact:{v.decode() if isinstance(v, bytes) else v}")
                await p.execute()

    # ---------- single-flight ----------
    async def acquire_or_wait(self, ns: str, query: str) -> tuple[str | None, CacheHit | None]:
        """Returns (lock_token, None) if we are the leader, or (None, hit) if a concurrent
        leader produced the answer while we waited. On timeout we become a leader anyway:
        degraded latency is better than an error."""
        if not self.s.cache_enabled:
            return None, None
        lock_key = f"{ns}:lock:{_qhash(query)}"
        token = secrets.token_hex(8)
        if await self.r.set(lock_key, token, nx=True, px=self.s.cache_lock_ttl_ms):
            return token, None

        deadline = time.monotonic() + self.s.cache_lock_wait_ms / 1000
        delay = 0.02
        while time.monotonic() < deadline:
            await asyncio.sleep(delay)
            delay = min(delay * 2, 0.25)
            value = await self._get_exact(ns, query)
            if value is not None:
                CACHE_EVENTS.labels("coalesced").inc()
                return None, CacheHit("coalesced", value)
            if not await self.r.exists(lock_key):  # leader died or gave up
                if await self.r.set(lock_key, token, nx=True, px=self.s.cache_lock_ttl_ms):
                    return token, None
        CACHE_EVENTS.labels("lock_timeout").inc()
        return None, None

    async def release(self, ns: str, query: str, token: str | None) -> None:
        if token:
            await self._release(keys=[f"{ns}:lock:{_qhash(query)}"], args=[token])


def _qhash(query: str) -> str:
    return hashlib.sha256(normalize_query(query).encode()).hexdigest()[:32]
