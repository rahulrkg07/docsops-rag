"""Per-tenant sliding-window rate limiter (Redis sorted set, atomic via Lua).

Protects the LLM budget from one noisy tenant. Shared across all API replicas because
state lives in Redis, not in process memory.
"""

import time
import uuid

import redis.asyncio as redis

_LUA = """
local key, now, window, limit, member = KEYS[1], tonumber(ARGV[1]), tonumber(ARGV[2]),
                                        tonumber(ARGV[3]), ARGV[4]
redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local count = redis.call('ZCARD', key)
if count >= limit then return 0 end
redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, window)
return 1
"""


class RateLimiter:
    def __init__(self, r: redis.Redis, limit_per_minute: int):
        self.limit = limit_per_minute
        self._script = r.register_script(_LUA)

    async def allow(self, tenant_id: str) -> bool:
        if self.limit <= 0:
            return True
        now_ms = int(time.time() * 1000)
        ok = await self._script(
            keys=[f"docsops:rl:{tenant_id}"],
            args=[now_ms, 60_000, self.limit, f"{now_ms}-{uuid.uuid4().hex[:8]}"],
        )
        return bool(ok)
