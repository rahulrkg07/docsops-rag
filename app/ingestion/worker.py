"""Ingestion worker: Redis Streams consumer group with at-least-once delivery.

    API --XADD--> [docsops:ingest] --XREADGROUP--> worker-1, worker-2, ... --XACK
                                        |
                       XAUTOCLAIM (jobs idle > N ms; their worker crashed)
                                        |
                        after max attempts --> [docsops:ingest:dlq]

At-least-once delivery means a job can run twice. That's safe here because indexing is
idempotent and version-checked (see pipeline.py), so duplicates are cheap no-ops.

Run with:  python -m app.ingestion.worker
"""

import asyncio
import os
import signal
import socket
import uuid

import redis.asyncio as redis
from redis.exceptions import ResponseError

from app.cache.semantic_cache import SemanticCache
from app.config import Settings, get_settings
from app.db import create_pool
from app.ingestion.pipeline import index_document, mark_failed
from app.observability import INGEST_JOBS, configure_logging, log
from app.retrieval.embeddings import build_embedder


async def enqueue(r: redis.Redis, settings: Settings, document_id: uuid.UUID, version: int) -> str:
    return await r.xadd(
        settings.ingest_stream,
        {"document_id": str(document_id), "version": str(version)},
        maxlen=100_000,
        approximate=True,
    )


async def ensure_group(r: redis.Redis, settings: Settings) -> None:
    try:
        await r.xgroup_create(settings.ingest_stream, settings.ingest_group, id="0", mkstream=True)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


class Worker:
    def __init__(self, settings: Settings, pool, r: redis.Redis, embedder, cache: SemanticCache):
        self.s = settings
        self.pool = pool
        self.r = r
        self.embedder = embedder
        self.cache = cache
        self.name = f"{socket.gethostname()}-{os.getpid()}"
        self._stopping = asyncio.Event()

    def stop(self) -> None:
        self._stopping.set()

    async def run(self) -> None:
        await ensure_group(self.r, self.s)
        log.info("worker %s consuming %s", self.name, self.s.ingest_stream)
        while not self._stopping.is_set():
            # 1) Steal jobs that a crashed worker left pending for too long.
            _, claimed, _ = await self.r.xautoclaim(
                self.s.ingest_stream,
                self.s.ingest_group,
                self.name,
                min_idle_time=self.s.ingest_claim_idle_ms,
                start_id="0-0",
                count=10,
            )
            for msg_id, fields in claimed:
                await self._handle(msg_id, fields)

            # 2) Block briefly for new jobs.
            resp = await self.r.xreadgroup(
                self.s.ingest_group,
                self.name,
                {self.s.ingest_stream: ">"},
                count=10,
                block=2000,
            )
            for _stream, messages in resp or []:
                for msg_id, fields in messages:
                    await self._handle(msg_id, fields)
        log.info("worker %s stopped", self.name)

    async def _handle(self, msg_id, fields) -> None:
        fields = {_s(k): _s(v) for k, v in fields.items()}
        doc_id = uuid.UUID(fields["document_id"])
        attempts_key = f"{self.s.ingest_stream}:attempts:{_s(msg_id)}"
        attempts = await self.r.incr(attempts_key)
        await self.r.expire(attempts_key, 86_400)
        try:
            result = await index_document(
                self.pool,
                self.embedder,
                self.s,
                doc_id,
                expected_version=int(fields["version"]),
                invalidator=self.cache,
            )
            INGEST_JOBS.labels(result.status).inc()
            log.info(
                "indexed doc=%s status=%s chunks=%d embedded=%d reused=%d",
                doc_id,
                result.status,
                result.chunks,
                result.embedded,
                result.reused,
            )
            await self._ack(msg_id, attempts_key)
        except Exception as e:  # noqa: BLE001 - any failure is retried, then dead-lettered
            log.exception("ingest failed doc=%s attempt=%d", doc_id, attempts)
            if attempts >= self.s.ingest_max_attempts:
                INGEST_JOBS.labels("dead_lettered").inc()
                await self.r.xadd(self.s.ingest_dlq_stream, {**fields, "error": str(e)[:500]})
                await mark_failed(self.pool, doc_id, str(e))
                await self._ack(msg_id, attempts_key)
            else:
                INGEST_JOBS.labels("retry").inc()
                # Leave it un-acked: XAUTOCLAIM will redeliver after ingest_claim_idle_ms,
                # which doubles as a simple retry backoff.

    async def _ack(self, msg_id, attempts_key: str) -> None:
        await self.r.xack(self.s.ingest_stream, self.s.ingest_group, msg_id)
        await self.r.delete(attempts_key)


def _s(v) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


async def main() -> None:
    configure_logging()
    settings = get_settings()
    pool = await create_pool(settings)
    r = redis.from_url(settings.redis_url)
    embedder = build_embedder(settings)
    worker = Worker(settings, pool, r, embedder, SemanticCache(r, settings))

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, worker.stop)  # graceful drain on deploys
    try:
        await worker.run()
    finally:
        await pool.close()
        await r.aclose()


if __name__ == "__main__":
    asyncio.run(main())
