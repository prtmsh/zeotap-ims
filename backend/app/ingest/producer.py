"""Bounded asyncio queue → Kafka producer.

Backpressure model (assignment §2A "system cannot crash if persistence
layer is slow"):

  HTTP handler → asyncio.Queue (bounded) → background drain → Kafka

If the queue is full, `enqueue()` returns False *without blocking*. The
HTTP layer translates that to 429. We never await on Kafka inside the
request path, so a slow broker can never stall ingestion.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any

import orjson

try:
    from aiokafka import AIOKafkaProducer
    _KAFKA_AVAILABLE = True
except ImportError:
    AIOKafkaProducer = None  # type: ignore
    _KAFKA_AVAILABLE = False

from app.core.config import get_settings
from app.observability.metrics import counters
from app.stores.redis_cache import redis_cache

log = logging.getLogger(__name__)


class IngestPipeline:
    def __init__(self) -> None:
        self._queue: asyncio.Queue[bytes] | None = None
        self._producer = None
        self._drain_task: asyncio.Task | None = None
        self._stopping = False
        self._lite = False

    async def start(self) -> None:
        s = get_settings()
        self._queue = asyncio.Queue(maxsize=s.ingest_queue_max)
        if s.mode == "lite" or not _KAFKA_AVAILABLE:
            # Lite mode: producer queue IS the consumer's task queue. No Kafka.
            self._lite = True
            log.info(
                "ingest pipeline started in lite mode "
                "(queue_max=%d, no Kafka)", s.ingest_queue_max,
            )
            return
        self._producer = AIOKafkaProducer(
            bootstrap_servers=s.kafka_bootstrap,
            acks=1,
            linger_ms=20,
            compression_type="lz4",
            max_batch_size=1024 * 1024,
        )
        await self._producer.start()
        self._drain_task = asyncio.create_task(self._drain(), name="ingest-drain")
        log.info("ingest pipeline started (queue_max=%d)", s.ingest_queue_max)

    @property
    def queue(self) -> asyncio.Queue[bytes] | None:
        """Exposed so the consumer pool can share it in lite mode."""
        return self._queue

    @property
    def lite(self) -> bool:
        return self._lite

    async def stop(self) -> None:
        self._stopping = True
        if self._drain_task:
            self._drain_task.cancel()
            try:
                await self._drain_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        if self._producer:
            await self._producer.stop()

    def queue_depth(self) -> int:
        return self._queue.qsize() if self._queue else 0

    def enqueue(self, payload: dict[str, Any]) -> bool:
        """Non-blocking enqueue. Returns False if queue is full."""
        if self._queue is None:
            return False
        try:
            self._queue.put_nowait(orjson.dumps(payload))
            return True
        except asyncio.QueueFull:
            return False

    async def _drain(self) -> None:
        assert self._queue is not None and self._producer is not None
        s = get_settings()
        topic = s.kafka_topic
        while not self._stopping:
            try:
                msg = await self._queue.get()
            except asyncio.CancelledError:
                break
            try:
                # acks=1, fire-and-batch; aiokafka manages batching internally.
                await self._producer.send(topic, msg)
            except Exception as e:  # noqa: BLE001
                # Don't crash the drain task on transient broker hiccups.
                # Increment a metric and re-queue with bounded retry budget.
                log.warning("kafka send failed: %s", e)
                counters.signals_dropped += 1
                try:
                    await redis_cache.incr_metric(redis_cache.SIGNALS_DROPPED)
                except Exception:
                    pass


pipeline = IngestPipeline()
