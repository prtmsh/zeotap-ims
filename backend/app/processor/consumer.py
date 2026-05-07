"""Kafka consumer worker pool — drains signals.raw → process_signal()."""
from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime, timezone

import orjson

try:
    from aiokafka import AIOKafkaConsumer
    _KAFKA_AVAILABLE = True
except ImportError:
    AIOKafkaConsumer = None  # type: ignore
    _KAFKA_AVAILABLE = False

from app.core.config import get_settings
from app.ingest.producer import pipeline
from app.models.schemas import SignalIn, SignalRecord
from app.observability.metrics import counters
from app.processor.persistence import process_signal

log = logging.getLogger(__name__)


class ConsumerPool:
    def __init__(self) -> None:
        self._consumer = None
        self._workers: list[asyncio.Task] = []
        self._task_queue: asyncio.Queue[bytes] | None = None
        self._stopping = False
        self._lite = False

    async def start(self) -> None:
        s = get_settings()
        if s.mode == "lite" or not _KAFKA_AVAILABLE:
            # Share the producer's queue directly.
            self._lite = True
            self._task_queue = pipeline.queue
            self._workers = [
                asyncio.create_task(self._worker(i), name=f"consumer-worker-{i}")
                for i in range(s.consumer_workers)
            ]
            log.info("consumer pool started in lite mode (workers=%d, no Kafka)", s.consumer_workers)
            return

        self._task_queue = asyncio.Queue(maxsize=s.consumer_workers * 256)
        self._consumer = AIOKafkaConsumer(
            s.kafka_topic,
            bootstrap_servers=s.kafka_bootstrap,
            group_id=s.kafka_group_id,
            enable_auto_commit=True,
            auto_offset_reset="earliest",
            max_poll_records=500,
        )
        await self._consumer.start()
        self._workers = [
            asyncio.create_task(self._worker(i), name=f"consumer-worker-{i}")
            for i in range(s.consumer_workers)
        ]
        self._workers.append(asyncio.create_task(self._dispatch(), name="consumer-dispatch"))
        log.info("consumer pool started (workers=%d)", s.consumer_workers)

    async def stop(self) -> None:
        self._stopping = True
        for w in self._workers:
            w.cancel()
        for w in self._workers:
            try:
                await w
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        if self._consumer:
            await self._consumer.stop()

    def lag(self) -> int:
        return self._task_queue.qsize() if self._task_queue else 0

    async def _dispatch(self) -> None:
        assert self._consumer is not None and self._task_queue is not None
        async for msg in self._consumer:
            if self._stopping:
                break
            await self._task_queue.put(msg.value)
            counters.consumer_lag = self._task_queue.qsize()

    async def _worker(self, idx: int) -> None:
        assert self._task_queue is not None
        while not self._stopping:
            try:
                raw = await self._task_queue.get()
            except asyncio.CancelledError:
                break
            try:
                payload = orjson.loads(raw)
                signal_in = SignalIn(**payload)
                rec = SignalRecord(
                    **signal_in.model_dump(),
                    signal_id=str(uuid.uuid4()),
                    received_at=datetime.now(timezone.utc),
                )
                if rec.ts is None:
                    rec.ts = rec.received_at
                await process_signal(rec)
            except Exception as e:  # noqa: BLE001
                # We never want one poisoned message to take a worker down.
                log.exception("worker %d failed on message: %s", idx, e)


pool = ConsumerPool()
