"""IMS FastAPI application — entrypoint."""
from __future__ import annotations

import asyncio
import logging
import sys
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api import incidents, rca, signals
from app.core.config import get_settings
from app.ingest.producer import pipeline
from app.observability import metrics
from app.observability.health import gather_health
from app.processor.consumer import pool
from app.stores.influx import influx_store
from app.stores.mongo import mongo_store
from app.stores.postgres import postgres_store
from app.stores.redis_cache import redis_cache


def _configure_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(name)s — %(message)s")
    )
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)
    logging.getLogger("aiokafka").setLevel(logging.WARNING)
    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)


@asynccontextmanager
async def lifespan(app: FastAPI):
    _configure_logging()
    log = logging.getLogger("ims.lifespan")
    log.info("starting IMS backend")

    # Connect stores in parallel — fail fast if any are unreachable.
    await asyncio.gather(
        postgres_store.connect(),
        mongo_store.connect(),
        redis_cache.connect(),
        influx_store.connect(),
    )
    await pipeline.start()
    await pool.start()

    metrics_task = asyncio.create_task(
        metrics.metrics_ticker(get_queue_depth=pipeline.queue_depth),
        name="metrics-ticker",
    )

    log.info("IMS backend ready")
    try:
        yield
    finally:
        log.info("shutting down IMS backend")
        metrics_task.cancel()
        await pool.stop()
        await pipeline.stop()
        await asyncio.gather(
            postgres_store.close(),
            mongo_store.close(),
            redis_cache.close(),
            influx_store.close(),
            return_exceptions=True,
        )


app = FastAPI(title="IMS — Incident Management System", version="0.1.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(signals.router)
app.include_router(incidents.router)
app.include_router(rca.router)


@app.get("/health")
async def health():
    return await gather_health()


@app.get("/metrics/snapshot")
async def metrics_snapshot():
    """Lightweight metrics endpoint — counts since process start + Redis-backed
    cumulative counters."""
    snap = await redis_cache.read_metrics_snapshot()
    return {
        "process": {
            "signals_in": metrics.counters.signals_in,
            "signals_processed": metrics.counters.signals_processed,
            "signals_dropped": metrics.counters.signals_dropped,
            "rate_limited": metrics.counters.rate_limited,
            "work_items_created": metrics.counters.work_items_created,
            "work_items_closed": metrics.counters.work_items_closed,
            "queue_depth": pipeline.queue_depth(),
            "consumer_lag": pool.lag(),
        },
        "cumulative": snap,
        "config": {
            "queue_max": get_settings().ingest_queue_max,
            "rate_limit_per_sec": get_settings().rate_limit_per_sec,
            "debounce_window_sec": get_settings().debounce_window_sec,
            "debounce_threshold": get_settings().debounce_threshold,
            "consumer_workers": get_settings().consumer_workers,
        },
    }


@app.get("/")
async def root():
    return {"service": "ims", "docs": "/docs", "health": "/health"}
