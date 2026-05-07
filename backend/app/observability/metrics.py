from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field

from app.core.config import get_settings

log = logging.getLogger("ims.metrics")


@dataclass
class ThroughputCounters:
    signals_in: int = 0
    signals_processed: int = 0
    signals_dropped: int = 0
    rate_limited: int = 0
    work_items_created: int = 0
    work_items_closed: int = 0
    queue_depth: int = 0
    consumer_lag: int = 0
    started_at: float = field(default_factory=time.monotonic)


counters = ThroughputCounters()


def reset() -> None:  # for tests
    global counters
    counters = ThroughputCounters()


async def metrics_ticker(get_queue_depth) -> None:
    """Print throughput metrics to stdout every N seconds (assignment §4)."""
    s = get_settings()
    last_in = 0
    last_out = 0
    last_drop = 0
    last_t = time.monotonic()
    while True:
        await asyncio.sleep(s.metrics_interval_sec)
        now = time.monotonic()
        dt = max(now - last_t, 1e-6)
        sin = counters.signals_in
        sout = counters.signals_processed
        sdrop = counters.signals_dropped
        in_rate = (sin - last_in) / dt
        out_rate = (sout - last_out) / dt
        drop_rate = (sdrop - last_drop) / dt
        try:
            counters.queue_depth = get_queue_depth()
        except Exception:
            counters.queue_depth = -1
        last_in, last_out, last_drop, last_t = sin, sout, sdrop, now
        log.info(
            "throughput in=%.0f/s out=%.0f/s drop=%.0f/s "
            "totals(in=%d out=%d drop=%d rl=%d wi_open=%d wi_closed=%d) qdepth=%d",
            in_rate,
            out_rate,
            drop_rate,
            sin,
            sout,
            sdrop,
            counters.rate_limited,
            counters.work_items_created,
            counters.work_items_closed,
            counters.queue_depth,
        )
