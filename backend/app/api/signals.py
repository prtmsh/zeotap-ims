from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request, status

from app.core.config import get_settings
from app.ingest.producer import pipeline
from app.ingest.ratelimiter import TokenBucketLimiter
from app.models.schemas import SignalIn
from app.observability.metrics import counters
from app.stores.redis_cache import redis_cache

router = APIRouter(prefix="/signals", tags=["ingestion"])

_settings = get_settings()
_limiter = TokenBucketLimiter(rate=_settings.rate_limit_per_sec, burst=_settings.rate_limit_burst)


def _client_key(request: Request) -> str:
    return request.headers.get("x-api-key") or (request.client.host if request.client else "anon")


@router.post("", status_code=status.HTTP_202_ACCEPTED)
async def ingest_signals(payload: list[SignalIn] | SignalIn, request: Request):
    """Accepts a single signal or a batch. Always 202 + non-blocking enqueue.

    Returns 429 immediately when:
      - the per-client rate limit is exhausted, OR
      - the in-process bounded queue is full (back-pressure to caller).
    """
    items = payload if isinstance(payload, list) else [payload]
    if not items:
        raise HTTPException(status_code=400, detail="empty batch")

    key = _client_key(request)
    if not _limiter.allow(key, cost=len(items)):
        counters.rate_limited += len(items)
        raise HTTPException(status_code=429, detail="rate limit exceeded")

    accepted = 0
    dropped = 0
    for s in items:
        if s.ts is None:
            s = s.model_copy(update={"ts": datetime.now(timezone.utc)})
        if pipeline.enqueue(s.model_dump(mode="json")):
            accepted += 1
        else:
            dropped += 1

    counters.signals_in += accepted
    counters.signals_dropped += dropped
    # Best-effort: persist counters to Redis for cross-instance metrics.
    if accepted:
        await redis_cache.incr_metric(redis_cache.SIGNALS_IN, accepted)
    if dropped:
        await redis_cache.incr_metric(redis_cache.SIGNALS_DROPPED, dropped)

    if dropped and accepted == 0:
        # Total saturation — surface to caller so they can back off.
        raise HTTPException(status_code=429, detail="ingest queue full")

    return {"accepted": accepted, "dropped": dropped, "queue_depth": pipeline.queue_depth()}
