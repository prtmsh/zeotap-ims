"""In-memory token bucket per client.

Per assignment §4: rate-limit the ingestion API to prevent cascading
failures. Buckets are keyed by client identity (IP or API key) and
refill at `rate` tokens/sec up to `burst`.

This is intentionally lock-free on the asyncio loop — all operations
mutate state synchronously in a single task scheduling slot.
"""
from __future__ import annotations

import time
from dataclasses import dataclass


@dataclass
class _Bucket:
    tokens: float
    last_refill: float


class TokenBucketLimiter:
    def __init__(self, rate: float, burst: float) -> None:
        if rate <= 0 or burst <= 0:
            raise ValueError("rate and burst must be > 0")
        self.rate = float(rate)
        self.burst = float(burst)
        self._buckets: dict[str, _Bucket] = {}

    def allow(self, key: str, cost: float = 1.0) -> bool:
        now = time.monotonic()
        b = self._buckets.get(key)
        if b is None:
            b = _Bucket(tokens=self.burst, last_refill=now)
            self._buckets[key] = b
        # refill
        elapsed = now - b.last_refill
        if elapsed > 0:
            b.tokens = min(self.burst, b.tokens + elapsed * self.rate)
            b.last_refill = now
        if b.tokens >= cost:
            b.tokens -= cost
            return True
        return False

    def reset(self, key: str | None = None) -> None:
        if key is None:
            self._buckets.clear()
        else:
            self._buckets.pop(key, None)
