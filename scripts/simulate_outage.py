#!/usr/bin/env python3
"""Simulate a cascading multi-stack failure (assignment §6.3).

Sequence (intentionally crafted to exercise debouncing, severity ordering,
and cross-component correlation):

  T+0s   RDBMS_PRIMARY_01 starts dropping connections (200 P0 signals/8s)
  T+10s  MCP_HOST_03 begins timing out  (500 P1 signals/5s)
  T+20s  CACHE_CLUSTER_01 latency spike (1500 P2 signals/10s)
  T+35s  API_CHECKOUT picks up the back-pressure (300 P1 signals/4s)

Run against a live IMS:

    python scripts/simulate_outage.py --base http://localhost:8000
"""
from __future__ import annotations

import argparse
import asyncio
import random
import time
from dataclasses import dataclass

import httpx


@dataclass
class Burst:
    label: str
    component_id: str
    component_class: str
    severity: str
    count: int
    duration_s: float
    start_offset_s: float
    metric: str
    base_value: float


SCENARIO: list[Burst] = [
    Burst("RDBMS outage", "RDBMS_PRIMARY_01", "RDBMS", "P0", 200, 8, 0,
          "connections_dropped", 50),
    Burst("MCP host timeout", "MCP_HOST_03", "MCP_HOST", "P1", 500, 5, 10,
          "p99_latency_ms", 1200),
    Burst("Cache latency spike", "CACHE_CLUSTER_01", "CACHE", "P2", 1500, 10, 20,
          "get_p99_ms", 80),
    Burst("API back-pressure", "API_CHECKOUT", "API", "P1", 300, 4, 35,
          "5xx_per_min", 30),
]


async def fire_burst(client: httpx.AsyncClient, base: str, b: Burst) -> None:
    print(f"[T+{b.start_offset_s:>4.0f}s] starting burst: {b.label} "
          f"({b.count} signals over {b.duration_s}s)")
    interval = b.duration_s / max(b.count, 1)
    end = time.monotonic() + b.duration_s
    sent = 0
    while time.monotonic() < end and sent < b.count:
        # batch to stress the bulk endpoint
        batch_size = min(25, b.count - sent)
        batch = []
        for _ in range(batch_size):
            batch.append({
                "component_id": b.component_id,
                "component_class": b.component_class,
                "severity": b.severity,
                "message": f"{b.label} synthetic signal #{sent}",
                "metric": b.metric,
                "value": b.base_value * (1 + random.random() * 0.5),
            })
            sent += 1
        try:
            r = await client.post(f"{base}/signals", json=batch, timeout=5.0)
            if r.status_code == 429:
                # backoff a hair when the server tells us to
                await asyncio.sleep(0.05)
        except httpx.HTTPError as e:
            print(f"  warning: send failed: {e}")
        await asyncio.sleep(interval * batch_size)
    print(f"          finished {b.label}: sent {sent}/{b.count}")


async def main(base: str) -> None:
    print(f"=== IMS outage simulator → {base} ===\n")
    async with httpx.AsyncClient() as client:
        # health gate
        try:
            h = await client.get(f"{base}/health", timeout=3.0)
            print(f"health: {h.json()}\n")
        except Exception as e:
            print(f"WARNING: health check failed: {e}")

        scheduled: list[asyncio.Task] = []
        t0 = time.monotonic()
        for b in SCENARIO:
            async def runner(burst: Burst = b) -> None:
                wait = burst.start_offset_s - (time.monotonic() - t0)
                if wait > 0:
                    await asyncio.sleep(wait)
                await fire_burst(client, base, burst)
            scheduled.append(asyncio.create_task(runner()))

        await asyncio.gather(*scheduled)

        # show metrics post-run
        try:
            m = await client.get(f"{base}/metrics/snapshot", timeout=3.0)
            print("\n=== final metrics snapshot ===")
            for k, v in m.json().items():
                print(f"  {k}: {v}")
        except Exception as e:
            print(f"could not fetch metrics: {e}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    args = ap.parse_args()
    asyncio.run(main(args.base))
