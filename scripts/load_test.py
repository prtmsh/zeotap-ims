#!/usr/bin/env python3
"""Burst load test — drive ingest at a target signals/sec.

Intentionally simple: spawns N parallel async workers each posting batches
of 50 signals to /signals. Reports per-second observed throughput, 429
counts, and final metrics from the server.

    python scripts/load_test.py --rps 10000 --duration 30 --base http://localhost:8000
"""
from __future__ import annotations

import argparse
import asyncio
import random
import time
from dataclasses import dataclass

import httpx

COMPONENTS = [
    ("RDBMS_PRIMARY_01", "RDBMS", "P0"),
    ("RDBMS_REPLICA_02", "RDBMS", "P0"),
    ("MONGO_SHARD_A", "NOSQL", "P0"),
    ("CACHE_CLUSTER_01", "CACHE", "P2"),
    ("CACHE_CLUSTER_02", "CACHE", "P2"),
    ("KAFKA_QUEUE_INGEST", "QUEUE", "P1"),
    ("MCP_HOST_03", "MCP_HOST", "P1"),
    ("API_CHECKOUT", "API", "P1"),
    ("API_PROFILE", "API", "P2"),
]


@dataclass
class Stats:
    accepted: int = 0
    dropped: int = 0
    rate_limited: int = 0
    errors: int = 0


def make_signal(i: int) -> dict:
    cid, cls, sev = random.choice(COMPONENTS)
    return {
        "component_id": cid,
        "component_class": cls,
        "severity": sev,
        "message": f"synthetic-{i}",
        "metric": "p99_ms",
        "value": random.random() * 1000,
    }


async def worker(base: str, rate_per_worker: float, duration: float, stats: Stats):
    end = time.monotonic() + duration
    batch = 50
    interval = batch / rate_per_worker
    counter = 0
    async with httpx.AsyncClient() as client:
        while time.monotonic() < end:
            tic = time.monotonic()
            payload = [make_signal(counter + i) for i in range(batch)]
            counter += batch
            try:
                r = await client.post(f"{base}/signals", json=payload, timeout=5.0)
                if r.status_code == 202:
                    body = r.json()
                    stats.accepted += body.get("accepted", 0)
                    stats.dropped += body.get("dropped", 0)
                elif r.status_code == 429:
                    stats.rate_limited += batch
                else:
                    stats.errors += 1
            except httpx.HTTPError:
                stats.errors += 1
            sleep_for = interval - (time.monotonic() - tic)
            if sleep_for > 0:
                await asyncio.sleep(sleep_for)


async def reporter(stats: Stats, duration: float):
    last = Stats()
    end = time.monotonic() + duration
    while time.monotonic() < end:
        await asyncio.sleep(1)
        accepted = stats.accepted - last.accepted
        dropped = stats.dropped - last.dropped
        rl = stats.rate_limited - last.rate_limited
        err = stats.errors - last.errors
        last = Stats(
            accepted=stats.accepted,
            dropped=stats.dropped,
            rate_limited=stats.rate_limited,
            errors=stats.errors,
        )
        print(
            f"  +1s: accepted={accepted:>6d}  dropped={dropped:>4d}  "
            f"429={rl:>4d}  err={err:>3d}  "
            f"(totals: {stats.accepted}/{stats.dropped}/{stats.rate_limited}/{stats.errors})"
        )


async def main(base: str, rps: int, duration: float, workers: int):
    print(f"=== ingest load test → {base} target={rps}/s for {duration}s "
          f"({workers} workers) ===\n")
    stats = Stats()
    rate_per_worker = max(rps / workers, 1)
    tasks = [
        asyncio.create_task(worker(base, rate_per_worker, duration, stats))
        for _ in range(workers)
    ]
    rep = asyncio.create_task(reporter(stats, duration))
    t0 = time.monotonic()
    await asyncio.gather(*tasks)
    rep.cancel()
    elapsed = time.monotonic() - t0
    print(f"\n=== done in {elapsed:.1f}s ===")
    print(f"  accepted: {stats.accepted} ({stats.accepted/elapsed:.0f}/s effective)")
    print(f"  dropped:  {stats.dropped}")
    print(f"  429:      {stats.rate_limited}")
    print(f"  errors:   {stats.errors}")

    async with httpx.AsyncClient() as client:
        try:
            r = await client.get(f"{base}/metrics/snapshot", timeout=3.0)
            print("\nserver-side metrics snapshot:")
            for k, v in r.json().items():
                print(f"  {k}: {v}")
        except Exception as e:
            print(f"  metrics fetch failed: {e}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--rps", type=int, default=10_000)
    ap.add_argument("--duration", type=float, default=30)
    ap.add_argument("--workers", type=int, default=32)
    args = ap.parse_args()
    asyncio.run(main(args.base, args.rps, args.duration, args.workers))
