from __future__ import annotations

import asyncio

from app.stores.influx import influx_store
from app.stores.mongo import mongo_store
from app.stores.postgres import postgres_store
from app.stores.redis_cache import redis_cache


async def gather_health() -> dict[str, object]:
    pg, mg, rd, ix = await asyncio.gather(
        postgres_store.ping(),
        mongo_store.ping(),
        redis_cache.ping(),
        influx_store.ping(),
        return_exceptions=False,
    )
    deps = {
        "postgres": "ok" if pg else "down",
        "mongo": "ok" if mg else "down",
        "redis": "ok" if rd else "down",
        "influx": "ok" if ix else "down",
    }
    status = "ok" if all(v == "ok" for v in deps.values()) else "degraded"
    return {"status": status, "dependencies": deps}
