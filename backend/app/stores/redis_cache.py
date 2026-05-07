from __future__ import annotations

import json
import logging
from typing import Any

import redis.asyncio as aioredis

from app.core.config import get_settings

log = logging.getLogger(__name__)


# --- Lua scripts ---------------------------------------------------------
#
# Atomic debounce counter. Returns the new count for the window so callers
# can decide whether they're the "first" signal in the window.
#
# KEYS[1]: debounce key for component
# ARGV[1]: window TTL in seconds
DEBOUNCE_LUA = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count
"""

# Atomic active-work-item lookup + set: if a work item id is already
# associated with this component, return it; otherwise set the value passed
# in ARGV[1] and return it. This guarantees only one Work Item is created
# per component per window even under concurrent consumers.
#
# KEYS[1]: active-work-item key for component
# ARGV[1]: candidate work item id (UUID string)
# ARGV[2]: TTL seconds (slightly longer than the debounce window so the
#          link survives until the work item is closed)
CLAIM_WI_LUA = """
local existing = redis.call('GET', KEYS[1])
if existing then
  return existing
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return ARGV[1]
"""


class RedisCache:
    """Hot path: debounce window counter + active dashboard state."""

    DEBOUNCE_KEY = "debounce:{component_id}"
    ACTIVE_WI_KEY = "active:{component_id}"
    DASHBOARD_KEY = "dashboard:active_incidents"
    SIGNALS_IN = "metrics:signals_in"
    SIGNALS_OUT = "metrics:signals_processed"
    SIGNALS_DROPPED = "metrics:signals_dropped"

    SEVERITY_SCORE = {"P0": 4, "P1": 3, "P2": 2, "P3": 1}

    def __init__(self) -> None:
        self._r: aioredis.Redis | None = None
        self._debounce_sha: str | None = None
        self._claim_sha: str | None = None
        self._lite = False

    async def connect(self) -> None:
        s = get_settings()
        if s.mode == "lite":
            import fakeredis.aioredis as fakeaioredis  # type: ignore

            self._r = fakeaioredis.FakeRedis(decode_responses=True)
            self._lite = True
            log.info("fakeredis connected (lite mode)")
            # fakeredis doesn't support SCRIPT LOAD/EVALSHA — use EVAL directly.
        else:
            self._r = aioredis.from_url(s.redis_url, decode_responses=True)
            self._debounce_sha = await self._r.script_load(DEBOUNCE_LUA)
            self._claim_sha = await self._r.script_load(CLAIM_WI_LUA)
            log.info("redis connected")

    async def close(self) -> None:
        if self._r is not None:
            try:
                aclose = getattr(self._r, "aclose", None)
                if aclose:
                    await aclose()
                else:
                    await self._r.close()
            except Exception:  # noqa: BLE001
                pass

    @property
    def r(self) -> aioredis.Redis:
        if self._r is None:
            raise RuntimeError("redis not connected")
        return self._r

    # --- debounce / dedupe ---
    async def bump_debounce(self, component_id: str, window_sec: int) -> int:
        key = self.DEBOUNCE_KEY.format(component_id=component_id)
        if self._lite:
            # Single-process: race-free is provided by the asyncio event loop.
            count = int(await self.r.incr(key))
            if count == 1:
                await self.r.expire(key, window_sec)
            return count
        return int(await self.r.evalsha(self._debounce_sha, 1, key, window_sec))  # type: ignore[arg-type]

    async def claim_work_item(self, component_id: str, candidate_id: str, ttl_sec: int) -> str:
        key = self.ACTIVE_WI_KEY.format(component_id=component_id)
        if self._lite:
            existing = await self.r.get(key)
            if existing:
                return str(existing)
            await self.r.set(key, candidate_id, ex=ttl_sec)
            return candidate_id
        return str(await self.r.evalsha(self._claim_sha, 1, key, candidate_id, ttl_sec))  # type: ignore[arg-type]

    async def release_work_item(self, component_id: str) -> None:
        await self.r.delete(self.ACTIVE_WI_KEY.format(component_id=component_id))

    async def get_active_work_item(self, component_id: str) -> str | None:
        return await self.r.get(self.ACTIVE_WI_KEY.format(component_id=component_id))

    # --- dashboard hot cache ---
    async def upsert_dashboard(self, work_item_id: str, severity: str, payload: dict[str, Any]) -> None:
        score = self.SEVERITY_SCORE.get(severity, 0)
        pipe = self.r.pipeline()
        pipe.zadd(self.DASHBOARD_KEY, {work_item_id: score})
        pipe.set(f"wi:{work_item_id}", json.dumps(payload, default=str))
        await pipe.execute()

    async def remove_from_dashboard(self, work_item_id: str) -> None:
        pipe = self.r.pipeline()
        pipe.zrem(self.DASHBOARD_KEY, work_item_id)
        pipe.delete(f"wi:{work_item_id}")
        await pipe.execute()

    async def list_dashboard(self, limit: int = 100) -> list[dict[str, Any]]:
        ids = await self.r.zrevrange(self.DASHBOARD_KEY, 0, limit - 1)
        if not ids:
            return []
        raw = await self.r.mget(*[f"wi:{i}" for i in ids])
        return [json.loads(x) for x in raw if x]

    # --- metrics counters ---
    async def incr_metric(self, key: str, by: int = 1) -> None:
        await self.r.incrby(key, by)

    async def read_metrics_snapshot(self) -> dict[str, int]:
        pipe = self.r.pipeline()
        pipe.get(self.SIGNALS_IN)
        pipe.get(self.SIGNALS_OUT)
        pipe.get(self.SIGNALS_DROPPED)
        sin, sout, sdrop = await pipe.execute()
        return {
            "signals_in": int(sin or 0),
            "signals_processed": int(sout or 0),
            "signals_dropped": int(sdrop or 0),
        }

    # --- pubsub for live dashboard ---
    async def publish_dashboard_event(self, event: dict[str, Any]) -> None:
        await self.r.publish("dashboard.events", json.dumps(event, default=str))

    async def ping(self) -> bool:
        try:
            return bool(await self.r.ping())
        except Exception as e:  # noqa: BLE001
            log.warning("redis ping failed: %s", e)
            return False


redis_cache = RedisCache()
