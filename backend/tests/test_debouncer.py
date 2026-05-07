"""Debounce semantics: 100 signals/10s for the same component → one Work Item.

These tests cover the *logical* debounce behaviour using a fake Redis
implementation that provides the atomicity guarantees the real Lua
scripts give us. End-to-end behaviour (with real Redis + Postgres) is
exercised by the simulate_outage.py script.
"""
import asyncio
from typing import Any

import pytest

from app.processor import debouncer as debouncer_mod


class FakeRedisCache:
    """Drop-in for the parts of redis_cache the debouncer touches."""

    def __init__(self) -> None:
        self.window: dict[str, int] = {}
        self.active: dict[str, str] = {}
        self.lock = asyncio.Lock()

    async def bump_debounce(self, component_id: str, _window: int) -> int:
        async with self.lock:
            self.window[component_id] = self.window.get(component_id, 0) + 1
            return self.window[component_id]

    async def claim_work_item(self, component_id: str, candidate: str, _ttl: int) -> str:
        async with self.lock:
            if component_id in self.active:
                return self.active[component_id]
            self.active[component_id] = candidate
            return candidate

    async def release_work_item(self, component_id: str) -> None:
        async with self.lock:
            self.active.pop(component_id, None)


class FakePostgres:
    def __init__(self) -> None:
        self.created: list[str] = []
        self.bumps: list[str] = []
        self.lock = asyncio.Lock()

    async def ensure(self, work_item_id: str) -> bool:
        async with self.lock:
            if work_item_id in self.created:
                return False
            self.created.append(work_item_id)
            return True

    async def bump(self, work_item_id: str) -> None:
        self.bumps.append(work_item_id)


@pytest.fixture
def fakes(monkeypatch):
    fr = FakeRedisCache()
    fp = FakePostgres()
    monkeypatch.setattr(debouncer_mod, "redis_cache", fr)

    async def _ensure(work_item_id, signal):
        return await fp.ensure(work_item_id)

    async def _bump(work_item_id, signal):
        await fp.bump(work_item_id)

    monkeypatch.setattr(debouncer_mod, "_ensure_work_item", _ensure)
    monkeypatch.setattr(debouncer_mod, "_bump_existing_work_item", _bump)
    return fr, fp


def _make_signal(i: int):
    from datetime import datetime, timezone

    from app.models.schemas import ComponentClass, Severity, SignalRecord

    return SignalRecord(
        component_id="CACHE_CLUSTER_01",
        component_class=ComponentClass.CACHE,
        severity=Severity.P2,
        message=f"latency-{i}",
        signal_id=f"sig-{i}",
        received_at=datetime.now(timezone.utc),
    )


class TestDebouncer:
    @pytest.mark.asyncio
    async def test_one_work_item_for_burst(self, fakes):
        fr, fp = fakes
        results = []
        for i in range(100):
            results.append(await debouncer_mod.debounce(_make_signal(i)))
        # exactly one created, 99 bumps
        created = [r for r in results if r.created]
        assert len(created) == 1
        assert len(fp.created) == 1
        assert len(fp.bumps) == 99
        # all signals attached to the same work item
        assert len({r.work_item_id for r in results}) == 1

    @pytest.mark.asyncio
    async def test_concurrent_burst_still_single_work_item(self, fakes):
        fr, fp = fakes
        await asyncio.gather(*(debouncer_mod.debounce(_make_signal(i)) for i in range(200)))
        assert len(fp.created) == 1
        assert len(fp.bumps) == 199

    @pytest.mark.asyncio
    async def test_window_count_increments(self, fakes):
        fr, _ = fakes
        for i in range(5):
            r = await debouncer_mod.debounce(_make_signal(i))
            assert r.window_count == i + 1

    @pytest.mark.asyncio
    async def test_release_then_new_signal_creates_new_wi(self, fakes):
        fr, fp = fakes
        await debouncer_mod.debounce(_make_signal(0))
        await fr.release_work_item("CACHE_CLUSTER_01")
        await debouncer_mod.debounce(_make_signal(1))
        assert len(fp.created) == 2
