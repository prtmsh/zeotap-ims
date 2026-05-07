"""Debounce 100 signals / 10s per Component ID into a single Work Item.

Per assignment §2A: "If 100 signals arrive for the same Component ID
within 10 seconds, only one Work Item should be created, while all 100
signals are linked to it."

We interpret this stricter than the literal threshold: while *any* open
Work Item exists for a component, additional signals for that component
attach to it instead of creating a new one. The 100-in-10s threshold
governs *how aggressively* we surface the work item — used only for
metrics/severity bumps. This matches how real incident systems behave.

The debounce decision is implemented atomically in Redis (see
stores/redis_cache.py Lua scripts) so concurrent consumers can't race
to create duplicate Work Items.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from app.core.config import get_settings
from app.models.db import WorkItemRow
from app.models.schemas import (
    ComponentClass,
    Severity,
    SignalRecord,
    WorkItemState,
)
from app.stores.postgres import postgres_store
from app.stores.redis_cache import redis_cache

log = logging.getLogger(__name__)


@dataclass
class DebounceResult:
    work_item_id: str
    created: bool
    window_count: int


async def _ensure_work_item(
    work_item_id: str,
    signal: SignalRecord,
) -> bool:
    """Insert work item row if not present. Returns True if newly created.

    Concurrency safety here is provided upstream by Redis Lua's atomic
    `claim_work_item` — only one consumer ever calls this with a given id.
    The IntegrityError catch is defence-in-depth for Kafka redelivery.
    """
    async with postgres_store.session() as s:
        s.add(
            WorkItemRow(
                id=uuid.UUID(work_item_id),
                component_id=signal.component_id,
                component_class=signal.component_class.value,
                severity=signal.severity.value,
                state=WorkItemState.OPEN.value,
                title=f"{signal.component_class.value} incident on {signal.component_id}",
                signal_count=1,
                first_signal_at=signal.received_at,
                last_signal_at=signal.received_at,
            )
        )
        try:
            await s.commit()
            return True
        except IntegrityError:
            await s.rollback()
            return False


async def _bump_existing_work_item(work_item_id: str, signal: SignalRecord) -> None:
    """Increment signal count, push last_signal_at forward, and possibly
    escalate severity if a higher-priority signal arrives."""
    async with postgres_store.session() as s:
        # SELECT FOR UPDATE to serialise concurrent bumps against the same row.
        existing = (
            await s.execute(
                select(WorkItemRow).where(WorkItemRow.id == uuid.UUID(work_item_id)).with_for_update()
            )
        ).scalar_one_or_none()
        if existing is None:
            return
        new_severity = _max_severity(Severity(existing.severity), signal.severity).value
        await s.execute(
            update(WorkItemRow)
            .where(WorkItemRow.id == existing.id)
            .values(
                signal_count=existing.signal_count + 1,
                last_signal_at=signal.received_at,
                severity=new_severity,
            )
        )
        await s.commit()


def _max_severity(a: Severity, b: Severity) -> Severity:
    order = {Severity.P3: 0, Severity.P2: 1, Severity.P1: 2, Severity.P0: 3}
    return a if order[a] >= order[b] else b


async def debounce(signal: SignalRecord) -> DebounceResult:
    """Return the Work Item this signal should attach to, creating one
    transactionally if none exists for the component."""
    s = get_settings()
    window_count = await redis_cache.bump_debounce(signal.component_id, s.debounce_window_sec)

    candidate = str(uuid.uuid4())
    # Hold the active-WI claim for a long TTL — released on close.
    claim_ttl = max(s.debounce_window_sec * 360, 3600)
    chosen_id = await redis_cache.claim_work_item(signal.component_id, candidate, claim_ttl)
    created = chosen_id == candidate

    if created:
        inserted = await _ensure_work_item(chosen_id, signal)
        if not inserted:
            # Race: somebody else created it under the same id (extremely
            # unlikely with a fresh UUID) — fall through to bump path.
            await _bump_existing_work_item(chosen_id, signal)
    else:
        await _bump_existing_work_item(chosen_id, signal)

    return DebounceResult(work_item_id=chosen_id, created=created, window_count=window_count)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)
