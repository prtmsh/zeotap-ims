from __future__ import annotations

import json
import uuid
from typing import AsyncIterator

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import select

from app.models.db import RCARow, StateTransitionRow, WorkItemRow
from app.models.schemas import WorkItemOut, WorkItemState
from app.stores.mongo import mongo_store
from app.stores.postgres import postgres_store
from app.stores.redis_cache import redis_cache
from sse_starlette.sse import EventSourceResponse  # type: ignore

router = APIRouter(prefix="/incidents", tags=["incidents"])


def _to_out(row: WorkItemRow) -> dict:
    return {
        "id": str(row.id),
        "component_id": row.component_id,
        "component_class": row.component_class,
        "severity": row.severity,
        "state": row.state,
        "signal_count": row.signal_count,
        "first_signal_at": row.first_signal_at,
        "last_signal_at": row.last_signal_at,
        "closed_at": row.closed_at,
        "mttr_seconds": row.mttr_seconds,
        "title": row.title,
    }


@router.get("")
async def list_incidents(
    state: WorkItemState | None = Query(None),
    limit: int = Query(50, ge=1, le=500),
):
    """Active incidents from the hot cache; falls back to Postgres."""
    if state is None:
        cached = await redis_cache.list_dashboard(limit=limit)
        if cached:
            return cached

    async with postgres_store.session() as s:
        stmt = select(WorkItemRow).order_by(WorkItemRow.last_signal_at.desc()).limit(limit)
        if state is not None:
            stmt = stmt.where(WorkItemRow.state == state.value)
        rows = (await s.execute(stmt)).scalars().all()
        return [_to_out(r) for r in rows]


@router.get("/{incident_id}")
async def get_incident(incident_id: str, signal_limit: int = Query(100, ge=1, le=1000)):
    try:
        wid = uuid.UUID(incident_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid incident id")

    async with postgres_store.session() as s:
        row = (
            await s.execute(select(WorkItemRow).where(WorkItemRow.id == wid))
        ).scalar_one_or_none()
        if row is None:
            raise HTTPException(status_code=404, detail="incident not found")

        rca_row = (
            await s.execute(select(RCARow).where(RCARow.work_item_id == wid))
        ).scalar_one_or_none()
        transitions = (
            await s.execute(
                select(StateTransitionRow)
                .where(StateTransitionRow.work_item_id == wid)
                .order_by(StateTransitionRow.at)
            )
        ).scalars().all()

    signals = await mongo_store.list_signals_for_work_item(str(wid), limit=signal_limit)

    return {
        **_to_out(row),
        "rca": (
            {
                "id": str(rca_row.id),
                "started_at": rca_row.started_at,
                "ended_at": rca_row.ended_at,
                "root_cause_category": rca_row.root_cause_category,
                "fix_applied": rca_row.fix_applied,
                "prevention_steps": rca_row.prevention_steps,
                "submitted_at": rca_row.submitted_at,
            }
            if rca_row
            else None
        ),
        "transitions": [
            {
                "from": t.from_state,
                "to": t.to_state,
                "note": t.note,
                "at": t.at,
            }
            for t in transitions
        ],
        "signals": signals,
    }


@router.get("/stream/live")
async def stream_live_incidents() -> EventSourceResponse:
    """Server-Sent Events stream of dashboard updates.

    Subscribes to the Redis pubsub channel `dashboard.events`. The
    frontend opens this once on the live feed page; on disconnect it
    falls back to polling /incidents.
    """

    async def gen() -> AsyncIterator[dict]:
        r = redis_cache.r
        pubsub = r.pubsub()
        await pubsub.subscribe("dashboard.events")
        try:
            # initial snapshot
            snap = await redis_cache.list_dashboard(limit=50)
            yield {"event": "snapshot", "data": json.dumps(snap, default=str)}
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=15)
                if msg is None:
                    yield {"event": "ping", "data": "{}"}
                    continue
                yield {"event": "update", "data": msg["data"]}
        finally:
            try:
                await pubsub.unsubscribe("dashboard.events")
                await pubsub.aclose()
            except Exception:
                pass

    return EventSourceResponse(gen())
