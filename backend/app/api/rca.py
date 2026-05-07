from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, status
from sqlalchemy import select

from app.models.db import RCARow, StateTransitionRow, WorkItemRow
from app.models.schemas import (
    RCAIn,
    StateTransitionIn,
    WorkItemState,
)
from app.observability.metrics import counters
from app.stores.postgres import postgres_store
from app.stores.redis_cache import redis_cache
from app.workflow.state_machine import (
    IllegalTransitionError,
    RCARequiredError,
    TransitionContext,
    validate_transition,
)

router = APIRouter(prefix="/incidents", tags=["workflow"])
log = logging.getLogger(__name__)


def _aware_utc(d: datetime) -> datetime:
    """SQLite drops tzinfo on read; coerce to UTC-aware for arithmetic."""
    return d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d


def _is_complete(rca: RCARow | RCAIn) -> bool:
    return bool(
        rca.root_cause_category
        and rca.fix_applied
        and rca.prevention_steps
        and rca.started_at
        and rca.ended_at
    )


@router.post("/{incident_id}/rca", status_code=status.HTTP_201_CREATED)
async def submit_rca(incident_id: str, payload: RCAIn):
    try:
        wid = uuid.UUID(incident_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid incident id")

    if not _is_complete(payload):
        raise HTTPException(status_code=422, detail="RCA fields incomplete")

    async with postgres_store.session() as s:
        wi = (
            await s.execute(
                select(WorkItemRow).where(WorkItemRow.id == wid).with_for_update()
            )
        ).scalar_one_or_none()
        if wi is None:
            raise HTTPException(status_code=404, detail="incident not found")

        existing = (
            await s.execute(select(RCARow).where(RCARow.work_item_id == wid))
        ).scalar_one_or_none()

        if existing is None:
            rca = RCARow(
                work_item_id=wid,
                started_at=payload.started_at,
                ended_at=payload.ended_at,
                root_cause_category=payload.root_cause_category,
                fix_applied=payload.fix_applied,
                prevention_steps=payload.prevention_steps,
            )
            s.add(rca)
        else:
            existing.started_at = payload.started_at
            existing.ended_at = payload.ended_at
            existing.root_cause_category = payload.root_cause_category
            existing.fix_applied = payload.fix_applied
            existing.prevention_steps = payload.prevention_steps
            rca = existing

        # MTTR = ended_at - first_signal_at  (assignment §3 Backend Engine #3)
        mttr = (_aware_utc(payload.ended_at) - _aware_utc(wi.first_signal_at)).total_seconds()
        wi.mttr_seconds = mttr
        await s.commit()
        await s.refresh(rca)

        return {
            "id": str(rca.id),
            "work_item_id": str(rca.work_item_id),
            "started_at": rca.started_at,
            "ended_at": rca.ended_at,
            "root_cause_category": rca.root_cause_category,
            "fix_applied": rca.fix_applied,
            "prevention_steps": rca.prevention_steps,
            "mttr_seconds": mttr,
            "submitted_at": rca.submitted_at,
        }


@router.patch("/{incident_id}/state")
async def transition_state(incident_id: str, payload: StateTransitionIn):
    try:
        wid = uuid.UUID(incident_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid incident id")

    async with postgres_store.session() as s:
        wi = (
            await s.execute(
                select(WorkItemRow).where(WorkItemRow.id == wid).with_for_update()
            )
        ).scalar_one_or_none()
        if wi is None:
            raise HTTPException(status_code=404, detail="incident not found")

        current = WorkItemState(wi.state)
        rca_row = (
            await s.execute(select(RCARow).where(RCARow.work_item_id == wid))
        ).scalar_one_or_none()
        ctx = TransitionContext(has_complete_rca=bool(rca_row and _is_complete(rca_row)))

        try:
            target = validate_transition(current, payload.target, ctx)
        except RCARequiredError as e:
            raise HTTPException(status_code=409, detail=str(e))
        except IllegalTransitionError as e:
            raise HTTPException(status_code=409, detail=str(e))

        wi.state = target.value
        if target is WorkItemState.CLOSED:
            wi.closed_at = datetime.now(timezone.utc)
            if wi.mttr_seconds is None and rca_row is not None:
                wi.mttr_seconds = (
                    _aware_utc(rca_row.ended_at) - _aware_utc(wi.first_signal_at)
                ).total_seconds()
            counters.work_items_closed += 1

        s.add(
            StateTransitionRow(
                work_item_id=wid,
                from_state=current.value,
                to_state=target.value,
                note=payload.note,
            )
        )
        await s.commit()
        await s.refresh(wi)

    # Reflect in hot cache + pubsub
    if target is WorkItemState.CLOSED:
        await redis_cache.remove_from_dashboard(str(wid))
        await redis_cache.release_work_item(wi.component_id)
    else:
        await redis_cache.upsert_dashboard(
            str(wid),
            wi.severity,
            {
                "id": str(wid),
                "component_id": wi.component_id,
                "component_class": wi.component_class,
                "severity": wi.severity,
                "state": wi.state,
                "last_signal_at": wi.last_signal_at.isoformat(),
            },
        )
    await redis_cache.publish_dashboard_event(
        {
            "type": "state_change",
            "work_item_id": str(wid),
            "from": current.value,
            "to": target.value,
        }
    )

    return {
        "id": str(wid),
        "state": wi.state,
        "closed_at": wi.closed_at,
        "mttr_seconds": wi.mttr_seconds,
    }
