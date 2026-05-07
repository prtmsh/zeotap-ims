"""Per-signal persistence orchestrator.

Wires together: Mongo (audit log), Postgres (work item via debouncer),
Influx (timeseries), Redis (hot-path dashboard cache + pubsub), and the
alerting strategy.
"""
from __future__ import annotations

import logging

from app.models.schemas import SignalRecord
from app.observability.metrics import counters
from app.processor.debouncer import debounce
from app.stores.influx import influx_store
from app.stores.mongo import mongo_store
from app.stores.redis_cache import redis_cache
from app.workflow.alerting import (
    AlertContext,
    severity_for_component,
    strategy_for,
)

log = logging.getLogger(__name__)


async def process_signal(signal: SignalRecord) -> None:
    # 1) data lake: append raw signal
    await mongo_store.insert_signal(signal.model_dump(mode="json"))

    # 2) debounce + work item upsert (Postgres, transactional)
    result = await debounce(signal)

    # 3) link the signal back to its work item in Mongo
    await mongo_store.link_signal_to_work_item(signal.signal_id, result.work_item_id)

    # 4) timeseries
    await influx_store.write_signal(
        component_id=signal.component_id,
        component_class=signal.component_class.value,
        severity=signal.severity.value,
    )

    # 5) hot-path dashboard cache
    payload = {
        "id": result.work_item_id,
        "component_id": signal.component_id,
        "component_class": signal.component_class.value,
        "severity": signal.severity.value,
        "state": "OPEN",
        "last_signal_at": signal.received_at.isoformat(),
        "window_count": result.window_count,
    }
    await redis_cache.upsert_dashboard(result.work_item_id, signal.severity.value, payload)
    await redis_cache.publish_dashboard_event(
        {"type": "signal", "work_item_id": result.work_item_id, **payload}
    )

    # 6) alerting strategy — only for genuinely new work items, OR when the
    # signal escalates severity past the debounce threshold (so a noisy
    # P2 that breaches the threshold gets a follow-up alert).
    sev = severity_for_component(signal.component_class)
    threshold_breach = result.window_count == _threshold()
    if result.created or threshold_breach:
        await strategy_for(sev).send(
            AlertContext(
                component_id=signal.component_id,
                component_class=signal.component_class,
                severity=sev,
                message=signal.message or "auto-generated alert",
                work_item_id=result.work_item_id,
            )
        )

    # counters
    counters.signals_processed += 1
    if result.created:
        counters.work_items_created += 1
    await redis_cache.incr_metric(redis_cache.SIGNALS_OUT)


def _threshold() -> int:
    from app.core.config import get_settings

    return get_settings().debounce_threshold
