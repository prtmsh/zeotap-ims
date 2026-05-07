"""Strategy pattern wiring tests (assignment §2C)."""
import asyncio
from typing import List

from app.models.schemas import ComponentClass, Severity
from app.workflow.alerting import (
    AlertContext,
    AlertStrategy,
    P0PagerStrategy,
    P1SlackStrategy,
    P2EmailStrategy,
    register_strategy,
    severity_for_component,
    strategy_for,
)


class _Recording(AlertStrategy):
    name = "rec"
    severity = Severity.P2

    def __init__(self) -> None:
        self.calls: List[AlertContext] = []

    async def send(self, ctx: AlertContext) -> None:
        self.calls.append(ctx)


class TestComponentSeverityMapping:
    def test_rdbms_is_p0(self):
        assert severity_for_component(ComponentClass.RDBMS) is Severity.P0

    def test_nosql_is_p0(self):
        assert severity_for_component(ComponentClass.NOSQL) is Severity.P0

    def test_cache_is_p2(self):
        assert severity_for_component(ComponentClass.CACHE) is Severity.P2

    def test_mcp_is_p1(self):
        assert severity_for_component(ComponentClass.MCP_HOST) is Severity.P1


class TestStrategyRegistry:
    def test_strategies_distinct_per_severity(self):
        assert isinstance(strategy_for(Severity.P0), P0PagerStrategy)
        assert isinstance(strategy_for(Severity.P1), P1SlackStrategy)
        assert isinstance(strategy_for(Severity.P2), P2EmailStrategy)

    def test_swap_strategy_at_runtime(self):
        rec = _Recording()
        original = strategy_for(Severity.P2)
        try:
            register_strategy(Severity.P2, rec)
            ctx = AlertContext(
                component_id="CACHE_CLUSTER_01",
                component_class=ComponentClass.CACHE,
                severity=Severity.P2,
                message="latency spike",
                work_item_id="wi-1",
            )
            asyncio.run(strategy_for(Severity.P2).send(ctx))
            assert len(rec.calls) == 1
            assert rec.calls[0].component_id == "CACHE_CLUSTER_01"
        finally:
            register_strategy(Severity.P2, original)
