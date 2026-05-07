"""Alerting strategies (assignment §2C).

Different component classes deserve different urgency. We use the
Strategy pattern: each AlertStrategy is interchangeable behind a common
`send` API, and a registry maps ComponentClass → strategy.

In production the concrete strategies would page (PagerDuty), Slack, or
email — here they log to a dedicated channel that the test suite can
inspect, satisfying the spirit of the requirement without external
dependencies.
"""
from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass

from app.models.schemas import ComponentClass, Severity

log = logging.getLogger("ims.alerts")


@dataclass
class AlertContext:
    component_id: str
    component_class: ComponentClass
    severity: Severity
    message: str
    work_item_id: str


class AlertStrategy(ABC):
    name: str
    severity: Severity

    @abstractmethod
    async def send(self, ctx: AlertContext) -> None: ...


class P0PagerStrategy(AlertStrategy):
    name = "pager"
    severity = Severity.P0

    async def send(self, ctx: AlertContext) -> None:
        log.warning(
            "[P0/PAGER] component=%s wi=%s msg=%s",
            ctx.component_id,
            ctx.work_item_id,
            ctx.message,
        )


class P1SlackStrategy(AlertStrategy):
    name = "slack"
    severity = Severity.P1

    async def send(self, ctx: AlertContext) -> None:
        log.warning(
            "[P1/SLACK] component=%s wi=%s msg=%s",
            ctx.component_id,
            ctx.work_item_id,
            ctx.message,
        )


class P2EmailStrategy(AlertStrategy):
    name = "email"
    severity = Severity.P2

    async def send(self, ctx: AlertContext) -> None:
        log.info(
            "[P2/EMAIL] component=%s wi=%s msg=%s",
            ctx.component_id,
            ctx.work_item_id,
            ctx.message,
        )


class P3LogStrategy(AlertStrategy):
    name = "log"
    severity = Severity.P3

    async def send(self, ctx: AlertContext) -> None:
        log.info(
            "[P3/LOG] component=%s wi=%s msg=%s",
            ctx.component_id,
            ctx.work_item_id,
            ctx.message,
        )


# Component class → severity mapping.
# RDBMS / NoSQL outages page; cache failures email; everything else slacks.
_COMPONENT_SEVERITY: dict[ComponentClass, Severity] = {
    ComponentClass.RDBMS: Severity.P0,
    ComponentClass.NOSQL: Severity.P0,
    ComponentClass.MCP_HOST: Severity.P1,
    ComponentClass.QUEUE: Severity.P1,
    ComponentClass.API: Severity.P1,
    ComponentClass.CACHE: Severity.P2,
}


# Severity → strategy registry.
_REGISTRY: dict[Severity, AlertStrategy] = {
    Severity.P0: P0PagerStrategy(),
    Severity.P1: P1SlackStrategy(),
    Severity.P2: P2EmailStrategy(),
    Severity.P3: P3LogStrategy(),
}


def severity_for_component(c: ComponentClass) -> Severity:
    return _COMPONENT_SEVERITY.get(c, Severity.P2)


def strategy_for(severity: Severity) -> AlertStrategy:
    return _REGISTRY[severity]


def register_strategy(severity: Severity, strategy: AlertStrategy) -> None:
    """Hook to plug in custom strategies (used in tests)."""
    _REGISTRY[severity] = strategy
