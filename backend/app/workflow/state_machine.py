"""Work Item state machine (assignment §2C).

Implemented as the classic State pattern: each state is its own class and
encapsulates the legal transitions out of itself. Transitions through
this module *do not* touch the database directly — they validate
preconditions and return the target state. The persistence layer then
runs the state change inside a Postgres transaction with row locking.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass

from app.models.schemas import WorkItemState


class IllegalTransitionError(Exception):
    """Raised when a transition is not allowed by the state graph."""


class RCARequiredError(Exception):
    """Raised when CLOSE is attempted without a complete RCA."""


@dataclass(frozen=True)
class TransitionContext:
    has_complete_rca: bool


class State(ABC):
    name: WorkItemState

    @abstractmethod
    def allowed(self) -> set[WorkItemState]: ...

    def transition(self, target: WorkItemState, ctx: TransitionContext) -> WorkItemState:
        if target not in self.allowed():
            raise IllegalTransitionError(
                f"cannot move from {self.name.value} to {target.value}"
            )
        if target is WorkItemState.CLOSED and not ctx.has_complete_rca:
            raise RCARequiredError("RCA must be present and complete before CLOSED")
        return target


class _Open(State):
    name = WorkItemState.OPEN

    def allowed(self) -> set[WorkItemState]:
        return {WorkItemState.INVESTIGATING, WorkItemState.RESOLVED}


class _Investigating(State):
    name = WorkItemState.INVESTIGATING

    def allowed(self) -> set[WorkItemState]:
        return {WorkItemState.RESOLVED, WorkItemState.OPEN}


class _Resolved(State):
    name = WorkItemState.RESOLVED

    def allowed(self) -> set[WorkItemState]:
        # RESOLVED can move to CLOSED (with RCA) or back to INVESTIGATING
        # (e.g. issue recurred).
        return {WorkItemState.CLOSED, WorkItemState.INVESTIGATING}


class _Closed(State):
    name = WorkItemState.CLOSED

    def allowed(self) -> set[WorkItemState]:
        # Terminal.
        return set()


_REGISTRY: dict[WorkItemState, State] = {
    WorkItemState.OPEN: _Open(),
    WorkItemState.INVESTIGATING: _Investigating(),
    WorkItemState.RESOLVED: _Resolved(),
    WorkItemState.CLOSED: _Closed(),
}


def state_for(s: WorkItemState) -> State:
    return _REGISTRY[s]


def validate_transition(
    current: WorkItemState, target: WorkItemState, ctx: TransitionContext
) -> WorkItemState:
    return state_for(current).transition(target, ctx)
