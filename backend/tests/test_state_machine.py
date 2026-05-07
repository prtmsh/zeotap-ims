import pytest

from app.models.schemas import WorkItemState as S
from app.workflow.state_machine import (
    IllegalTransitionError,
    RCARequiredError,
    TransitionContext,
    validate_transition,
)


def ctx(rca: bool = False) -> TransitionContext:
    return TransitionContext(has_complete_rca=rca)


class TestStateMachine:
    def test_open_to_investigating(self):
        assert validate_transition(S.OPEN, S.INVESTIGATING, ctx()) is S.INVESTIGATING

    def test_open_to_resolved_allowed(self):
        # quick-fix path: signal stops, op marks resolved without going through
        # INVESTIGATING.
        assert validate_transition(S.OPEN, S.RESOLVED, ctx()) is S.RESOLVED

    def test_open_directly_to_closed_blocked(self):
        with pytest.raises(IllegalTransitionError):
            validate_transition(S.OPEN, S.CLOSED, ctx(rca=True))

    def test_resolved_to_closed_requires_rca(self):
        with pytest.raises(RCARequiredError):
            validate_transition(S.RESOLVED, S.CLOSED, ctx(rca=False))

    def test_resolved_to_closed_with_rca(self):
        assert validate_transition(S.RESOLVED, S.CLOSED, ctx(rca=True)) is S.CLOSED

    def test_closed_is_terminal(self):
        for target in (S.OPEN, S.INVESTIGATING, S.RESOLVED):
            with pytest.raises(IllegalTransitionError):
                validate_transition(S.CLOSED, target, ctx(rca=True))

    def test_investigating_can_reopen(self):
        assert validate_transition(S.INVESTIGATING, S.OPEN, ctx()) is S.OPEN

    def test_resolved_can_reopen_to_investigating(self):
        assert validate_transition(S.RESOLVED, S.INVESTIGATING, ctx()) is S.INVESTIGATING
