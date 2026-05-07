"""Mandatory RCA validation tests (assignment §3 Backend Engine #2)."""
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from app.models.schemas import RCAIn, WorkItemState
from app.workflow.state_machine import (
    RCARequiredError,
    TransitionContext,
    validate_transition,
)


def _valid_rca() -> RCAIn:
    now = datetime.now(timezone.utc)
    return RCAIn(
        started_at=now - timedelta(minutes=10),
        ended_at=now,
        root_cause_category="DB_OUTAGE",
        fix_applied="Failed over to replica.",
        prevention_steps="Add automated failover health checks.",
    )


class TestRCASchemaValidation:
    def test_complete_rca_valid(self):
        rca = _valid_rca()
        assert rca.root_cause_category == "DB_OUTAGE"

    def test_missing_fix_rejected(self):
        with pytest.raises(ValidationError):
            RCAIn(
                started_at=datetime.now(timezone.utc),
                ended_at=datetime.now(timezone.utc),
                root_cause_category="DB",
                fix_applied="",
                prevention_steps="x",
            )

    def test_missing_prevention_rejected(self):
        with pytest.raises(ValidationError):
            RCAIn(
                started_at=datetime.now(timezone.utc),
                ended_at=datetime.now(timezone.utc),
                root_cause_category="DB",
                fix_applied="x",
                prevention_steps="",
            )

    def test_ended_before_started_rejected(self):
        now = datetime.now(timezone.utc)
        with pytest.raises(ValidationError):
            RCAIn(
                started_at=now,
                ended_at=now - timedelta(minutes=1),
                root_cause_category="DB",
                fix_applied="x",
                prevention_steps="y",
            )


class TestRCAEnforcedAtClose:
    def test_close_blocked_without_rca(self):
        with pytest.raises(RCARequiredError):
            validate_transition(
                WorkItemState.RESOLVED,
                WorkItemState.CLOSED,
                TransitionContext(has_complete_rca=False),
            )

    def test_close_allowed_with_rca(self):
        target = validate_transition(
            WorkItemState.RESOLVED,
            WorkItemState.CLOSED,
            TransitionContext(has_complete_rca=True),
        )
        assert target is WorkItemState.CLOSED
