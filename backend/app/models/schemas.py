from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class ComponentClass(str, Enum):
    API = "API"
    MCP_HOST = "MCP_HOST"
    CACHE = "CACHE"
    QUEUE = "QUEUE"
    RDBMS = "RDBMS"
    NOSQL = "NOSQL"


class Severity(str, Enum):
    P0 = "P0"
    P1 = "P1"
    P2 = "P2"
    P3 = "P3"


class WorkItemState(str, Enum):
    OPEN = "OPEN"
    INVESTIGATING = "INVESTIGATING"
    RESOLVED = "RESOLVED"
    CLOSED = "CLOSED"


class SignalIn(BaseModel):
    component_id: str = Field(min_length=1, max_length=128)
    component_class: ComponentClass
    severity: Severity
    message: str = Field(default="", max_length=4096)
    metric: str | None = None
    value: float | None = None
    ts: datetime | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class SignalRecord(SignalIn):
    signal_id: str
    received_at: datetime
    work_item_id: str | None = None


class WorkItemOut(BaseModel):
    id: UUID
    component_id: str
    component_class: ComponentClass
    severity: Severity
    state: WorkItemState
    signal_count: int
    first_signal_at: datetime
    last_signal_at: datetime
    closed_at: datetime | None
    mttr_seconds: float | None
    title: str


class RCAIn(BaseModel):
    started_at: datetime
    ended_at: datetime
    root_cause_category: str = Field(min_length=1, max_length=64)
    fix_applied: str = Field(min_length=1, max_length=8192)
    prevention_steps: str = Field(min_length=1, max_length=8192)

    @field_validator("ended_at")
    @classmethod
    def _ended_after_started(cls, v: datetime, info):
        started = info.data.get("started_at")
        if started and v < started:
            raise ValueError("ended_at must be >= started_at")
        return v


class RCAOut(RCAIn):
    id: UUID
    work_item_id: UUID
    submitted_at: datetime


class StateTransitionIn(BaseModel):
    target: WorkItemState
    note: str = Field(default="", max_length=2048)
