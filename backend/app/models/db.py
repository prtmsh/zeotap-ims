from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    Uuid,
    func,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class WorkItemRow(Base):
    __tablename__ = "work_items"

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    component_id: Mapped[str] = mapped_column(String(128), index=True)
    component_class: Mapped[str] = mapped_column(String(32), index=True)
    severity: Mapped[str] = mapped_column(String(8), index=True)
    state: Mapped[str] = mapped_column(String(16), index=True, default="OPEN")
    title: Mapped[str] = mapped_column(String(256))
    signal_count: Mapped[int] = mapped_column(Integer, default=1)
    first_signal_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now())
    last_signal_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now())
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    mttr_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)

    rca: Mapped["RCARow | None"] = relationship(
        back_populates="work_item", uselist=False, cascade="all, delete-orphan"
    )
    transitions: Mapped[list["StateTransitionRow"]] = relationship(
        back_populates="work_item", cascade="all, delete-orphan", order_by="StateTransitionRow.at"
    )

    __table_args__ = (
        # Compound index supports the common dashboard query
        # "active work items for this component, latest first".
        Index("ix_wi_component_state", "component_id", "state"),
    )
    # Concurrency safety (one OPEN per component) is enforced upstream by
    # Redis Lua's atomic claim_work_item — the DB simply records the result.


class RCARow(Base):
    __tablename__ = "rca"

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("work_items.id", ondelete="CASCADE"), unique=True
    )
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    root_cause_category: Mapped[str] = mapped_column(String(64))
    fix_applied: Mapped[str] = mapped_column(Text)
    prevention_steps: Mapped[str] = mapped_column(Text)
    submitted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now())

    work_item: Mapped[WorkItemRow] = relationship(back_populates="rca")


class StateTransitionRow(Base):
    __tablename__ = "state_transitions"

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    work_item_id: Mapped[uuid.UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("work_items.id", ondelete="CASCADE"), index=True
    )
    from_state: Mapped[str] = mapped_column(String(16))
    to_state: Mapped[str] = mapped_column(String(16))
    note: Mapped[str] = mapped_column(Text, default="")
    at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=func.now())

    work_item: Mapped[WorkItemRow] = relationship(back_populates="transitions")
