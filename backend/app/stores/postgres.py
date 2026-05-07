from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import get_settings
from app.models.db import Base

log = logging.getLogger(__name__)


class PostgresStore:
    def __init__(self) -> None:
        self._engine: AsyncEngine | None = None
        self._sessionmaker: async_sessionmaker[AsyncSession] | None = None

    async def connect(self) -> None:
        s = get_settings()
        if s.mode == "lite":
            self._engine = create_async_engine(s.sqlite_dsn, echo=False)
            self._sessionmaker = async_sessionmaker(self._engine, expire_on_commit=False)
            async with self._engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            log.info("sqlite connected (lite mode): %s", s.sqlite_dsn)
            return
        self._engine = create_async_engine(
            s.postgres_dsn,
            echo=False,
            pool_size=10,
            max_overflow=20,
            pool_pre_ping=True,
        )
        self._sessionmaker = async_sessionmaker(self._engine, expire_on_commit=False)
        async with self._engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        log.info("postgres connected")

    async def close(self) -> None:
        if self._engine is not None:
            await self._engine.dispose()

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        if self._sessionmaker is None:
            raise RuntimeError("postgres not connected")
        async with self._sessionmaker() as s:
            yield s

    async def ping(self) -> bool:
        from sqlalchemy import text

        try:
            async with self.session() as s:
                await s.execute(text("SELECT 1"))
            return True
        except Exception as e:  # noqa: BLE001
            log.warning("postgres ping failed: %s", e)
            return False


postgres_store = PostgresStore()
