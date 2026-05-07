from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

try:
    from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorCollection
    from pymongo import ASCENDING, DESCENDING
    _MOTOR_AVAILABLE = True
except ImportError:
    AsyncIOMotorClient = None  # type: ignore
    AsyncIOMotorCollection = None  # type: ignore
    ASCENDING = 1
    DESCENDING = -1
    _MOTOR_AVAILABLE = False

from app.core.config import get_settings
from app.core.retry import with_retry
from app.stores.mongo_lite import LiteMongoClient, get_collection

log = logging.getLogger(__name__)


class MongoStore:
    """Data lake for raw signals.

    `signals` is the audit log per assignment §2B. Indexed for fast
    component-id and time-range queries from the dashboard.
    """

    def __init__(self) -> None:
        self._client = None
        self._signals = None

    async def connect(self) -> None:
        s = get_settings()
        if s.mode == "lite":
            self._client = LiteMongoClient()
            self._signals = get_collection(self._client, "signals")
            log.info("in-memory mongo connected (lite mode)")
            return
        if not _MOTOR_AVAILABLE:
            raise RuntimeError("motor not installed; install backend[full] or set IMS_MODE=lite")
        self._client = AsyncIOMotorClient(s.mongo_uri, serverSelectionTimeoutMS=3000)
        db = self._client[s.mongo_db]
        self._signals = db["signals"]
        await self._signals.create_index([("component_id", ASCENDING), ("ts", DESCENDING)])
        await self._signals.create_index("work_item_id")
        await self._signals.create_index("signal_id", unique=True)
        log.info("mongo connected")

    async def close(self) -> None:
        if self._client is not None:
            self._client.close()

    @property
    def signals(self):
        if self._signals is None:
            raise RuntimeError("mongo not connected")
        return self._signals

    @with_retry(attempts=3)
    async def insert_signal(self, doc: dict[str, Any]) -> None:
        await self.signals.insert_one(doc)

    @with_retry(attempts=3)
    async def link_signal_to_work_item(self, signal_id: str, work_item_id: str) -> None:
        await self.signals.update_one(
            {"signal_id": signal_id}, {"$set": {"work_item_id": work_item_id}}
        )

    async def list_signals_for_work_item(
        self, work_item_id: str, limit: int = 100
    ) -> list[dict[str, Any]]:
        cursor = self.signals.find({"work_item_id": work_item_id}).sort("ts", DESCENDING).limit(limit)
        return [self._serialize(d) async for d in cursor]

    async def list_recent_signals(
        self, component_id: str | None = None, since: datetime | None = None, limit: int = 200
    ) -> list[dict[str, Any]]:
        q: dict[str, Any] = {}
        if component_id:
            q["component_id"] = component_id
        if since:
            q["ts"] = {"$gte": since}
        cursor = self.signals.find(q).sort("ts", DESCENDING).limit(limit)
        return [self._serialize(d) async for d in cursor]

    @staticmethod
    def _serialize(doc: dict[str, Any]) -> dict[str, Any]:
        doc.pop("_id", None)
        return doc

    async def ping(self) -> bool:
        try:
            if self._client is None:
                return False
            await self._client.admin.command("ping")
            return True
        except Exception as e:  # noqa: BLE001
            log.warning("mongo ping failed: %s", e)
            return False


mongo_store = MongoStore()
