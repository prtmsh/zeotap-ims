"""In-memory async stand-in for Mongo's signals collection.

Implements just the surface area used by app.stores.mongo.MongoStore:
  - create_index(...)              (no-op)
  - insert_one(doc)
  - update_one(filter, {'$set': ...})
  - find(filter).sort(field, dir).limit(n)  → async iterable
  - admin.command('ping')          (always ok)

Backed by a list of dicts, indexed by signal_id for O(1) updates.
"""
from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator


class _Cursor:
    def __init__(self, docs: list[dict[str, Any]]) -> None:
        self._docs = docs
        self._sort_key: str | None = None
        self._sort_reverse = False
        self._limit: int | None = None

    def sort(self, field: str, direction: int = 1) -> "_Cursor":
        self._sort_key = field
        self._sort_reverse = direction == -1
        return self

    def limit(self, n: int) -> "_Cursor":
        self._limit = n
        return self

    async def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        docs = list(self._docs)
        if self._sort_key:
            key = self._sort_key
            docs.sort(
                key=lambda d: d.get(key) or "",
                reverse=self._sort_reverse,
            )
        if self._limit is not None:
            docs = docs[: self._limit]
        for d in docs:
            yield dict(d)


class _Collection:
    def __init__(self) -> None:
        self._docs: list[dict[str, Any]] = []
        self._by_signal_id: dict[str, dict[str, Any]] = {}
        self._lock = asyncio.Lock()

    async def create_index(self, *_args, **_kwargs) -> str:
        return "ok"

    async def insert_one(self, doc: dict[str, Any]) -> None:
        async with self._lock:
            d = dict(doc)
            self._docs.append(d)
            sid = d.get("signal_id")
            if sid:
                self._by_signal_id[sid] = d

    async def update_one(self, filt: dict[str, Any], update: dict[str, Any]) -> None:
        async with self._lock:
            sid = filt.get("signal_id")
            target = self._by_signal_id.get(sid) if sid else None
            if target is None:
                for d in self._docs:
                    if all(d.get(k) == v for k, v in filt.items()):
                        target = d
                        break
            if target is None:
                return
            for k, v in update.get("$set", {}).items():
                target[k] = v

    def find(self, filt: dict[str, Any] | None = None) -> _Cursor:
        filt = filt or {}
        if not filt:
            return _Cursor(self._docs)

        def matches(d: dict[str, Any]) -> bool:
            for k, v in filt.items():
                dv = d.get(k)
                if isinstance(v, dict):
                    if "$gte" in v and (dv is None or dv < v["$gte"]):
                        return False
                else:
                    if dv != v:
                        return False
            return True

        return _Cursor([d for d in self._docs if matches(d)])


class _Admin:
    async def command(self, *_args, **_kwargs) -> dict[str, int]:
        return {"ok": 1}


class LiteMongoClient:
    """Drop-in replacement for AsyncIOMotorClient at the surface used here."""

    def __init__(self) -> None:
        self._collections: dict[str, _Collection] = {}
        self.admin = _Admin()

    def __getitem__(self, _db_name: str) -> "LiteMongoClient":
        return self

    def collection(self, name: str) -> _Collection:
        coll = self._collections.get(name)
        if coll is None:
            coll = _Collection()
            self._collections[name] = coll
        return coll

    # AsyncIOMotorClient supports `db[collection_name]`
    def __call__(self, *_args, **_kwargs):
        return self

    def close(self) -> None:
        self._collections.clear()


def get_collection(client: LiteMongoClient, name: str) -> _Collection:
    return client.collection(name)
