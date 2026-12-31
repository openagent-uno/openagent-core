"""Stable private partition, bounded storage and compare-and-swap mutations."""

from __future__ import annotations

import json
import time
from uuid import uuid4

from ..learning.preferences import PreferenceStore, _key, preference_resource
from ..learning.procedure_store import procedure_scope
from ..tool_scope import current_tool_allowlist


class Conflict(ValueError):
    """The client must reload before making this decision again."""


LIMITS = {
    "method": (48, 65536),
    "plan": (16, 262144),
    "team": (12, 262144),
    "file": (16, 524288),
    "reminder": (64, 2048),
    "brief": (1, 32768),
    "automation": (1, 1024),
}


class Workroom:
    def __init__(self, agent, runtime, ctx):
        self.agent = agent
        self.db = agent.memory_db
        self.runtime = runtime
        self.ctx = ctx
        self.scope = procedure_scope(ctx)

    async def require(self, *, write=False, learning=False):
        if (
            getattr(getattr(self.agent, "extensions", None), "personal_workroom", False)
            is not True
            or self.agent.config.get("personal_learning", True) is not True
            or self.agent.config.get("personal_workroom", True) is not True
            or current_tool_allowlist() is not None
        ):
            raise PermissionError("Private work unavailable")
        ctx = self.ctx
        for action in ("memory.read", "memory.publish") + (
            ("memory.write",) if write else ()
        ):
            await self.runtime.authorize(
                ctx, action, preference_resource(ctx), audience=ctx.audience
            )
        if learning and await PreferenceStore(self.db).paused(ctx):
            raise PermissionError("Learning paused")

    @staticmethod
    def _row(row):
        key, rev, updated, raw = row
        return dict(json.loads(raw), id=key, revision=rev, updated=updated)

    async def rows(self, kind, key=None):
        await self.require()
        conn = await self.db._ensure_connected()
        rows = await conn.execute_fetchall(
            "SELECT id,revision,updated,payload FROM personal_work WHERE scope=? AND kind=? "
            "AND (? IS NULL OR id=?) ORDER BY updated DESC,id",
            (self.scope, kind, key, key),
        )
        return [self._row(row) for row in rows]

    async def one(self, kind, key, revision=None):
        if not isinstance(key, str) or not key:
            raise ValueError("An exact record is required")
        found = await self.rows(kind, key)
        if not found:
            raise LookupError("Not available")
        if revision is not None and found[0]["revision"] != revision:
            raise Conflict("Changed since review")
        return found[0]

    async def change(
        self, kind, key, revision, update, *, learning=False, from_chat=False
    ):
        """Apply a synchronous reducer after acquiring the write lock. Empty revision means create."""
        if not isinstance(key, str) or not key or not isinstance(revision, str):
            raise ValueError("An exact record and revision are required")
        count, size = LIMITS[kind]
        await self.require(write=True, learning=learning)
        async with self.db._isolated_write(lock_wait_ms=1000) as conn:
            if learning and await PreferenceStore._paused(conn, _key(self.ctx)):
                raise PermissionError("Learning paused")
            where = self.scope, kind, key
            rows = await conn.execute_fetchall(
                "SELECT id,revision,updated,payload FROM personal_work WHERE scope=? AND kind=? AND id=?",
                where,
            )
            current = self._row(rows[0]) if rows else None
            if (current["revision"] if current else "") != revision:
                raise Conflict("Changed since review")
            value = update(current)
            if value is None:
                await conn.execute(
                    "DELETE FROM personal_work WHERE scope=? AND kind=? AND id=?", where
                )
                return None
            if not rows:
                total = await conn.execute_fetchall(
                    "SELECT COUNT(*) FROM personal_work WHERE scope=? AND kind=?",
                    where[:2],
                )
                if total[0][0] >= count:
                    raise ValueError("Storage limit reached")
            data = {
                k: v for k, v in value.items() if k not in {"id", "revision", "updated"}
            }
            if kind == "plan":
                from .methods import fingerprint

                linked = await conn.execute_fetchall(
                    "SELECT payload FROM personal_work WHERE scope=? AND kind='method' AND id=?",
                    (self.scope, data["method"]),
                )
                method = json.loads(linked[0][0]) if linked else {}
                if (
                    method.get("state") not in {"active", "pinned"}
                    or fingerprint(method["active"]) != data["source"]
                ):
                    raise Conflict("Source changed")
            raw = json.dumps(
                data, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            )
            if len(raw.encode()) > size:
                raise ValueError("Record too large")
            token, now = uuid4().hex, int(time.time())
            await conn.execute(
                "INSERT INTO personal_work(scope,kind,id,revision,updated,payload) VALUES(?,?,?,?,?,?) "
                "ON CONFLICT(scope,kind,id) DO UPDATE SET revision=excluded.revision,"
                "updated=excluded.updated,payload=excluded.payload",
                (*where, token, now, raw),
            )
            if from_chat:
                await conn.execute(
                    "INSERT OR IGNORE INTO personal_work_sources VALUES(?,?,?,?)",
                    (self.ctx.session_id, self.scope, kind, key),
                )
            return dict(data, id=key, revision=token, updated=now)
