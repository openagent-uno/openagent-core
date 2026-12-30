"""Change detection inside an admitted schedule. Only field digests persist."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from .capabilities import run_read_probe
from .contracts import ExecutionContext, canonical_json
from .runtime import current_execution_context


def _digest(value):
    encoded = canonical_json(value).encode()
    if len(encoded) > 1024 * 1024:
        raise ValueError("Monitor projection exceeds 1 MiB")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True)
class TaskMonitor:
    """The host binds a read-only probe to an exact task. Raise on unavailable input."""

    read: Callable[[ExecutionContext | None], Awaitable[dict]]
    fields: tuple[str, ...]
    unordered: tuple[str, ...] = ()
    version: str = "1"

    def __post_init__(self):
        if (
            not self.fields
            or len(self.fields) > 32
            or len(set(self.fields)) != len(self.fields)
            or any(
                not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", key) for key in self.fields
            )
            or not set(self.unordered) <= set(self.fields)
            or not self.version
        ):
            raise ValueError("Expected distinct named monitor fields")

    async def observe(self, db, task, run_id):
        """Claim before reading. Only the successful terminal row advances the baseline."""
        ctx = current_execution_context()
        identity = (
            [
                ctx.authority.key,
                ctx.author.key,
                ctx.initiator.key,
                ctx.agent_id,
                ctx.catalog_partition,
                [p.key for p in ctx.audience],
                ctx.delegation_id,
            ]
            if ctx
            else []
        )
        definition = {
            k: task.get(k)
            for k in (
                "id",
                "name",
                "cron_expression",
                "timezone",
                "prompt",
                "target_session_id",
                "model",
                "execution_policy_json",
            )
        }
        key = _digest([self.version, self.fields, self.unordered, definition, identity])
        task_id = task["id"]
        async with db._isolated_write() as conn:
            rows = await conn.execute_fetchall(
                """SELECT scope, baseline, r.status FROM task_observations o
                LEFT JOIN task_runs r ON r.id=o.owner WHERE o.task_id=?""",
                (task_id,),
            )
            if rows and rows[0][2] in ("running", "cancelling"):
                return "busy", ()
            before = json.loads(rows[0][1]) if rows and rows[0][0] == key else {}
            await conn.execute(
                """INSERT OR REPLACE INTO task_observations(task_id,scope,baseline,owner)
                VALUES(?,?,?,?)""",
                (task_id, key, canonical_json(before), run_id),
            )
        try:
            sample = await run_read_probe(self.read, ctx)
            after = {}
            for field in self.fields:
                value = sample[field]
                if field in self.unordered:
                    if not isinstance(value, list):
                        raise ValueError("Expected a sequence")
                    value = sorted(value, key=canonical_json)
                after[field] = _digest(value)
        except Exception:  # noqa: BLE001 - arbitrary provider messages must remain private
            # Do not expose source content or provider error messages to run history.
            after = None
        if after is None:
            # The scheduler includes even suppressed __context__ in errors.
            raise RuntimeError("Monitor observation failed")
        async with db._isolated_write() as conn:
            cur = await conn.execute(
                """UPDATE task_observations SET pending=? WHERE task_id=? AND owner=?
                AND EXISTS (SELECT 1 FROM task_runs WHERE id=? AND status='running')""",
                (canonical_json(after), task_id, run_id, run_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Monitor observation superseded")
        changed = tuple(k for k in self.fields if before.get(k) != after[k])
        return (
            "initial" if not before else "changed" if changed else "no_change"
        ), changed
