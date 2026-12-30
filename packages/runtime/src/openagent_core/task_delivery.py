"""Delivery of an already committed scheduled result, independently per destination."""

from __future__ import annotations

import asyncio
import hashlib
import re
import time
from dataclasses import dataclass
from typing import Awaitable, Callable

from .contracts import ExecutionContext, canonical_json


@dataclass(frozen=True)
class Dispatch:
    context: ExecutionContext
    task_id: str
    run_id: str
    destination: str
    key: str


@dataclass(frozen=True)
class DeliveryRoute:
    """The host binds a stable opaque destination and enforces provider idempotency."""

    destination: str
    authorize: Callable[[Dispatch], Awaitable[bool]]
    send: Callable[[Dispatch, str], Awaitable[str]]
    reconcile: Callable[[Dispatch], Awaitable[str]]

    def __post_init__(self):
        if not re.fullmatch(r"[a-zA-Z0-9._-]{1,64}", self.destination):
            raise ValueError("Invalid destination alias")


def _key(*values):
    return hashlib.sha256(canonical_json(values).encode()).hexdigest()


async def statuses(db, run_id):
    async with db._scheduler_reader() as conn:
        return dict(
            await conn.execute_fetchall(
                "SELECT destination, state FROM scheduled_deliveries WHERE run_id=? ORDER BY destination",
                (run_id,),
            )
        )


async def deliver(db, ctx, task_id, run_id, route, *, retry=False):
    """Retry a definite failure only. Check ambiguous or accepted sends before doing anything else."""
    from .memory.document_exposure import require_unexposed_turn

    require_unexposed_turn("Scheduled delivery")
    row = await db.get_task_run(run_id)
    if (
        not ctx
        or not row
        or row["task_id"] != task_id
        or row["status"] != "success"
        or not row["output"]
        or (
            row["trigger"] != "schedule"
            and not row["trigger"].startswith("automatic-retry:")
        )
    ):
        raise PermissionError("No committed scheduled result")
    dest = route.destination
    key = _key(ctx.tenant_id, ctx.agent_id, task_id, run_id, dest, row["output"])
    request = Dispatch(ctx, task_id, run_id, dest, key)
    if await asyncio.wait_for(route.authorize(request), 10) is not True:
        raise PermissionError("Delivery is not authorized")
    async with db._isolated_write(lock_wait_ms=2000) as conn:
        if not await conn.execute_fetchall(
            "SELECT 1 FROM task_runs WHERE id=? AND task_id=? AND status='success' AND output=?",
            (run_id, task_id, row["output"]),
        ):
            raise PermissionError("Result changed during authorization")
        existing = await conn.execute_fetchall(
            "SELECT state, ref, lease FROM scheduled_deliveries WHERE run_id=? AND destination=?",
            (run_id, dest),
        )
        now = time.time()
        previous = None
        if existing:
            previous, ref, lease = existing[0]
            if ref != key:
                raise PermissionError("Result changed after delivery")
            if not retry or previous == "confirmed" or lease > now:
                return previous
        elif retry:
            raise PermissionError("No existing delivery")
        reconcile = previous in ("unknown", "accepted")
        lease = now + 60
        # A crash after this commit is an uncertain outcome. Read provider
        # state with the same idempotency key before considering another send.
        await conn.execute(
            "INSERT OR REPLACE INTO scheduled_deliveries VALUES(?,?,?,?,?)",
            (run_id, dest, key, previous if reconcile else "unknown", lease),
        )
    try:
        call = (
            route.reconcile(request)
            if reconcile
            else route.send(request, row["output"])
        )
        result = await asyncio.wait_for(call, 30)
        if result not in ("failed", "accepted", "confirmed", "unknown"):
            result = "unknown"
    except Exception:
        result = "unknown"
    if previous == "accepted" and result == "unknown":
        result = previous
    async with db._isolated_write(lock_wait_ms=2000) as conn:
        await conn.execute(
            "UPDATE scheduled_deliveries SET state=?, lease=0 WHERE ref=? AND lease=?",
            (result, key, lease),
        )
    return result
