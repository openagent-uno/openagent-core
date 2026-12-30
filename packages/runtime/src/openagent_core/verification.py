"""Public, read-only evidence for delegated work and verified session goals."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Awaitable, Callable

from .capabilities import run_read_probe
from .contracts import ExecutionContext
from .session_goal import CheckResult, SessionGoal


@dataclass(frozen=True)
class Delegation:
    parent: ExecutionContext
    child_session_id: str
    child_run_id: str


@dataclass(frozen=True)
class CheckReceipt:
    """Opaque public references only. The host checks access before returning one."""

    check: str
    subject: str
    revision: str
    status: str
    run_id: str

    def __post_init__(self):
        if self.status not in ("passed", "failed", "pending") or not all(
            type(value) is str and re.fullmatch(r"[A-Za-z0-9._-]{1,128}", value)
            for value in (self.check, self.subject, self.revision, self.run_id)
        ):
            raise ValueError("Invalid public check receipt")


async def delegated_evidence(agent, result):
    from .runtime import current_execution_context

    reader = getattr(getattr(agent, "extensions", None), "delegation_receipts", None)
    ctx = current_execution_context()
    run_id = getattr(result, "run_id", None)
    if not reader or not ctx or not run_id or result.failed:
        return {}
    try:
        batch = await run_read_probe(reader, Delegation(ctx, result.session_id, run_id))
        if (
            type(batch) is not tuple
            or len(batch) > 16
            or any(type(r) is not CheckReceipt or r.run_id != run_id for r in batch)
            or len({(r.check, r.subject) for r in batch}) != len(batch)
        ):
            raise ValueError("Invalid evidence for child run")
        return {
            "checks": [
                dict(
                    check=r.check,
                    subject=r.subject,
                    revision=r.revision,
                    status=r.status,
                )
                for r in batch
            ]
        }
    except Exception:
        # The child has finished. Never repeat its work on evidence lookup failure.
        return {"checks": [], "verification": "unavailable"}


@dataclass(frozen=True)
class RevisionCheck:
    """Register in goal_checks. Resolve live authority and target on every poll.

    The host reads a durable receipt and the current target in one authorized
    snapshot. No target, run or revision is accepted from a model.
    """

    check: str
    read: Callable[[SessionGoal], Awaitable[tuple[str, str, str, CheckReceipt | None]]]

    async def __call__(self, goal):
        subject, revision, run, receipt = await self.read(goal)
        if self.check not in goal.checks:
            raise ValueError("Unregistered check")
        if type(receipt) is not CheckReceipt or (
            receipt.check,
            receipt.subject,
            receipt.revision,
            receipt.run_id,
        ) != (self.check, subject, revision, run):
            return CheckResult(
                "user", "Missing or stale evidence. Verify the current revision only."
            )
        detail = f"{receipt.subject}@{receipt.revision}"
        return CheckResult(
            "external" if receipt.status == "pending" else receipt.status, detail
        )
