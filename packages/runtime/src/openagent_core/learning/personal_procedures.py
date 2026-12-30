"""Versioned host surface for displaying and managing private procedures.

Call from an authenticated settings surface, never as a model tool. No source
text, tool data, session identifiers or resource handles cross this boundary.
"""

from __future__ import annotations

from dataclasses import dataclass

from ..tool_scope import current_tool_allowlist
from .preferences import preference_resource
from .procedure_feedback import extract_document, validate_source
from .procedure_signals import Procedure, valid_task
from .procedure_store import ProcedureStore, digest


@dataclass(frozen=True)
class ProcedureView:
    task: str
    revision: str
    origin: str
    state: str
    procedure: Procedure
    before: Procedure | None
    health: dict | None
    previous_health: dict | None
    created: int | None
    suggest_schedule: bool = False


class PersonalProcedures:
    """V2. The context selects the user, catalog and optional project."""

    version = 2

    def __init__(self, agent, runtime):
        self.agent = agent
        self.runtime = runtime
        self.store = ProcedureStore(agent.memory_db)

    async def _authorize(self, ctx, *, write=False):
        if (
            getattr(self.agent, "config", {}).get("personal_learning", True) is not True
            or current_tool_allowlist() is not None
        ):
            raise PermissionError("Personal procedures unavailable")
        resource = preference_resource(ctx)
        for action in ("memory.write",) if write else ("memory.read", "memory.publish"):
            await self.runtime.authorize(ctx, action, resource, audience=ctx.audience)

    async def list(self, ctx, *, proposals=False):
        """Compare a proposal to the current version or an active version to its predecessor."""
        await self._authorize(ctx)
        rows = await self.store.read(ctx, drafts=proposals)
        views = []
        for task, row in rows.items():
            try:
                await validate_source(self.agent, ctx, row)
            except PermissionError:
                continue
            if proposals:
                prior = (await self.store.read(ctx, task)).get(task)
                if (prior.revision if prior else "") != row.base:
                    continue
            else:
                prior = await self.store.previous(ctx, task)
            if prior:
                try:
                    await validate_source(self.agent, ctx, prior)
                except PermissionError:
                    prior = None
            info = (
                None
                if proposals
                else await self.store.health(ctx, task, expected=row.revision)
            )
            previous_info = (
                await self.store.health(
                    ctx, task, expected=prior.revision, previous=not proposals
                )
                if prior
                else None
            )
            views.append(
                ProcedureView(
                    task,
                    row.revision,
                    row.origin,
                    "draft" if proposals else row.state,
                    row.current,
                    prior.current if prior else None,
                    info,
                    previous_info,
                    row.created,
                    bool(
                        info
                        and info["verified"] >= 2
                        and not info["review"]
                        and await self.store.schedule_offer(
                            ctx, task, expected=row.revision
                        )
                    ),
                )
            )
        await self._authorize(ctx)
        return tuple(views)

    async def change(self, ctx, task, action, *, expected):
        """Apply one version-fenced user decision, without executing the procedure."""
        if not valid_task(task) or not expected:
            raise ValueError("An exact task and revision are required")
        await self._authorize(ctx)
        if action in {"approve", "reject"}:
            row = (await self.store.read(ctx, task, drafts=True)).get(task)
            if not row or row.revision != expected:
                raise ValueError("Proposal changed since review")
            if action == "approve":
                await validate_source(self.agent, ctx, row)
            await self._authorize(ctx, write=True)
            await self.store.review(
                ctx, task, expected=expected, approve=action == "approve"
            )
            return
        await self._authorize(ctx, write=True)
        if action == "dismiss_schedule":
            if not await self.store.schedule_offer(
                ctx, task, expected=expected, dismiss=True
            ):
                raise ValueError("Schedule offer changed since review")
        elif action == "undo":
            await self.store.undo(ctx, task, expected=expected)
        elif action == "forget":
            await self.store.forget(ctx, task, expected=expected)
        elif action in {"paused", "active", "pinned"}:
            await self.store.set_state(ctx, task, expected=expected, state=action)
        else:
            raise ValueError("Unknown procedure action")

    async def propose_document(self, ctx, handle):
        """Never trust a document as standing instructions."""
        await self._authorize(ctx)
        await self._authorize(ctx, write=True)
        plan, fingerprint = await extract_document(self.agent, ctx, handle)
        await self._authorize(ctx)
        await self._authorize(ctx, write=True)
        return await self.store.observe(
            ctx,
            "document:" + handle + ":" + fingerprint,
            plan,
            draft=True,
            origin="document",
            document=handle,
            fingerprint=fingerprint,
        )

    async def propose_profile(self, ctx, profile):
        """Portable methods are closed data. Installation only creates a draft."""
        if (
            type(profile) is not dict
            or set(profile) != {"version", "task", "steps"}
            or type(profile["version"]) is not int
            or profile["version"] != 1
            or type(profile["steps"]) is not list
        ):
            raise ValueError("Invalid method profile")
        plan = Procedure(profile["task"], tuple(profile["steps"]))
        await self._authorize(ctx)
        await self._authorize(ctx, write=True)
        return await self.store.observe(
            ctx, "profile:" + digest(repr(plan)), plan, draft=True, origin="profile"
        )

    async def export_profile(self, ctx, task, *, expected):
        """Only an explicitly selected, active method. Never detach a source grant."""
        await self._authorize(ctx)
        row = (await self.store.read(ctx, task)).get(task)
        if (
            not row
            or row.document
            or row.revision != expected
            or row.state not in {"active", "pinned"}
        ):
            raise PermissionError("This procedure cannot be exported")
        await self._authorize(ctx)
        return {"version": 1, "task": task, "steps": list(row.current.steps)}

    async def clear(self, ctx):
        """Allow erasure even if a document grant has been revoked."""
        await self._authorize(ctx, write=True)
        await self.store.forget(ctx)
