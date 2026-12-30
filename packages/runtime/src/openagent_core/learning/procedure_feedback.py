"""Attested outcomes and immutable, permission-checked procedure sources."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from .preferences import preference_resource
from .procedure_signals import Procedure, conversation_plan, eligible, normalize, parse
from .procedure_store import ProcedureStore, digest


@dataclass(frozen=True)
class ProcedureOutcome:
    event_id: str
    outcome: str

    def __post_init__(self):
        if (
            type(self.event_id) is not str
            or not self.event_id.strip()
            or len(self.event_id) > 512
            or self.outcome not in {"verified", "method_error", "unrelated", "unknown"}
        ):
            raise ValueError("Invalid result receipt")


async def document_text(agent, ctx, handle):
    load = getattr(getattr(agent, "extensions", None), "procedure_document", None)
    if load:
        text = await asyncio.wait_for(load(ctx, handle), timeout=2)
        if type(text) is str and 0 < len(text) <= 64_000:
            return text
    raise PermissionError("Procedure source unavailable")


async def validate_source(agent, ctx, row):
    if row and row.document:
        text = await document_text(agent, ctx, row.document)
        if digest(text) != row.fingerprint:
            raise PermissionError("Procedure source changed")


async def extract_document(agent, ctx, handle):
    """The host supplies an authorized guide. Never persist its prose."""
    text = await document_text(agent, ctx, handle)
    parsed = parse(text) if len(text) <= 900 else None
    if parsed:
        return parsed[0], digest(text)
    extract = getattr(agent.extensions, "procedure_extractor", None)
    if extract:
        plan = await asyncio.wait_for(extract(ctx, text), timeout=2)
        if type(plan) is Procedure:
            return plan, digest(text)
    raise ValueError("No complete procedure in guide")


async def demonstrated_plan(agent, runtime, ctx, run_id, task):
    from .procedures import demonstrated

    bindings = getattr(getattr(agent, "extensions", None), "procedure_tools", None)
    if bindings:
        page = await runtime.events_page(run_id, 0, ctx, limit=256)
        if not page.has_more:
            return demonstrated(task, page.events, bindings)
    return None


async def conversation(agent, runtime, ctx, prior):
    """Re-authorize each contributing turn. The cache holds IDs, never text."""
    from .procedures import demonstrated

    inputs = []
    events = []
    bindings = getattr(getattr(agent, "extensions", None), "procedure_tools", None)
    for run_id in prior.history:
        record = await runtime.authorize_replay(run_id, ctx)
        if (
            record.status != "success"
            or record.cancel_requested
            or record.session_id != ctx.session_id
        ):
            return None
        admitted = await runtime.accepted_request(run_id, ctx)
        request = admitted.request
        if (
            admitted.author != ctx.author
            or admitted.initiator != ctx.initiator
            or admitted.authority != ctx.authority
            or admitted.audience != ctx.audience
            or admitted.scopes != ctx.scopes
            or admitted.delegation_id
            or admitted.deferred
            or admitted.parent_run_id
            or request.attachments
            or request.steer_run_id
        ):
            return None
        text = normalize(request.input)
        if not eligible(text):
            return None
        inputs.append(text)
        if bindings:
            page = await runtime.events_page(run_id, 0, ctx, limit=256)
            if page.has_more or len(events) + len(page.events) > 256:
                return None
            events.extend(page.events)
    if prior.example:
        return prior.example
    if bindings and any(e.kind.startswith("tool.") for e in events):
        return demonstrated(prior.anchor, events, bindings)
    return conversation_plan(prior.anchor, inputs)


async def finish(agent, runtime, ctx, turn, check, authorize):
    """Run only after terminal success. Model text is never an outcome."""
    if getattr(agent, "config", {}).get("personal_learning", True) is not True:
        return
    await check()
    await authorize("memory.write")
    record = await runtime.get_run(turn.run_id, ctx)
    if (
        record.status != "success"
        or record.cancel_requested
        or record.session_id != ctx.session_id
    ):
        return
    store = ProcedureStore(agent.memory_db)
    plan = turn.example or turn.used
    receipt = None
    verify = getattr(getattr(agent, "extensions", None), "procedure_outcome", None)
    if plan and verify:
        receipt = await asyncio.wait_for(verify(ctx, turn.run_id, plan), timeout=2)
        if receipt is not None and type(receipt) is not ProcedureOutcome:
            raise ValueError("Invalid result receipt")
    if receipt is None:
        demo = await demonstrated_plan(agent, runtime, ctx, turn.run_id, turn.task)
        if demo and (not plan or demo == plan):
            plan = demo
            receipt = ProcedureOutcome("run:" + turn.run_id, "verified")
    await check()
    await authorize("memory.write")
    if not plan:
        return
    if turn.used and turn.used == plan:
        await store.result(
            ctx,
            turn.used.task,
            expected=turn.revision,
            event="receipt:" + receipt.event_id if receipt else "run:" + turn.run_id,
            outcome=receipt.outcome if receipt else "unknown",
        )
    elif not turn.explicit:
        if receipt and receipt.outcome == "verified":
            # Never silently replace a user's standing instruction.
            existing = (await store.read(ctx, plan.task)).get(plan.task)
            if not existing and not turn.exact:
                await store.observe(
                    ctx, "verified:" + receipt.event_id, plan, expected=""
                )
                return
        if not receipt or receipt.outcome == "verified":
            await store.observe(
                ctx,
                "suggest:" + turn.run_id,
                plan,
                draft=True,
                expected=turn.exact,
                origin="extraction" if turn.extracted else "conversation",
            )


async def record_outcome(
    agent, runtime, ctx, task, revision, receipt: ProcedureOutcome
):
    """Host feedback for independently evaluated work that finishes after the chat."""
    from ..tool_scope import current_tool_allowlist

    if (
        getattr(agent, "config", {}).get("personal_learning", True) is not True
        or current_tool_allowlist() is not None
    ):
        return
    if type(receipt) is not ProcedureOutcome:
        raise ValueError("Invalid result receipt")
    await runtime.authorize(
        ctx, "memory.write", preference_resource(ctx), audience=ctx.audience
    )
    await ProcedureStore(agent.memory_db).result(
        ctx,
        task,
        expected=revision,
        event="receipt:" + receipt.event_id,
        outcome=receipt.outcome,
    )
