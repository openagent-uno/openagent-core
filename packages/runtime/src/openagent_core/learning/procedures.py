"""Private procedural learning from direct instructions and qualified demonstrations."""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass

from ..runtime import guard_current_publication
from ..tool_scope import current_tool_allowlist
from .preferences import preference_resource
from .procedure_signals import (
    TOPICS,
    Procedure,
    amend,
    eligible,
    normalize,
    parse,
    topic,
)
from .procedure_store import ProcedureStore

log = logging.getLogger(__name__)
_APPROVE = re.compile(
    r"(?:(?:perfetto|bene|ok|ottimo|perfect|great)[,!]? )?"
    r"(?:fai sempre così|usa sempre questa procedura|segui sempre questi passaggi|"
    r"always do it this way|always use this procedure|keep these steps)"
)
_ALL = {
    "mostra le mie procedure": ("show", True),
    "show my procedures": ("show", False),
    "dimentica le mie procedure": ("forget", True),
    "forget my procedures": ("forget", False),
}
_COMMANDS = {
    "dimentica la procedura": ("forget", True),
    "forget the procedure": ("forget", False),
    "annulla la procedura": ("undo", True),
    "undo the procedure": ("undo", False),
}
_READ_STEPS = frozenset(
    {
        "search",
        "read",
        "collect",
        "verify",
        "compare",
        "totals",
        "review",
        "changes",
        "baseline",
        "history",
        "status",
        "deduplicate",
    }
)


@dataclass
class Turn:
    run_id: str
    task: str | None = None
    revision: str = ""
    example: Procedure | None = None


def control(command):
    """Treat malformed management requests as controls too. Never delegate them to the model."""
    if command in _ALL:
        return (*_ALL[command], None)
    for prefix, (action, italian) in _COMMANDS.items():
        if command == prefix or command.startswith(prefix + " "):
            key = re.sub(
                r"^(?:per (?:i |le |gli |il )?|for (?:the )?)",
                "",
                command[len(prefix) :].strip(),
            )
            task = next(
                (
                    name
                    for name, pattern in TOPICS.items()
                    if name == key or re.fullmatch(pattern, key)
                ),
                "",
            )
            return action, italian, task
    return None


async def manage(db, ctx, command, authorize, check):
    action, it, task = command
    if task == "" or current_tool_allowlist() is not None:
        return "Procedura non disponibile." if it else "Procedure unavailable."
    store = ProcedureStore(db)
    if action == "forget":
        await authorize("memory.write")
        await store.forget(ctx, task)
        return "Procedure cancellate." if it else "Procedures cleared."
    await check()
    guard_current_publication(check)
    rows = await store.read(ctx, task)
    if not rows:
        return "Nessuna procedura salvata." if it else "No saved procedures."
    if action == "undo":
        await authorize("memory.write")
        await store.undo(ctx, task, expected=rows[task].revision)
        return "Ultima modifica annullata." if it else "Last change undone."
    return "\n\n".join(f"{key}\n{row.current.render(it)}" for key, row in rows.items())


async def observe_procedure(agent, runtime, context, event_id, procedure: Procedure):
    """Host input for an independently verified, successful demonstration. Never a model tool."""
    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError("A stable procedure event ID is required")
    if (
        getattr(agent, "config", {}).get("personal_learning", True) is not True
        or current_tool_allowlist() is not None
    ):
        return
    await runtime.authorize(
        context, "memory.write", preference_resource(context), audience=context.audience
    )
    await ProcedureStore(agent.memory_db).observe(
        context, "verified:" + event_id, procedure
    )


def _confirmed(result):
    if not isinstance(result, dict) or not any(
        k in result for k in ("ok", "success", "status")
    ):
        return False
    # Some adapters report transport success around an application error.
    for envelope in (result, result.get("result"), result.get("structuredContent")):
        if isinstance(envelope, dict) and (
            envelope.get("isError")
            or envelope.get("error")
            or envelope.get("ok", True) is not True
            or envelope.get("success", True) is not True
            or envelope.get("status", "success") not in ("ok", "success")
        ):
            return False
    return True


def demonstrated(task, events, bindings):
    """Accept only a complete serial sequence of explicitly bound successful reads."""
    steps = []
    pending = None
    seen = set()
    for event in events:
        if event.kind not in ("tool.invoking", "tool.completed"):
            continue
        data = event.payload
        binding = data.get("binding", {})
        pair = (binding.get("source_id"), binding.get("name"))
        name = bindings.get(pair)
        ident = data.get("call_id")
        if name not in _READ_STEPS or binding.get("effects") != [] or not ident:
            return None
        if event.kind == "tool.invoking":
            if pending or ident in seen or len(seen) >= 32:
                return None
            pending = (ident, pair)
            seen.add(ident)
            continue
        result = data.get("result")
        if (
            pending != (ident, pair)
            or data.get("status") != "success"
            or data.get("error")
            or not _confirmed(result)
        ):
            return None
        pending = None
        if not steps or steps[-1] != name:
            steps.append(name)
    if pending or len(steps) < 2:
        return None
    if len(steps) > 10 or len(set(steps)) != len(steps):
        return None
    return Procedure(task, tuple(steps))


async def prepare_procedure(
    agent, request, ctx, runtime, prior, turn, authorize, check
):
    """Return a checklist and whether this instruction belongs to a procedure alone."""
    text = normalize(request.input)
    # A direct question may use existing guidance. Never teach from it or
    # forward its text to the optional extractor.
    question = text.endswith("?")
    if question:
        text = text[:-1].rstrip()
    if (
        request.attachments
        or request.steer_run_id
        or current_tool_allowlist() is not None
        or not eligible(text)
    ):
        return None, False
    store = ProcedureStore(agent.memory_db)
    extensions = getattr(agent, "extensions", None)
    parsed = None if question else parse(text)
    task = parsed[0].task if parsed else topic(text)
    approval = not question and bool(_APPROVE.fullmatch(text))
    followup = (
        not question
        and prior
        and prior.task
        and not parsed
        and (
            approval
            or text.startswith(
                (
                    "no,",
                    "no!",
                    "correzione: ",
                    "correction: ",
                    "aggiungi ",
                    "alla fine aggiungi ",
                    "append ",
                    "inserisci ",
                    "insert ",
                    "add ",
                )
            )
        )
    )
    derived = False
    if followup:
        task = prior.task
    if not task:
        return None, False
    row = (await store.read(ctx, task)).get(task)
    head = row.revision if row else ""
    if followup:
        if head != prior.revision:
            return None, True
        await authorize("memory.write")
        record = await runtime.get_run(prior.run_id, ctx)
        if (
            record.status != "success"
            or record.cancel_requested
            or record.session_id != ctx.session_id
        ):
            return None, True
        if approval:
            proposal = prior.example
            bindings = getattr(extensions, "procedure_tools", None)
            if proposal is None and bindings:
                page = await runtime.events_page(prior.run_id, 0, ctx, limit=256)
                if not page.has_more:
                    proposal = demonstrated(task, page.events, bindings)
            if not proposal:
                return None, False
            parsed = (proposal, True)
        else:
            parsed = parse(text, task)
            if not parsed and (prior.example or row):
                revised = amend(text, prior.example or row.current)
                if revised:
                    parsed = (revised, True)
                    derived = prior.example is None
            if not parsed:
                # The user may be correcting an unrelated scalar preference.
                return None, bool(
                    re.search(r"\b(?:prima|poi|first|then|before|after|dopo)\b", text)
                )
    turn.task = task
    turn.revision = head
    extractor = getattr(extensions, "procedure_extractor", None)
    if not parsed and extractor and not approval and not question:
        try:
            await authorize("memory.write")
            plan = await asyncio.wait_for(extractor(ctx, request.input), timeout=2)
            if type(plan) is Procedure and plan.task == task:
                parsed = (plan, False)
        except Exception as exc:  # noqa: BLE001 - optional recognizer, retain read-only recall
            log.warning("Procedure extraction unavailable (%s)", type(exc).__name__)
    if parsed:
        plan, explicit = parsed
        await check()
        await authorize("memory.write")
        await store.observe(
            ctx,
            "turn:" + request.run_id,
            plan,
            explicit=explicit,
            expected=head,
            derived=derived,
        )
        turn.example = plan
        row = (await store.read(ctx, task)).get(task)
        turn.revision = row.revision if row else ""
        if not row or row.current != plan:
            return None, True
    elif approval or re.search(r"\b(?:prima|poi|invece|first|then|instead)\b", text):
        # Do not silently downgrade an incomplete sequence into isolated defaults.
        return None, not approval
    if not row:
        return None, False
    if not parsed and re.search(
        r"\b(?:quando|when|solo|only|anziché|rather than)\b", text
    ):
        return None, False
    await check()
    guard_current_publication(check)
    return row.current, bool(parsed)
