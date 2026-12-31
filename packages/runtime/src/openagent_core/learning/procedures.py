"""Private procedural learning from direct instructions and qualified demonstrations."""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass

from ..runtime import guard_current_publication
from ..tool_scope import current_tool_allowlist
from .preferences import preference_resource
from .procedure_feedback import demonstrated_plan, finish, validate_source
from .procedure_signals import (
    Procedure,
    ambiguous_variant,
    amend,
    base_task,
    before_output,
    eligible,
    normalize,
    parse,
    topic,
    variant_edit,
)
from .procedure_store import ProcedureStore, procedure_scope

log = logging.getLogger(__name__)
_APPROVE = re.compile(
    r"(?:(?:perfetto|bene|ok|ottimo|perfect|great)[,!]? )?"
    r"(?:fai sempre così|usa sempre questa procedura|segui sempre questi passaggi|"
    r"always do it this way|always use this procedure|keep these steps)"
)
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
        "payments",
        "status",
        "deduplicate",
    }
)


def permitted_reads(agent, defaults):
    # A conditional draft never needs a sending tool. Other plans (e.g.
    # fixing and testing code) retain the host's normal tool permissions.
    if defaults and defaults[1]:
        from ..workroom.methods import Guidance
        if isinstance(defaults[1], Guidance):
            return set()  # Free-form text is analysis-only, including inherited tools.
    if (
        defaults
        and defaults[1]
        and defaults[1].conditional
        and ("draft" in defaults[1].steps or "unanswered" in defaults[1].steps)
    ):
        tools = getattr(getattr(agent, "extensions", None), "procedure_tools", None)
        return {key for key, step in (tools or {}).items() if step in _READ_STEPS}
    return None


@dataclass
class Turn:
    run_id: str
    task: str | None = None
    revision: str = ""
    example: Procedure | None = None

    exact: str = ""
    used: Procedure | None = None
    explicit: bool = False
    extracted: bool = False
    scope: str = ""
    anchor: str = ""
    history: tuple[str, ...] = ()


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
    # The user explicitly reports missing inputs. This is neither a
    # demonstration nor permission to invent a finished report.
    if not request.attachments and not request.steer_run_id and current_tool_allowlist() is None:
        if re.fullmatch(
            r"(?:prepara|crea|genera) (?:il |un )?report[., ]+"
            r"(?:non (?:ho|abbiamo) (?:ancora )?(?:inviato |fornito )?i dati|mancano (?:ancora )?i dati)", text
        ):
            return "Mi servono i dati per preparare il report. Puoi inviarli o indicare la fonte?", True
        if re.fullmatch(
            r"(?:create|prepare|generate) (?:the |a )?report[., ]+"
            r"(?:i (?:have not|haven't) (?:yet )?(?:sent|provided) the data(?: yet)?|the data is missing)", text
        ):
            return "Please provide the missing data or identify its source so I can prepare the report.", True
    if (
        request.attachments
        or request.steer_run_id
        or current_tool_allowlist() is not None
        or not eligible(text)
    ):
        return None, False
    store = ProcedureStore(agent.memory_db)
    extensions = getattr(agent, "extensions", None)
    turn.scope = procedure_scope(ctx)
    parsed = None if question else parse(text)
    task = parsed[0].task if parsed else topic(text)
    approval = not question and bool(_APPROVE.fullmatch(text))
    variant = variant_edit(text, prior.task) if prior else None
    followup = (
        not question
        and prior
        and prior.task
        and prior.scope == turn.scope
        and not parsed
        and (
            approval
            or variant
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
    if followup:
        task = variant[0] if variant else prior.task
    if not task:
        if ambiguous_variant(text):
            return (
                "Quale variante della procedura vuoi usare?"
                if re.search(r"\b(?:prepara|il|per|vendite)\b", text)
                else "Which procedure variant should I use?"
            ), True
        if (
            prior
            and prior.scope == turn.scope
            and prior.anchor
            and not question
            and not approval
            and len(prior.history) < 8
        ):
            turn.anchor = prior.anchor
            turn.history = prior.history + (turn.run_id,)
        return None, False
    turn.task = task
    if not question and not approval:
        turn.anchor = task
        turn.history = (turn.run_id,)
    exact = (await store.read(ctx, task)).get(task)
    row = exact
    if not exact and task != base_task(task):
        row = (await store.read(ctx, base_task(task))).get(base_task(task))
    turn.exact = exact.revision if exact else ""
    turn.revision = row.revision if row else ""
    derived = False
    parent = None
    if followup:
        if turn.revision != prior.revision or (
            row and row.state in {"paused", "suspended"}
        ):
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
            proposal = prior.example or await demonstrated_plan(
                agent, runtime, ctx, prior.run_id, task
            )
            if not proposal:
                return None, False
            if row and proposal.steps == row.current.steps:
                await validate_source(agent, ctx, row)
                derived = bool(exact)
                parent = None if exact else row.revision
            parsed = (proposal, True)
        else:
            parsed = parse(text, task)
            if not parsed and (prior.example or row):
                if variant and not row:
                    return None, True
                base = (
                    Procedure(task, row.current.steps)
                    if variant
                    else prior.example or Procedure(task, row.current.steps)
                )
                revised = (
                    before_output(base, variant[1]) if variant else amend(text, base)
                )
                if revised:
                    parsed = (revised, True)
                    if row and base.steps == row.current.steps:
                        await validate_source(agent, ctx, row)
                        derived = bool(exact)
                        parent = None if exact else row.revision
            if not parsed:
                return None, bool(
                    re.search(r"\b(?:prima|poi|first|then|before|after|dopo)\b", text)
                )
    extractor = getattr(extensions, "procedure_extractor", None)
    if not parsed and extractor and not approval and not question:
        try:
            await authorize("memory.write")
            plan = await asyncio.wait_for(extractor(ctx, request.input), timeout=2)
            if type(plan) is Procedure and plan.task == task:
                parsed = (plan, False)
                turn.extracted = True
        except Exception as exc:  # noqa: BLE001 - optional extractor, retain read-only recall
            log.warning("Procedure extraction unavailable (%s)", type(exc).__name__)
    if parsed:
        plan, explicit = parsed
        await check()
        await authorize("memory.write")
        turn.example = plan
        turn.explicit = explicit
        if explicit:
            await store.observe(
                ctx,
                "turn:" + request.run_id,
                plan,
                explicit=True,
                expected=turn.exact,
                derived=derived,
                parent=parent,
                origin="correction" if followup and not approval else "instruction",
            )
            row = (await store.read(ctx, task)).get(task)
            turn.revision = turn.exact = row.revision if row else ""
    elif approval or re.search(r"\b(?:prima|poi|invece|first|then|instead)\b", text):
        return None, not approval
    if not parsed and re.search(
        r"\b(?:quando|when|solo|only|anziché|rather than)\b", text
    ):
        return None, False
    if row and row.state in {"paused", "suspended"}:
        return None, True
    if row and (not parsed or row.current == turn.example):

        async def live():
            await check()
            await validate_source(agent, ctx, row)

        await live()
        guard_current_publication(live)
        if turn.explicit and getattr(extensions, "acknowledge_procedure_edits", False):
            # Confirmation describes the persisted revision. It is not a
            # demonstration and cannot earn an outcome or scheduling credit.
            italian = bool(re.search(r"\b(?:per|quando|poi|prima|dopo|sempre|verifica|tabella|così)\b", text))
            notice = ("Procedura salvata. Non ho eseguito i passaggi." if italian
                      else "Procedure saved. I have not run these steps.")
            return notice + "\n" + row.current.render(italian=italian), True
        turn.used = row.current
        resolver = getattr(extensions, "procedure_facts", None)
        if resolver and row.current.conditional:
            try:
                facts = await asyncio.wait_for(resolver(ctx, task), timeout=2)
                _, stop = row.current.decide(facts)
            except Exception:  # noqa: BLE001 - unavailable evidence never authorizes action
                stop = "unknown"
            # A final confirmation is a boundary after preparing a draft.
            # Do not suppress the draft itself. Dispatch is still read-only.
            awaiting_draft = (
                "draft" in row.current.steps
                and row.current.steps[-1] == "confirm"
                and stop in {"approved", "unknown:approved"}
            )
            if stop and not awaiting_draft:
                return _stop(stop, text), True
    if (
        turn.used or turn.example or getattr(extensions, "procedure_tools", None)
    ) and not question:
        runtime._after_success(
            lambda: finish(agent, runtime, ctx, turn, check, authorize)
        )
    return turn.used, bool(parsed)


def _stop(reason, text):
    it = bool(
        re.search(
            r"\b(?:il|lo|la|per|i|prepara|controlla|verifica|gestisci|leggi|prima|ticket di)\b",
            text,
        )
    )
    messages = {
        "answered": (
            "A reply already exists. Stopped before drafting.",
            "Esiste già una risposta. Mi fermo prima della bozza.",
        ),
        "missing": ("Please provide the missing data.", "Mi servono i dati mancanti."),
        "approved": (
            "Please confirm before proceeding.",
            "Attendo la conferma prima di proseguire.",
        ),
        "tests_passed": ("Tests failed. Stopped.", "I test sono falliti. Mi fermo."),
    }
    return messages.get(
        reason,
        (
            "Could not verify the required condition. Stopped.",
            "Non posso verificare la condizione richiesta. Mi fermo.",
        ),
    )[it]
