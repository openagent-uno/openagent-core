"""Private, non-model controls. Mutations of proposals require the displayed token."""

import re

from ..runtime import guard_current_publication
from ..tool_scope import current_tool_allowlist
from .personal_procedures import PersonalProcedures
from .preferences import PreferenceStore
from .procedure_feedback import conversation, extract_document, validate_source
from .procedure_signals import named_task
from .procedure_store import ProcedureStore, procedure_scope

_ALL = {
    "impara da questa conversazione": ("conversation", True),
    "impara da questo lavoro": ("conversation", True),
    "learn from this conversation": ("conversation", False),
    "learn from this work": ("conversation", False),
    "mostra le mie procedure": ("show", True),
    "show my procedures": ("show", False),
    "dimentica le mie procedure": ("forget", True),
    "forget my procedures": ("forget", False),
    "mostra le procedure proposte": ("drafts", True),
    "show proposed procedures": ("drafts", False),
}
_COMMANDS = {
    "dimentica la procedura": ("forget", True),
    "forget the procedure": ("forget", False),
    "annulla la procedura": ("undo", True),
    "undo the procedure": ("undo", False),
    "sospendi la procedura": ("paused", True),
    "pause the procedure": ("paused", False),
    "riattiva la procedura": ("active", True),
    "resume the procedure": ("active", False),
    "proteggi la procedura": ("pinned", True),
    "pin the procedure": ("pinned", False),
    "impara dal documento": ("document", True),
    "learn from document": ("document", False),
    "approva procedura": ("approve", True),
    "approve procedure": ("approve", False),
    "rifiuta procedura": ("reject", True),
    "reject procedure": ("reject", False),
}


def control(command):
    if command in _ALL:
        return (*_ALL[command], None)
    for prefix, (action, it) in _COMMANDS.items():
        if command == prefix or command.startswith(prefix + " "):
            key = command[len(prefix) :].strip()
            if action in {"approve", "reject", "document"}:
                return action, it, key if re.fullmatch("[a-f0-9]{32}", key) else ""
            return (
                action,
                it,
                named_task(
                    re.sub(r"^(?:per (?:i |le |gli |il )?|for (?:the )?)", "", key)
                ),
            )
    return None


async def show_draft(agent, ctx, row, it, check):
    active = (await ProcedureStore(agent.memory_db).read(ctx, row.current.task)).get(
        row.current.task
    )

    async def recheck():
        await check()
        await validate_source(agent, ctx, row)
        await validate_source(agent, ctx, active)

    await recheck()
    guard_current_publication(recheck)
    before = (
        ("Prima" if it else "Before") + "\n" + active.current.render(it) + "\n"
        if active
        else ""
    )
    approve, reject = (
        ("Approva procedura", "Rifiuta procedura")
        if it
        else ("Approve procedure", "Reject procedure")
    )
    return (
        row.current.task
        + "\n"
        + before
        + ("Proposta" if it else "Proposed")
        + "\n"
        + row.current.render(it)
        + f"\n{approve} {row.revision}\n{reject} {row.revision}"
    )


async def manage(agent, ctx, command, authorize, check, runtime, prior):
    action, it, task = command
    if task == "" or current_tool_allowlist() is not None:
        raise PermissionError("Unavailable procedure")
    store = ProcedureStore(agent.memory_db)
    library = PersonalProcedures(agent, runtime)
    if action == "forget":
        await authorize("memory.write")
        await store.forget(ctx, task)
        return "Procedure cancellate." if it else "Procedures cleared."
    await check()
    guard_current_publication(check)
    if action == "conversation":
        await authorize("memory.write")
        if (
            not prior
            or prior.scope != procedure_scope(ctx)
            or not prior.anchor
            or not prior.history
            or await PreferenceStore(agent.memory_db).paused(ctx)
        ):
            raise PermissionError("No eligible conversation")
        plan = await conversation(agent, runtime, ctx, prior)
        if not plan:
            return (
                "Nessuna procedura verificabile." if it else "No verifiable procedure."
            )
        await check()
        await authorize("memory.write")
        token = await store.observe(
            ctx, "proposal:" + prior.run_id, plan, draft=True, origin="conversation"
        )
        draft = (await store.read(ctx, plan.task, drafts=True)).get(plan.task)
        if draft and draft.revision == token:
            return await show_draft(agent, ctx, draft, it, check)
        return "Nessuna nuova proposta." if it else "No new proposal."
    if action == "document":
        await authorize("memory.write")
        if await PreferenceStore(agent.memory_db).paused(ctx):
            raise PermissionError("Learning paused")
        plan, fp = await extract_document(agent, ctx, task)
        await check()
        await authorize("memory.write")
        token = await store.observe(
            ctx,
            "document:" + task + ":" + fp,
            plan,
            draft=True,
            origin="document",
            document=task,
            fingerprint=fp,
        )
        draft = (await store.read(ctx, plan.task, drafts=True)).get(plan.task)
        if draft and draft.revision == token:
            return await show_draft(agent, ctx, draft, it, check)
        return "Nessuna nuova proposta." if it else "No new proposal."
    if action in {"approve", "reject", "drafts"}:
        drafts = await store.read(ctx, drafts=True)
        if action == "drafts":
            return "\n\n".join(
                [
                    await show_draft(agent, ctx, row, it, check)
                    for row in drafts.values()
                ]
            ) or ("Nessuna proposta." if it else "No proposals.")
        row = next((row for row in drafts.values() if row.revision == task), None)
        if row is None:
            raise ValueError("Stale draft")
        await library.change(ctx, row.current.task, action, expected=task)
        if action == "approve":
            return "Procedura approvata." if it else "Procedure approved."
        return "Proposta scartata." if it else "Proposal discarded."
    rows = await store.read(ctx, task)
    if not rows:
        return "Nessuna procedura salvata." if it else "No saved procedures."
    if action == "undo":
        await library.change(ctx, task, action, expected=rows[task].revision)
        return "Ultima modifica annullata." if it else "Last change undone."
    if action in {"active", "paused", "pinned"}:
        await library.change(ctx, task, action, expected=rows[task].revision)
        return "Procedura aggiornata." if it else "Procedure updated."
    output = []
    for key, row in rows.items():

        async def verify(row=row):
            await validate_source(agent, ctx, row)

        try:
            await verify()
        except PermissionError:
            output.append(
                key + (" — fonte non disponibile" if it else " — source unavailable")
            )
            continue
        if row.document:
            guard_current_publication(verify)
        info = await store.health(ctx, key, expected=row.revision)
        names = (
            ("verificati", "errori di metodo", "esiti ignoti")
            if it
            else ("verified", "method errors", "unknown")
        )
        info_text = ", ".join(
            f"{n} {info[k]}"
            for n, k in zip(names, ("verified", "method_error", "unknown"))
        )
        output.append(
            f"{key} ({row.origin}, {row.state})\n{row.current.render(it)}\n{info_text}"
        )
    return "\n\n".join(output)
