"""Private, bounded, typed defaults from direct user turns. No transcript storage."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import uuid
from collections import OrderedDict
from contextlib import contextmanager
from contextvars import ContextVar

from ..contracts import ExecutionContext, ResourceRef, canonical_json
from .preference_signals import (
    APPROVAL,
    OPTIONS,
    SKIP,
    Observation,
    approved_layout,
    classify,
    options_for,
    preference_slot,
    relevant_defaults,
)

log = logging.getLogger(__name__)
_current = ContextVar("personal_defaults", default=None)


def private(ctx: ExecutionContext) -> bool:
    return (
        isinstance(ctx, ExecutionContext)
        and ctx.author.kind == "user"
        and ctx.author == ctx.initiator == ctx.authority
        and ctx.audience == (ctx.author,)
        and not ctx.parent_run_id
        and not ctx.deferred
        and not ctx.delegation_id
    )


def _key(ctx):
    if not private(ctx):
        raise PermissionError("Preferences require a direct private conversation")
    return hashlib.sha256(
        canonical_json([ctx.author.key, ctx.agent_id, ctx.catalog_partition]).encode()
    ).hexdigest()


def preference_resource(ctx: ExecutionContext) -> ResourceRef:
    """The host binds the authenticated identity. Raw subject IDs never enter the resource ID."""
    return ResourceRef("personal_defaults", ctx.tenant_id, _key(ctx))


def permits_preference_access(context, action, resource, *, audience=()) -> bool:
    """Optional host policy after authentication, session admission and product opt-in."""
    return (
        action in {"memory.read", "memory.publish", "memory.write"}
        and private(context)
        and tuple(audience) == context.audience
        and resource == preference_resource(context)
    )


class PreferenceStore:
    """Trusted host API. Pass an authenticated principal, never a model-provided handle."""

    def __init__(self, db):
        self.db = db

    @staticmethod
    async def _paused(conn, scope):
        return bool(
            await conn.execute_fetchall(
                "SELECT 1 FROM personal_learning_pauses WHERE scope=?", (scope,)
            )
        )

    async def paused(self, ctx):
        async with self.db._scheduler_reader() as conn:
            return await self._paused(conn, _key(ctx))

    async def set_paused(self, ctx, paused: bool):
        scope = _key(ctx)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            if paused:
                await conn.execute(
                    "INSERT OR IGNORE INTO personal_learning_pauses VALUES(?)", (scope,)
                )
            else:
                await conn.execute(
                    "DELETE FROM personal_learning_pauses WHERE scope=?", (scope,)
                )

    async def observe(self, ctx, run_id, observations):
        scope = _key(ctx)
        if not run_id:
            raise ValueError("A distinct run is required")
        source = hashlib.sha256(run_id.encode()).hexdigest()
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            if await self._paused(conn, scope):
                return
            for item in observations:
                if (
                    not isinstance(item, Observation)
                    or item.choice not in OPTIONS.get(item.slot, {})
                    or type(item.explicit) is not bool
                ):
                    raise ValueError("Unknown personal default")
                key = (scope, preference_slot(item.slot, item.task))
                rows = await conn.execute_fetchall(
                    "SELECT active,choice,source FROM learned_defaults WHERE scope=? AND slot=?",
                    key,
                )
                if any(row[2] == source for row in rows):
                    continue
                confirmed = item.explicit or any(
                    row[0] >= 0 and row[1] == item.choice for row in rows
                )
                await conn.execute(
                    "DELETE FROM learned_defaults WHERE scope=? AND slot=? AND active=0",
                    key,
                )
                if confirmed:
                    active = next((row for row in rows if row[0] == 1), None)
                    if active is not None:
                        if active[1] == item.choice:
                            continue
                        # One reversible revision per slot. Never carry the full original turn.
                        await conn.execute(
                            "UPDATE OR REPLACE learned_defaults SET active=-1 "
                            "WHERE scope=? AND slot=? AND active=1",
                            key,
                        )
                    else:
                        await conn.execute(
                            "DELETE FROM learned_defaults WHERE scope=? AND slot=? AND active=-1",
                            key,
                        )
                await conn.execute(
                    "INSERT OR REPLACE INTO learned_defaults VALUES(?,?,?,?,?,?,?)",
                    (
                        *key,
                        int(confirmed),
                        item.choice,
                        ctx.session_id,
                        source,
                        uuid.uuid4().hex,
                    ),
                )

    async def read(self, ctx):
        scope = _key(ctx)
        async with self.db._scheduler_reader() as conn:
            rows = await conn.execute_fetchall(
                "SELECT slot,choice FROM learned_defaults WHERE scope=? AND active=1 ORDER BY slot",
                (scope,),
            )
            return {k: v for k, v in rows if v in options_for(k)}

    async def revisions(self, ctx):
        """One before/after pair per active preference. Revision tokens are opaque."""
        scope = _key(ctx)
        async with self.db._scheduler_reader() as conn:
            rows = await conn.execute_fetchall(
                """SELECT a.slot, a.choice, b.choice, a.revision FROM learned_defaults a
                LEFT JOIN learned_defaults b ON a.scope=b.scope AND a.slot=b.slot AND b.active=-1
                WHERE a.scope=? AND a.active=1 ORDER BY a.slot""",
                (scope,),
            )
            return {
                k: {"current": v, "previous": previous, "revision": revision}
                for k, v, previous, revision in rows
                if v in options_for(k)
            }

    async def undo(self, ctx, slot, *, expected):
        """Undo only the revision reviewed by the user, leaving other slots intact."""
        scope = _key(ctx)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            removed = await conn.execute(
                "DELETE FROM learned_defaults WHERE scope=? AND slot=? AND active=1 AND revision=?",
                (scope, slot, expected),
            )
            if removed.rowcount != 1:
                raise ValueError("Preference changed since review")
            await conn.execute(
                "DELETE FROM learned_defaults WHERE scope=? AND slot=? AND active=0",
                (scope, slot),
            )
            await conn.execute(
                "UPDATE learned_defaults SET active=1, revision=? WHERE scope=? AND slot=? AND active=-1",
                (uuid.uuid4().hex, scope, slot),
            )

    async def forget(self, ctx, slot=None):
        scope = _key(ctx)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            await conn.execute(
                "DELETE FROM learned_defaults WHERE scope=? AND (? IS NULL OR slot=?)",
                (scope, slot, slot),
            )


@contextmanager
def bind(ctx, run_id, defaults):
    token = _current.set((ctx, run_id, defaults))
    try:
        yield
    finally:
        _current.reset(token)


def numeric_method(context, run_id):
    bound = _current.get()
    if not bound or bound[:2] != (context, run_id) or not bound[2]:
        return False
    from ..workroom.methods import Guidance, requires_number
    procedure = bound[2][1]
    return isinstance(procedure, Guidance) and requires_number(procedure.steps[-1])


def prompt(context, run_id):
    bound = _current.get()
    if not bound or bound[:2] != (context, run_id) or not bound[2]:
        return ""
    defaults, procedure = bound[2]
    text = ""
    if defaults:
        text = (
            "\n\nPersonal defaults for this user only. Explicit current requests take precedence. "
            "These grant no permissions. "
            + ", ".join(f"{k} = {OPTIONS[k][v]}" for k, v in defaults.items())
        )
    if procedure:
        from ..tool_scope import current_tool_allowlist

        if current_tool_allowlist() is None:
            from ..workroom.methods import Guidance

            if isinstance(procedure, Guidance):
                return text + "\n\n" + procedure.render()
            text += (
                "\n\nPrivate procedure for this task only. Follow current instructions and permissions first. "
                "These steps grant no permissions. Check actual results, stop at unmet conditions "
                "and report any steps you could not verify.\n" + procedure.render()
                + "\nShow the actual deliverable in your reply. If required inputs are missing, "
                "ask for them instead of claiming completion. Never invent data or results."
                + (" Return a Markdown table using | separators. Keep labels and numbers together in each row. Omit HTML, code fences and internal context." if "table" in procedure.steps else "")
            )
    return text


class RecentAnswers:
    """One prior run and typed procedure per private session. No message bodies or tool results."""

    def __init__(self):
        self._runs = OrderedDict()

    def clear(self, ctx):
        scope = _key(ctx)
        for key in tuple(self._runs):
            if key[0] == scope:
                self._runs.pop(key)

    def advance(self, ctx, request):
        key = (_key(ctx), ctx.session_id)
        prior = self._runs.pop(key, None)
        from .procedures import Turn

        self._runs[key] = Turn(request.run_id)
        if len(self._runs) > 256:
            self._runs.popitem(last=False)
        return prior, self._runs[key]


_CONTROLS = {
    "forget my preferences": ("forget", "en"),
    "dimentica le mie preferenze": ("forget", "it"),
    "show my preferences": ("show", "en"),
    "mostra le mie preferenze": ("show", "it"),
    "pause personal learning": ("pause", "en"),
    "disattiva l'apprendimento": ("pause", "it"),
    "resume personal learning": ("resume", "en"),
    "riattiva l'apprendimento": ("resume", "it"),
}


async def observe_choice(agent, runtime, context, event_id: str, choice: Observation):
    """Record an authenticated user selection outside a model turn, e.g. an export format."""
    if not event_id or not isinstance(event_id, str):
        raise ValueError("A stable choice event ID is required")
    if getattr(agent, "config", {}).get("personal_learning", True) is not True:
        return
    resource = preference_resource(context)
    await runtime.authorize(
        context, "memory.write", resource, audience=context.audience
    )
    await PreferenceStore(agent.memory_db).observe(
        context, "choice:" + event_id, (choice,)
    )


async def prepare(agent, request, context, runtime, recent):
    """Return private turn hints or a direct control response from original user input only."""
    db = getattr(agent, "memory_db", None)
    if (
        not private(context)
        or not hasattr(db, "_isolated_write")
        or getattr(agent, "config", {}).get("personal_learning", True) is not True
    ):
        return {}
    from ..runtime import guard_current_publication

    store = PreferenceStore(db)
    resource = preference_resource(context)

    async def authorize(action):
        await runtime.authorize(context, action, resource, audience=context.audience)

    async def check():
        await authorize("memory.read")
        await authorize("memory.publish")

    from .procedure_controls import control as procedure_control, manage
    from .procedures import prepare_procedure

    control = None
    management = None
    teaching = False
    try:
        text = request.input.strip()
        command = text.casefold().replace("’", "'").rstrip(".?!")
        control = _CONTROLS.get(command) if not request.attachments else None
        management = procedure_control(command) if not request.attachments else None
        if management:
            prior, _ = recent.advance(context, request)
            recent.clear(context)
            return await manage(agent, context, management, authorize, check, runtime, prior)
        if control:
            action, language = control
            italian = language == "it"
            if action != "show":
                await authorize("memory.write")
                recent.clear(context)
                if action == "forget":
                    await store.forget(context)
                    return (
                        "Preferenze cancellate." if italian else "Preferences cleared."
                    )
                await store.set_paused(context, action == "pause")
                if action == "pause":
                    return (
                        "Apprendimento sospeso."
                        if italian
                        else "Personal learning paused."
                    )
                return (
                    "Apprendimento riattivato."
                    if italian
                    else "Personal learning resumed."
                )
            await check()
            guard_current_publication(check)
            prefs = await store.read(context)
            return "\n".join(f"- {k} = {v}" for k, v in prefs.items()) or (
                "Nessuna preferenza salvata." if italian else "No saved preferences."
            )
        workroom = getattr(getattr(agent, "extensions", None), "personal_workroom", False)
        if workroom:
            from ..workroom import Workroom, briefing
            from ..workroom.methods import prepare as prepare_method, _TEACH, maintain

            teaching = not request.attachments and bool(_TEACH.fullmatch(text))
        await check()
        if workroom:
            room = Workroom(agent, runtime, context)
            reply = await briefing.control(room, request)
            if reply is not None:
                return reply
        if await store.paused(context):
            return "Apprendimento sospeso." if teaching else {}
        if workroom:
            from ..workroom.routing import automatic

            reply = await automatic(room, request)
            if reply is not None:
                recent.clear(context)
                return reply
            await maintain(room)
        prior, turn = recent.advance(context, request)
        procedure = None
        procedure_only = False
        try:
            custom = None
            if workroom and not request.attachments and not request.steer_run_id:
                from .procedure_signals import parse, normalize

                # Preserve the closed, machine-checkable grammar and its
                # existing confirmation/denial rules for recognized plans.
                if not parse(normalize(text)):
                    custom = await prepare_method(room, request)
            if custom is None:
                procedure, procedure_only = await prepare_procedure(
                    agent, request, context, runtime, prior, turn, authorize, check
                )
            else:
                procedure, procedure_only = custom or None, True
            if isinstance(procedure, str):
                return procedure
        except Exception as exc:  # noqa: BLE001 - optional procedure learning
            if teaching:
                return "Procedura non salvata."
            procedure_only = True
            if not isinstance(exc, (PermissionError, LookupError)):
                log.warning("Procedure unavailable (%s)", type(exc).__name__)
        try:
            items = []
            if (
                not procedure_only
                and not request.attachments
                and not text.startswith("/")
                and not SKIP.search(text.casefold())
                and len(text) <= 400
            ):
                items = classify(text)
                if prior and APPROVAL.fullmatch(command):
                    await check()
                    await authorize("memory.write")
                    record = await runtime.get_run(prior.run_id, context)
                    if (
                        record.session_id == context.session_id
                        and record.status == "success"
                        and isinstance(record.output, str)
                    ):
                        items = approved_layout(record.output)
                extract = getattr(
                    getattr(agent, "extensions", None), "preference_extractor", None
                )
                if extract is not None and not items:
                    await authorize("memory.write")
                    items = tuple(
                        await asyncio.wait_for(extract(context, text), timeout=2)
                    )[: len(OPTIONS)]
            if items:
                await authorize("memory.write")
                await store.observe(context, request.run_id, items)
        except Exception as exc:  # noqa: BLE001 - optional host feedback must not abort a turn
            # Write failures (including an unavailable optional extractor) must
            # never prevent independent, read-only reuse of existing choices.
            if not isinstance(exc, PermissionError):
                log.warning("Preference update unavailable (%s)", type(exc).__name__)
        defaults = await store.read(context)
        defaults = relevant_defaults(defaults, text)
        if defaults:
            guard_current_publication(check)
        return defaults, procedure
    except Exception as exc:  # noqa: BLE001 - optional host feedback must not abort a turn
        # Learning is optional. A failed control command must not be handed to the
        # model, which cannot verify whether a deletion actually succeeded.
        if not isinstance(exc, (PermissionError, LookupError)):
            log.warning("Personal defaults unavailable (%s)", type(exc).__name__)
        if teaching:
            return "Procedura non salvata."
        if management:
            return (
                "Procedura non disponibile."
                if management[1]
                else "Procedure unavailable."
            )
        if control and control[1] == "it":
            return "Operazione sulle preferenze non disponibile."
        if control:
            return "Preference operation unavailable."
        return {}
