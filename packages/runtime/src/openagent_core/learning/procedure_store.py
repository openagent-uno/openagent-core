"""Private, bounded, revisioned checklist choices in the user's MemoryDB."""

from __future__ import annotations

import hashlib
import json
import re
import time
import uuid
from dataclasses import dataclass

from .preferences import PreferenceStore, _key
from .procedure_signals import Procedure, base_task, valid_task

CONTEXT_PREFIX = "openagent.procedure-context:"


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def procedure_scope(ctx):
    """A trusted project/customer partition. Never infer one from chat text."""
    owner = _key(ctx)
    labels = [
        v[len(CONTEXT_PREFIX) :] for v in ctx.scopes if v.startswith(CONTEXT_PREFIX)
    ]
    if not labels:
        return owner
    if len(labels) != 1 or not labels[0].strip() or len(labels[0]) > 200:
        raise ValueError("Invalid procedure context")
    return digest(owner + ":" + labels[0])


@dataclass(frozen=True)
class Revision:
    current: Procedure
    previous: Procedure | None
    revision: str
    origin: str = "legacy"
    state: str = "active"
    document: str | None = None
    fingerprint: str | None = None
    base: str = ""
    created: int | None = None


async def _load(conn, scope, task=None, stage="current"):
    rows = await conn.execute_fetchall(
        """SELECT c.task,c.steps,c.revision,p.steps,d.origin,d.state,d.document,d.fingerprint,d.base,d.created
        FROM personal_procedures c
        LEFT JOIN personal_procedures p ON c.scope=p.scope AND c.task=p.task
            AND p.stage=?
        LEFT JOIN personal_procedure_details d ON d.revision=c.revision
        WHERE c.scope=? AND c.stage=? AND (? IS NULL OR c.task=?) ORDER BY c.task""",
        ("previous" if stage == "current" else "current", scope, stage, task, task),
    )
    return {
        key: Revision(
            Procedure(key, tuple(json.loads(steps))),
            Procedure(key, tuple(json.loads(previous))) if previous else None,
            revision,
            origin or "legacy",
            state or "active",
            doc,
            fingerprint,
            base or "",
            created,
        )
        for key, steps, revision, previous, origin, state, doc, fingerprint, base, created in rows
    }


async def _retire(conn, key):
    await conn.execute(
        "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage IN ('previous','candidate','draft','rejected')",
        key,
    )
    await conn.execute(
        "UPDATE personal_procedures SET stage='previous' WHERE scope=? AND task=? AND stage='current'",
        key,
    )


async def _sessions(conn, revisions, session_id):
    sessions = {session_id}
    for revision in set(revisions) - {""}:
        sessions.update(
            r[0]
            for r in await conn.execute_fetchall(
                "SELECT session_id FROM personal_procedure_sources WHERE revision=?",
                (revision,),
            )
        )
    if len(sessions) > 32:
        raise ValueError("Restate the complete procedure before further amendments")
    return sessions


async def _insert(
    conn, key, stage, steps, events, sessions, origin, document, fingerprint, base
):
    token = uuid.uuid4().hex
    await conn.execute(
        "INSERT INTO personal_procedures VALUES(?,?,?,?,?,?)",
        (*key, stage, steps, token, json.dumps(events)),
    )
    await conn.executemany(
        "INSERT INTO personal_procedure_sources VALUES(?,?)",
        [(sid, token) for sid in sessions],
    )
    await conn.execute(
        "INSERT INTO personal_procedure_details VALUES(?,?,?,?,?,?,?)",
        (token, origin, "active", int(time.time()), document, fingerprint, base),
    )
    return token


class ProcedureStore:
    """Trusted storage API. The caller must authenticate and authorize each operation."""

    def __init__(self, db):
        self.db = db

    async def read(self, ctx, task=None, *, drafts=False):
        async with self.db._scheduler_reader() as conn:
            return await _load(
                conn, procedure_scope(ctx), task, "draft" if drafts else "current"
            )

    async def previous(self, ctx, task):
        async with self.db._scheduler_reader() as conn:
            return (await _load(conn, procedure_scope(ctx), task, "previous")).get(task)

    async def observe(
        self,
        ctx,
        event_id,
        procedure,
        *,
        explicit=False,
        expected=None,
        derived=False,
        parent=None,
        draft=False,
        document=None,
        fingerprint=None,
        origin=None,
    ):
        """One instruction or two verified events. A draft can never corroborate either."""
        if (
            type(procedure) is not Procedure
            or not isinstance(event_id, str)
            or not event_id.strip()
            or type(explicit) is not bool
            or (derived and not expected)
            or type(draft) is not bool
            or type(derived) is not bool
            or ((derived or parent) and not explicit)
            or (draft and explicit)
        ):
            raise ValueError("Invalid procedure observation")
        if (document is not None or fingerprint is not None) and not (
            draft
            and re.fullmatch("[0-9a-f]{32}", document or "")
            and re.fullmatch("[0-9a-f]{64}", fingerprint or "")
        ):
            raise ValueError("Invalid document reference")
        origin = origin or (
            "conversation" if draft else "instruction" if explicit else "verified"
        )
        if (not draft and not explicit and origin != "verified") or origin not in {
            "instruction",
            "verified",
            "correction",
            "conversation",
            "document",
            "extraction",
            "profile",
        }:
            raise ValueError("Unknown origin")
        scope = procedure_scope(ctx)
        task = procedure.task
        key = (scope, task)
        event = digest(event_id)
        steps = json.dumps(procedure.steps)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            if await PreferenceStore._paused(conn, _key(ctx)):
                return
            rows = await conn.execute_fetchall(
                """SELECT stage,steps,c.revision,events,d.origin,d.document,d.fingerprint
                   FROM personal_procedures c LEFT JOIN personal_procedure_details d
                   ON c.revision=d.revision WHERE scope=? AND task=?""",
                key,
            )
            versions = {
                stage: (body, rev, json.loads(events), source, doc, fp)
                for stage, body, rev, events, source, doc, fp in rows
            }
            empty = (None, "", [], None, None, None)
            current, head, _, _, doc, fp = versions.get("current", empty)
            if head and not explicit:
                # A verification is evidence, not consent to overwrite an existing
                # method. Make a change reviewable even on the trusted host path.
                if (await _load(conn, scope, task))[task].state in {
                    "paused",
                    "suspended",
                }:
                    return
                if current == steps and not document:
                    # An equivalent read demonstration cannot remove a guide's
                    # access check or convert a pinned preference to an inference.
                    return
                draft = True
            if (
                not explicit
                and not document
                and versions.get("rejected", empty)[0] == steps
            ):
                return
            if any(event in ver[2] for ver in versions.values()):
                if draft and "draft" in versions and event in versions["draft"][2]:
                    return versions["draft"][1]
                return
            if expected is not None and head != expected:
                raise ValueError("Procedure changed since review")
            if parent:
                general = (await _load(conn, scope, base_task(task))).get(
                    base_task(task)
                )
                if (
                    head
                    or base_task(task) == task
                    or not general
                    or general.revision != parent
                ):
                    raise ValueError("General procedure changed since review")
                doc, fp = general.document, general.fingerprint
            if derived or parent:
                document, fingerprint = doc, fp
            candidate, candidate_id, sources, evidence, _, _ = versions.get(
                "candidate", empty
            )
            confirmed = explicit or (candidate == steps and evidence == "verified")
            stage = "draft" if draft else "current" if confirmed else "candidate"
            if draft:
                old = versions.get("draft", empty)
                if old[4] and not document:
                    # An ordinary request must not displace a pending guide review.
                    return
                if old[0] == steps and (document, fingerprint) == old[4:]:
                    return old[1]
            if steps == current and (doc, fp) == (document, fingerprint):
                if not draft:
                    await conn.execute(
                        "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage='candidate'",
                        key,
                    )
                return
            inherited = [head if derived else "", parent or ""]
            if stage == "current" and not explicit:
                inherited.append(candidate_id)
            sessions = await _sessions(conn, inherited, ctx.session_id)
            if stage == "current":
                if head and origin == "correction":
                    await self._append(conn, head, event, ctx.session_id, "corrected")
                await _retire(conn, key)
            else:
                await conn.execute(
                    "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage=?",
                    (*key, stage),
                )
            token = await _insert(
                conn,
                key,
                stage,
                steps,
                [*sources, event] if stage == "current" and not explicit else [event],
                sessions,
                origin,
                document,
                fingerprint,
                head,
            )
            if draft:
                return token

    async def review(self, ctx, task, *, expected, approve):
        """Atomically accept or discard the exact proposal previously displayed."""
        key = (procedure_scope(ctx), task)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            row = (await _load(conn, key[0], task, "draft")).get(task)
            if not row or row.revision != expected or type(approve) is not bool:
                raise ValueError("Draft changed since review")
            if not approve:
                # Respect rejection across sessions. Forget removes this marker too.
                await conn.execute(
                    "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage IN ('candidate','rejected')",
                    key,
                )
                await conn.execute(
                    "UPDATE personal_procedures SET stage='rejected' WHERE revision=?",
                    (expected,),
                )
                return
            if await PreferenceStore._paused(conn, _key(ctx)):
                raise PermissionError("Learning paused")
            current = (await _load(conn, key[0], task)).get(task)
            if row.base != (current.revision if current else ""):
                raise ValueError("Procedure changed since proposal")
            sessions = await _sessions(conn, [expected], ctx.session_id)
            await _retire(conn, key)
            await _insert(
                conn,
                key,
                "current",
                json.dumps(row.current.steps),
                [digest(expected)],
                sessions,
                row.origin,
                row.document,
                row.fingerprint,
                row.base,
            )

    async def undo(self, ctx, task, *, expected):
        key = (procedure_scope(ctx), task)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            deleted = await conn.execute(
                "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage='current' AND revision=?",
                (*key, expected),
            )
            if deleted.rowcount != 1:
                raise ValueError("Procedure changed since review")
            await conn.execute(
                "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage IN ('candidate','draft')",
                key,
            )
            old = (await _load(conn, key[0], task, "previous")).get(task)
            if old:
                # A fresh identity fences delayed edits and outcomes.
                token = uuid.uuid4().hex
                for table in (
                    "personal_procedure_sources",
                    "personal_procedure_details",
                    "personal_procedure_results",
                ):
                    await conn.execute(
                        f"UPDATE {table} SET revision=? WHERE revision=?",
                        (token, old.revision),
                    )
                await conn.execute(
                    "UPDATE personal_procedures SET stage='current',revision=? WHERE revision=?",
                    (token, old.revision),
                )

    async def forget(self, ctx, task=None, *, expected=None):
        if task is not None and not valid_task(task):
            raise ValueError("Unknown task")
        scope = procedure_scope(ctx)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            if task is None:
                await conn.execute("DELETE FROM personal_work WHERE scope=? AND kind='method'", (scope,))
            if expected is not None:
                active = (await _load(conn, scope, task)).get(task)
                if not active or active.revision != expected:
                    raise ValueError("Procedure changed since review")
            await conn.execute(
                "DELETE FROM personal_procedures WHERE scope=? AND (? IS NULL OR task=?)",
                (scope, task, task),
            )

    async def set_state(self, ctx, task, *, expected, state):
        """Pause one slot, resume it or protect it from automatic suspension."""
        if state not in {"paused", "active", "pinned"}:
            raise ValueError("Invalid procedure state")
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            row = (await _load(conn, procedure_scope(ctx), task)).get(task)
            if not row or row.revision != expected:
                raise ValueError("Procedure changed since review")
            await conn.execute(
                """INSERT INTO personal_procedure_details VALUES(?,'legacy',?,?,NULL,NULL,'')
                   ON CONFLICT(revision) DO UPDATE SET state=excluded.state""",
                (expected, state, int(time.time())),
            )
            if row.state in {"paused", "suspended"} and state != "paused":
                # Reset only the consecutive failure window, preserving the results.
                await self._append(
                    conn, expected, uuid.uuid4().hex, ctx.session_id, "resumed"
                )

    @staticmethod
    async def _append(conn, revision, event, session, outcome):
        added = await conn.execute(
            "INSERT OR IGNORE INTO personal_procedure_results VALUES(?,?,?,?,?)",
            (revision, digest(event), session, outcome, int(time.time())),
        )
        if added.rowcount != 1:
            return False
        await conn.execute(
            """DELETE FROM personal_procedure_results WHERE revision=? AND rowid NOT IN
               (SELECT rowid FROM personal_procedure_results WHERE revision=? ORDER BY rowid DESC LIMIT 32)""",
            (revision, revision),
        )
        return True

    async def result(self, ctx, task, *, expected, event, outcome):
        """Record a trusted outcome once per event in the retained window."""
        if (
            outcome
            not in {"verified", "method_error", "unrelated", "unknown", "corrected"}
            or not isinstance(event, str)
            or not event.strip()
        ):
            raise ValueError("Invalid procedure result")
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            if await PreferenceStore._paused(conn, _key(ctx)):
                return
            row = (await _load(conn, procedure_scope(ctx), task)).get(task)
            if (
                not row
                or row.revision != expected
                or row.state in {"paused", "suspended"}
            ):
                return
            if not await self._append(conn, expected, event, ctx.session_id, outcome):
                return
            if (
                outcome != "method_error"
                or row.origin != "verified"
                or row.state == "pinned"
            ):
                return
            recent = await conn.execute_fetchall(
                """SELECT outcome FROM personal_procedure_results WHERE revision=?
                   AND outcome IN ('verified','method_error','resumed') ORDER BY rowid DESC LIMIT 3""",
                (expected,),
            )
            if [r[0] for r in recent] == ["method_error"] * 3:
                await conn.execute(
                    "UPDATE personal_procedure_details SET state='suspended' WHERE revision=?",
                    (expected,),
                )

    async def health(self, ctx, task, *, expected, previous=False):
        """Recent, per-version measurements, including unknown outcomes."""
        async with self.db._scheduler_reader() as conn:
            row = (
                await _load(
                    conn,
                    procedure_scope(ctx),
                    task,
                    "previous" if previous else "current",
                )
            ).get(task)
            if not row or row.revision != expected:
                raise ValueError("Procedure changed since review")
            rows = await conn.execute_fetchall(
                """SELECT outcome,observed FROM personal_procedure_results
                   WHERE revision=? AND outcome!='resumed' ORDER BY rowid DESC""",
                (expected,),
            )
            counts = {
                name: sum(r[0] == name for r in rows)
                for name in (
                    "verified",
                    "method_error",
                    "unrelated",
                    "unknown",
                    "corrected",
                )
            }
            last = rows[0][1] if rows else None
            # Dormancy is a review signal only. Never delete or suspend based on age.
            stale = bool(
                (last or row.created)
                and time.time() - (last or row.created) >= 90 * 86400
            )
            return dict(
                counts,
                last_used=last,
                stale=stale,
                recent_corrections=sum(r[0] == "corrected" for r in rows[:5]),
                review=row.state == "suspended"
                or counts["method_error"] >= 3
                or (stale and row.state != "pinned"),
            )

    async def schedule_offer(self, ctx, task, *, expected, dismiss=False):
        """One invitation per revision after two independently verified sessions."""
        async with (
            self.db._isolated_write(lock_wait_ms=500)
            if dismiss else self.db._scheduler_reader()
        ) as conn:
            if await PreferenceStore._paused(conn, _key(ctx)):
                return False
            row = (await _load(conn, procedure_scope(ctx), task)).get(task)
            if (not row or row.revision != expected or row.state not in {"active", "pinned"}
                    or row.current.conditional or row.document):
                return False
            results = await conn.execute_fetchall(
                """SELECT session_id, outcome FROM personal_procedure_results
                   WHERE revision=? AND NOT EXISTS (
                     SELECT 1 FROM procedure_schedule_decisions WHERE revision=?
                   ) ORDER BY rowid DESC LIMIT 8""", (expected, expected),
            )
            if (len({r[0] for r in results if r[1] == "verified"}) < 2
                    or any(r[1] in {"method_error", "corrected"} for r in results)):
                return False
            if dismiss:
                await conn.execute("INSERT INTO procedure_schedule_decisions VALUES(?)", (expected,))
            return True
