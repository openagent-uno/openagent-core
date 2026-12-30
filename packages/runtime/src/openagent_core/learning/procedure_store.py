"""Private, bounded, revisioned checklist choices in the user's MemoryDB."""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass

from .preferences import PreferenceStore, _key
from .procedure_signals import Procedure


@dataclass(frozen=True)
class Revision:
    current: Procedure
    previous: Procedure | None
    revision: str


class ProcedureStore:
    """Trusted storage API. The caller must authenticate and authorize each operation."""

    def __init__(self, db):
        self.db = db

    async def read(self, ctx, task=None):
        scope = _key(ctx)
        async with self.db._scheduler_reader() as conn:
            rows = await conn.execute_fetchall(
                """SELECT c.task,c.steps,c.revision,p.steps FROM personal_procedures c
                LEFT JOIN personal_procedures p ON c.scope=p.scope AND c.task=p.task
                    AND p.stage='previous'
                WHERE c.scope=? AND c.stage='current' AND (? IS NULL OR c.task=?) ORDER BY c.task""",
                (scope, task, task),
            )
        # Revalidate on read. Stored data is never interpolated into a prompt.
        return {
            key: Revision(
                Procedure(key, tuple(json.loads(steps))),
                Procedure(key, tuple(json.loads(previous))) if previous else None,
                revision,
            )
            for key, steps, revision, previous in rows
        }

    async def observe(
        self, ctx, event_id, procedure, *, explicit=False, expected=None, derived=False
    ):
        """Two independent matching examples, or one explicit request. Empty expected means no head."""
        if (
            type(procedure) is not Procedure
            or not isinstance(event_id, str)
            or not event_id.strip()
            or type(explicit) is not bool
            or (derived and not expected)
        ):
            raise ValueError("Invalid procedure observation")
        scope = _key(ctx)
        event = hashlib.sha256(event_id.encode()).hexdigest()
        steps = json.dumps(procedure.steps)
        key = (scope, procedure.task)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            if await PreferenceStore._paused(conn, scope):
                return
            rows = await conn.execute_fetchall(
                "SELECT stage,steps,revision,events FROM personal_procedures WHERE scope=? AND task=?",
                key,
            )
            versions = {
                stage: (body, rev, json.loads(events))
                for stage, body, rev, events in rows
            }
            current, head, _ = versions.get("current", (None, "", []))
            if any(event in events for _, _, events in versions.values()):
                return
            if expected is not None and head != expected:
                raise ValueError("Procedure changed since review")
            candidate, candidate_id, sources = versions.get("candidate", (None, "", []))
            confirmed = explicit or candidate == steps
            revision = uuid.uuid4().hex
            # Copy provenance before retiring the candidate. A purge of either
            # contributing session also invalidates an amended checklist.
            inherited = (
                head
                if derived
                else (candidate_id if candidate == steps and not explicit else "")
            )
            sessions = {ctx.session_id}
            if inherited:
                sessions.update(
                    row[0]
                    for row in await conn.execute_fetchall(
                        "SELECT session_id FROM personal_procedure_sources WHERE revision=?",
                        (inherited,),
                    )
                )
            if len(sessions) > 32:
                raise ValueError(
                    "Restate the complete procedure before further amendments"
                )
            await conn.execute(
                "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage='candidate'",
                key,
            )
            if steps == current:
                return
            if confirmed:
                await conn.execute(
                    "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage='previous'",
                    key,
                )
                await conn.execute(
                    "UPDATE personal_procedures SET stage='previous' WHERE scope=? AND task=? AND stage='current'",
                    key,
                )
            events = [event] if explicit or not confirmed else [*sources, event]
            await conn.execute(
                "INSERT INTO personal_procedures VALUES(?,?,?,?,?,?)",
                (
                    *key,
                    "current" if confirmed else "candidate",
                    steps,
                    revision,
                    json.dumps(events),
                ),
            )
            await conn.executemany(
                "INSERT INTO personal_procedure_sources VALUES(?,?)",
                [(session, revision) for session in sessions],
            )

    async def undo(self, ctx, task, *, expected):
        key = (_key(ctx), task)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            deleted = await conn.execute(
                "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage='current' AND revision=?",
                (*key, expected),
            )
            if deleted.rowcount != 1:
                raise ValueError("Procedure changed since review")
            await conn.execute(
                "DELETE FROM personal_procedures WHERE scope=? AND task=? AND stage='candidate'",
                key,
            )
            # Issue a fresh token on restore to fence late feedback for the old version.
            token = uuid.uuid4().hex
            await conn.execute(
                """UPDATE personal_procedure_sources SET revision=? WHERE revision IN
                (SELECT revision FROM personal_procedures WHERE scope=? AND task=? AND stage='previous')""",
                (token, *key),
            )
            await conn.execute(
                """UPDATE personal_procedures SET stage='current',revision=?
                WHERE scope=? AND task=? AND stage='previous'""",
                (token, *key),
            )

    async def forget(self, ctx, task=None):
        scope = _key(ctx)
        async with self.db._isolated_write(lock_wait_ms=500) as conn:
            await conn.execute(
                "DELETE FROM personal_procedures WHERE scope=? AND (? IS NULL OR task=?)",
                (scope, task, task),
            )
