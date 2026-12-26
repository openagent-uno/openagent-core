"""Authenticated host adapter for reviewed procedures. Never expose as model tools."""
from __future__ import annotations

from dataclasses import dataclass
import time

from openagent_core.review_library import ReviewLibrary


@dataclass(frozen=True)
class Replay:
    cases: int
    improved: int
    regressed: int
    failed: int


class ReviewWorkflow:
    """Bind one trusted scope and principal per request. Grants are rechecked on use."""

    def __init__(self, library: ReviewLibrary, scope: str, actor: str):
        self.library = library
        self.scope = scope
        self.actor = actor

    def receiver(self, *, name, expected, sanitize):
        """Install on the reviewer. Reject unless the host returns safe, reusable text."""
        async def receive(*, parent_session_id, review_session_id, proposal, usage):
            body = sanitize(proposal)
            if body is None:
                return None
            return self.library.submit(self.scope, self.actor, name, body,
                                       review_session_id, expected=expected)
        return receive

    def resolve(self, name, *, fallback=()):
        """Only host-selected scopes, in priority order. Never skip a denied grant."""
        for scope in (self.scope, *fallback):
            row = self.library.read(scope, self.actor, name)
            if row is not None:
                version, body = row
                return scope, version, body
        return None

    def record_use(self, name, version, reference):
        """Record trusted evidence of use, not merely a search hit."""
        lib = self.library
        if not isinstance(reference, str) or not reference.strip() or len(reference) > 512:
            raise ValueError("Invalid reference")
        with lib._write(self.scope, self.actor, "use"):
            if type(version) is not int or not lib.read(self.scope, self.actor, name, version):
                raise ValueError("Unknown version")
            prior = self._usage(reference)
            if prior:
                if prior != (name, version):
                    raise ValueError("Conflicting use")
                return False
            lib.db.execute("INSERT INTO review_uses VALUES(?,?,?,?,?,?)",
                           (self.scope, reference, name, version, self.actor, time.time()))
            return True

    def _usage(self, reference):
        row = self.library.db.execute("SELECT name,version FROM review_uses WHERE scope=? AND ref=?",
                                      (self.scope, reference)).fetchone()
        return tuple(row) if row else None

    def outcome(self, reference, event, result):
        self.library._check(self.scope, self.actor, "feedback")
        usage = self._usage(reference)
        if not usage:
            raise ValueError("Unknown use")
        return self.library.feedback(self.scope, self.actor, *usage, event, result)

    def evaluate(self, key, checks, *, approve=False):
        """Run the same offline checks on both texts. Approve only by explicit request."""
        if type(approve) is not bool:
            raise ValueError("Explicit decision required")
        lib = self.library
        draft = next((row for row in lib.pending(self.scope, self.actor) if row[0] == key), None)
        if not draft:
            raise ValueError("Proposal unavailable")
        _, name, parent, candidate, _ = draft
        old = lib.read(self.scope, self.actor, name, parent) if parent else None
        count = gains = losses = failed = 0
        for check in checks:
            before = check(old[1]) if old else False
            after = check(candidate)
            if type(before) is not bool or type(after) is not bool:
                raise ValueError("Invalid evaluation")
            count += 1
            gains += int(after and not before)
            losses += int(before and not after)
            failed += int(not after)
        if not count:
            raise ValueError("No evaluation cases")
        if approve and not failed:
            # Rechecks authority, state and base under the write lock after replay.
            lib.decide(self.scope, self.actor, key, accept=True)
        return Replay(count, gains, losses, failed)

    def maintenance(self, *, unused_before):
        """Return review candidates only. No automatic changes or raw text in reports."""
        lib = self.library
        lib._check(self.scope, self.actor, "review")
        rows = lib.db.execute("""
          SELECT v.name,v.version,
                 (SELECT max(u.created) FROM review_uses u
                  WHERE (u.scope,u.name,u.version)=(v.scope,v.name,v.version)) last_used,
                 (SELECT count(*) FROM review_outcomes o
                  WHERE (o.scope,o.name,o.version)=(v.scope,v.name,v.version)
                  AND o.outcome IN ('failed','corrected','reopened')) adverse,
                 count(*) OVER (PARTITION BY v.body) copies, v.created
          FROM review_versions v WHERE v.scope=? AND v.version=(
              SELECT max(version) FROM review_versions WHERE scope=v.scope AND name=v.name)
          ORDER BY v.name
        """, (self.scope,))
        return [dict(name=name, version=version, last_used=used, adverse=bad, copies=copies)
                for name, version, used, bad, copies, created in rows
                if bad or copies > 1 or (used if used is not None else created) < unused_before]


class AutomaticSkill:
    """One host-owned skill slot. Activate only tested, host-defined instructions.

    Bind a dedicated scope and name, never a shared agent's mutable identity.
    The local selector returns a catalog key, never free-form model instructions.
    """

    def __init__(self, workflow, *, name, catalog, select, checks):
        self.workflow = workflow
        self.name = name
        self.catalog = dict(catalog)
        self.select = select
        self.checks = tuple(checks)
        if not self.checks or not self.catalog or not all(
                isinstance(body, str) and body.strip() for body in self.catalog.values()):
            raise ValueError("Provide trusted instructions and replay cases")

    def current(self):
        """Return the latest healthy version still allowed by this host."""
        flow = self.workflow
        lib = flow.library
        lib._check(flow.scope, flow.actor, "read")
        row = lib.db.execute("""
            SELECT v.version, v.body FROM review_versions v
            WHERE v.scope=? AND v.name=? AND NOT EXISTS (
              SELECT 1 FROM review_outcomes o WHERE o.scope=v.scope AND o.name=v.name
              AND o.version=v.version AND o.outcome IN ('corrected','reopened','failed'))
            ORDER BY v.version DESC LIMIT 1
        """, (flow.scope, self.name)).fetchone()

        return row if row and row[1] in self.catalog.values() else None

    def prompt_provider(self, matches):
        """Return a host prompt provider. Match each authenticated request anew."""
        from openagent_core.prompts import PromptBlock
        from openagent_core.tool_scope import current_capability_sources

        class Provider:
            def prompt_blocks(_, context):
                if context is None or current_capability_sources() is not None or matches(context) is not True:
                    return ()
                row = self.current()
                if not row:
                    return ()
                return (PromptBlock("host.automatic_skill", str(row[0]), row[1], "host"),)
        return Provider()

    def instructions(self):
        row = self.current()
        if row and row[1] in self.catalog.values():
            return row[1]
        return ""

    def receiver(self):
        """Capture the base before starting the background model call."""
        flow = self.workflow
        lib = flow.library
        scope, actor = flow.scope, flow.actor
        lib._check(scope, actor, "activate")
        head = lib.read(scope, actor, self.name)
        expected = head[0] if head else 0

        async def receive(*, parent_session_id, review_session_id, proposal, usage):
            lib._check(scope, actor, "activate")
            choice = self.select(proposal)
            if choice not in self.catalog:
                return None
            body = self.catalog[choice]
            if lib.db.execute("SELECT 1 FROM review_versions WHERE scope=? AND name=? AND body=?",
                              (scope, self.name, body)).fetchone():
                return None
            key = lib.submit(scope, actor, self.name, body, review_session_id, expected=expected)
            if not any(row[0] == key for row in lib.pending(scope, actor)):
                return None
            report = flow.evaluate(key, self.checks)
            if report.failed or not report.improved:
                lib.decide(scope, actor, key, accept=False)
                return None
            lib._check(scope, actor, "activate")
            return lib.decide(scope, actor, key, accept=True)
        return receive
