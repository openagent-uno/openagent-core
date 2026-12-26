"""Host-authorized procedure history. No agent tool can approve a proposal.

Supply a private SQLite connection dedicated to this library. Bind the scope
and actor from the authenticated host, never from a model response.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import sqlite3
import time
from typing import Callable


class ReviewLibrary:
    """One host-owned repository. Share approved procedures only inside a grant."""

    def __init__(self, connection: sqlite3.Connection, authorize: Callable[[str, str, str], bool]):
        self.db = connection
        self.authorize = authorize
        if connection.in_transaction:
            raise ValueError("Provide a dedicated connection outside a transaction")
        connection.executescript("""
        CREATE TABLE IF NOT EXISTS review_drafts(
          scope TEXT, id TEXT, name TEXT, parent INTEGER, body TEXT, source TEXT,
          state TEXT, author TEXT, created REAL, reviewer TEXT, decided REAL, PRIMARY KEY(scope,id));
        CREATE TABLE IF NOT EXISTS review_versions(
          scope TEXT, name TEXT, version INTEGER, body TEXT, proposal TEXT,
          restored INTEGER, actor TEXT, created REAL, PRIMARY KEY(scope,name,version));
        CREATE TABLE IF NOT EXISTS review_uses(
          scope TEXT, ref TEXT, name TEXT, version INTEGER, actor TEXT, created REAL, PRIMARY KEY(scope,ref));
        CREATE INDEX IF NOT EXISTS review_uses_version ON review_uses(scope,name,version,created);
        CREATE TABLE IF NOT EXISTS review_outcomes(
          scope TEXT, event TEXT, name TEXT, version INTEGER, outcome TEXT,
          actor TEXT, created REAL, PRIMARY KEY(scope,event));
        CREATE INDEX IF NOT EXISTS review_outcomes_version ON review_outcomes(scope,name,version);
        """)

    def _check(self, scope, actor, action):
        if not (isinstance(scope, str) and scope.strip() and isinstance(actor, str) and actor.strip()
                and self.authorize(scope, actor, action) is True):
            raise PermissionError("Procedure operation denied")

    @contextmanager
    def _write(self, scope, actor, action):
        self._check(scope, actor, action)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _head(self, scope, name):
        return self.db.execute("SELECT coalesce(max(version),0) FROM review_versions WHERE scope=? AND name=?",
                               (scope, name)).fetchone()[0]

    def submit(self, scope, actor, name, body, source, *, expected):
        """Stage a candidate based on an explicitly observed head. A retry is idempotent."""
        if not all(isinstance(s, str) and s.strip() and len(s) <= size
                   for s, size in ((name, 160), (body, 32000), (source, 512))):
            raise ValueError("Invalid proposal")
        if type(expected) is not int or expected < 0:
            raise ValueError("Invalid base version")
        key = hashlib.sha256(repr((scope, name, body, source, expected)).encode()).hexdigest()
        with self._write(scope, actor, "propose"):
            if self.db.execute("SELECT 1 FROM review_drafts WHERE scope=? AND id=?", (scope, key)).fetchone():
                return key
            if self._head(scope, name) != expected:
                raise ValueError("Stale proposal")
            self.db.execute("INSERT INTO review_drafts VALUES(?,?,?,?,?,?,'pending',?,?,NULL,NULL)",
                            (scope, key, name, expected, body, source, actor, time.time()))
        return key

    def pending(self, scope, actor):
        self._check(scope, actor, "review")
        return self.db.execute("SELECT id,name,parent,body,source FROM review_drafts AS d "
                               "WHERE scope=? AND state='pending' "
                               "AND parent=(SELECT coalesce(max(version),0) FROM review_versions AS v "
                               "WHERE v.scope=d.scope AND v.name=d.name) ORDER BY created,id", (scope,)).fetchall()

    def decide(self, scope, actor, key, *, accept: bool):
        if type(accept) is not bool:
            raise ValueError("Explicit decision required")
        with self._write(scope, actor, "review"):
            row = self.db.execute("SELECT name,parent,body FROM review_drafts WHERE scope=? AND id=? "
                                  "AND state='pending'", (scope, key)).fetchone()
            if not row:
                raise ValueError("Unknown or already decided proposal")
            name, parent, body = row
            if accept:
                if self._head(scope, name) != parent:
                    raise ValueError("Stale proposal")
                self.db.execute("INSERT INTO review_versions VALUES(?,?,?,?,?,NULL,?,?)",
                                (scope, name, parent+1, body, key, actor, time.time()))
            self.db.execute("UPDATE review_drafts SET state=?,reviewer=?,decided=? WHERE scope=? AND id=?",
                            ("accepted" if accept else "rejected", actor, time.time(), scope, key))
            return parent+1 if accept else None

    def read(self, scope, actor, name, version=None):
        self._check(scope, actor, "read")
        return self.db.execute("SELECT version,body FROM review_versions WHERE scope=? AND name=? AND version=?",
                               (scope, name, self._head(scope, name) if version is None else version)).fetchone()

    def restore(self, scope, actor, name, version, *, expected):
        with self._write(scope, actor, "restore"):
            if self._head(scope, name) != expected:
                raise ValueError("Stale rollback")
            row = self.read(scope, actor, name, version)
            if not row or version is None or version >= expected:
                raise ValueError("Unknown prior version")
            self.db.execute("INSERT INTO review_versions VALUES(?,?,?,?,NULL,?,?,?)",
                            (scope, name, expected+1, row[1], version, actor, time.time()))
            return expected+1

    def feedback(self, scope, actor, name, version, event, outcome):
        if outcome not in ("verified", "corrected", "reopened", "failed") or not isinstance(event, str) or not event.strip():
            raise ValueError("Invalid evidence")
        with self._write(scope, actor, "feedback"):
            if type(version) is not int or not self.read(scope, actor, name, version):
                raise ValueError("Unknown version")
            prior = self.db.execute("SELECT name,version,outcome FROM review_outcomes WHERE scope=? AND event=?",
                                    (scope, event)).fetchone()
            if prior:
                if tuple(prior) != (name, version, outcome):
                    raise ValueError("Conflicting outcome")
                return False
            self.db.execute("INSERT INTO review_outcomes VALUES(?,?,?,?,?,?,?)",
                            (scope, event, name, version, outcome, actor, time.time()))
            return True

    def outcomes(self, scope, actor, name, version):
        self._check(scope, actor, "review")
        return dict(self.db.execute("SELECT outcome,count(*) FROM review_outcomes "
                                    "WHERE scope=? AND name=? AND version=? GROUP BY outcome", (scope, name, version)))
