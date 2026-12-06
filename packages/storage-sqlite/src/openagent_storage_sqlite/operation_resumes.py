"""Atomic, immutable recovery requests for failed durable segments."""
import json
import math
from uuid import NAMESPACE_URL, uuid5

from openagent_core.contracts import IdempotencyConflict


FIELDS = ("origin_run_id", "source_run_id", "idempotency_key", "fingerprint",
          "next_run_id", "segment", "state", "created_at")


def initialize(db):
    db.execute("""CREATE TABLE IF NOT EXISTS durable_operation_resumes (
        origin_run_id TEXT NOT NULL REFERENCES durable_operations(origin_run_id) ON DELETE CASCADE,
        source_run_id TEXT NOT NULL REFERENCES session_runs(id) ON DELETE CASCADE,
        idempotency_key TEXT NOT NULL, fingerprint TEXT NOT NULL,
        next_run_id TEXT NOT NULL, segment INTEGER NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('pending','admitted')), created_at REAL NOT NULL,
        PRIMARY KEY(origin_run_id,idempotency_key), UNIQUE(origin_run_id,source_run_id),
        UNIQUE(next_run_id))""")


def snapshot(row):
    return {key: row[key] for key in FIELDS} if row is not None else None


def operation_resume(store, origin_run_id, key):
    row = store.connection.execute("""SELECT * FROM durable_operation_resumes
        WHERE origin_run_id=? AND idempotency_key=?""", (origin_run_id, key)).fetchone()
    if row is not None:
        store._require_run_not_quarantined(origin_run_id)
        store._require_run_not_quarantined(row["source_run_id"])
    return snapshot(row)


def pending(db, origin_run_id, source_run_id):
    return db.execute("""SELECT t.* FROM durable_operation_resumes t
        JOIN durable_operations d ON d.origin_run_id=t.origin_run_id
        JOIN session_runs r ON r.id=t.source_run_id
        WHERE t.origin_run_id=? AND t.source_run_id=? AND t.state='pending'
        AND d.state='active' AND d.current_run_id=t.source_run_id AND d.segment=t.segment-1
        AND r.status='failed' AND coalesce(json_extract(r.metadata_json,'$.cancel_requested'),0)=0""",
        (origin_run_id, source_run_id)).fetchone()


def pending_operation_resume(store, origin_run_id, source_run_id):
    row = pending(store.connection, origin_run_id, source_run_id)
    if row is not None:
        store._require_run_not_quarantined(origin_run_id)
        store._require_run_not_quarantined(source_run_id)
    return snapshot(row)


def request_operation_resume(store, origin_run_id, source_run_id, key, fingerprint, *, now):
    if (any(not isinstance(v, str) or not v for v in (origin_run_id, source_run_id, key, fingerprint))
            or isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now)):
        raise ValueError("Invalid operation recovery request")
    with store._transaction() as db:
        store._require_run_not_quarantined(origin_run_id)
        existing = db.execute("""SELECT * FROM durable_operation_resumes
            WHERE origin_run_id=? AND idempotency_key=?""", (origin_run_id, key)).fetchone()
        if existing is not None:
            if existing["fingerprint"] != fingerprint:
                raise IdempotencyConflict("Operation recovery request changed")
            store._require_run_not_quarantined(existing["source_run_id"])
            return snapshot(existing)
        store._require_run_not_quarantined(source_run_id)
        op = db.execute("SELECT * FROM durable_operations WHERE origin_run_id=?", (origin_run_id,)).fetchone()
        source = db.execute("SELECT * FROM session_runs WHERE id=?", (source_run_id,)).fetchone()
        metadata = json.loads(source["metadata_json"]) if source else {}
        descriptor = metadata.get("operation_continuation") or {}
        if (op is None or source is None or op["current_run_id"] != source_run_id
                or op["state"] not in {"failed", "active"} or source["status"] != "failed"
                or metadata.get("cancel_requested") or descriptor.get("origin_run_id") != origin_run_id
                or descriptor.get("segment") != op["segment"]
                or descriptor.get("expires_at", 0) <= now
                or op["segment"] + 1 >= descriptor.get("max_segments", 0)
                or db.execute("SELECT 1 FROM durable_operation_resumes WHERE origin_run_id=? AND source_run_id=?",
                              (origin_run_id, source_run_id)).fetchone()):
            raise IdempotencyConflict("Operation segment is not recoverable")
        if op["state"] != "active" and db.execute(
                "SELECT count(*) FROM durable_operations WHERE state='active'").fetchone()[0] >= 100:
            raise ValueError("Durable operation admission limit exceeded")
        segment = op["segment"] + 1
        next_run_id = str(uuid5(NAMESPACE_URL, f"openagent-operation:{origin_run_id}:{segment}"))
        db.execute("INSERT INTO durable_operation_resumes VALUES(?,?,?,?,?,?,?,?)",
                   (origin_run_id, source_run_id, key, fingerprint, next_run_id, segment, "pending", float(now)))
        db.execute("UPDATE durable_operations SET state='active' WHERE origin_run_id=?", (origin_run_id,))
        store._event(db, origin_run_id, "run.operation.resume_requested",
                     {"source_run_id": source_run_id, "next_run_id": next_run_id, "segment": segment})
        return snapshot(db.execute("""SELECT * FROM durable_operation_resumes
            WHERE origin_run_id=? AND idempotency_key=?""", (origin_run_id, key)).fetchone())


def matches(db, descriptor, next_run_id):
    ticket = pending(db, descriptor.origin_run_id, descriptor.previous_run_id)
    return bool(ticket is not None and ticket["next_run_id"] == next_run_id
                and ticket["segment"] == descriptor.segment)


def consume(db, descriptor, next_run_id):
    changed = db.execute("""UPDATE durable_operation_resumes SET state='admitted'
        WHERE origin_run_id=? AND source_run_id=? AND next_run_id=? AND segment=? AND state='pending'""",
        (descriptor.origin_run_id, descriptor.previous_run_id, next_run_id, descriptor.segment)).rowcount
    if changed != 1:
        raise IdempotencyConflict("Operation recovery request is no longer pending")
