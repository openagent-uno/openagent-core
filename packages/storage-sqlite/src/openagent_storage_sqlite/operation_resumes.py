"""Atomic immutable requests for failed and requirements-qualified segments."""
import json
import math
from uuid import NAMESPACE_URL, uuid5

from openagent_core.contracts import IdempotencyConflict
from openagent_core.operations import _digest
from openagent_core.operation_requirements import (
    REQUIREMENT_IDENTITY_FIELDS, REQUIREMENTS_EVENT, requirements_fingerprint, validate_requirements_proof,
)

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


def _source_proof(db, source, proof):
    metadata = json.loads(source["metadata_json"])
    context = metadata.get("execution_context", {})
    starts = db.execute("""SELECT metadata_json FROM domain_events
        WHERE run_id=? AND event_type='run.operation.started'""", (source["id"],)).fetchall()
    output = json.loads(source["output_json"]) if source["output_json"] is not None else None
    if (len(starts) != 1 or json.loads(starts[0][0]).get("input_digest") != proof["input_digest"]
            or _digest(output) != proof["source_output_digest"]
            or any(field not in context for field in REQUIREMENT_IDENTITY_FIELDS)
            or _digest({field: context[field] for field in REQUIREMENT_IDENTITY_FIELDS}) != proof["authority_digest"]):
        raise IdempotencyConflict("Requirements proof does not match its immutable source")


def _snapshot(db, row):
    if row is None:
        return None
    result = {key: row[key] for key in FIELDS}
    source = db.execute("SELECT * FROM session_runs WHERE id=?", (row["source_run_id"],)).fetchone()
    events = db.execute("""SELECT metadata_json FROM domain_events WHERE run_id=? AND event_type=?
        AND json_extract(metadata_json,'$.source_run_id')=?""",
        (row["origin_run_id"], REQUIREMENTS_EVENT, row["source_run_id"])).fetchall()
    if source is None:
        raise IdempotencyConflict("Operation recovery source is unavailable")
    if source["status"] != "success":
        if events:
            raise IdempotencyConflict("Requirements recovery source changed")
        return result
    if len(events) != 1:
        raise IdempotencyConflict("Requirements recovery evidence is unavailable")
    try:
        event = json.loads(events[0][0])
        proof = validate_requirements_proof(event["requirements"])
        expected = requirements_fingerprint(row["origin_run_id"], row["source_run_id"],
                                            row["idempotency_key"], proof)
        if (event.get("source_run_id") != row["source_run_id"]
                or event.get("next_run_id") != row["next_run_id"] or event.get("segment") != row["segment"]
                or event.get("fingerprint") != row["fingerprint"] or expected != row["fingerprint"]):
            raise ValueError("Unbound requirements evidence")
        _source_proof(db, source, proof)
    except (KeyError, TypeError, ValueError) as error:
        raise IdempotencyConflict("Requirements recovery evidence is corrupt") from error
    result["requirements"] = proof
    return result


def operation_resume(store, origin_run_id, key):
    row = store.connection.execute("""SELECT * FROM durable_operation_resumes
        WHERE origin_run_id=? AND idempotency_key=?""", (origin_run_id, key)).fetchone()
    if row is not None:
        store._require_run_not_quarantined(origin_run_id)
        store._require_run_not_quarantined(row["source_run_id"])
    return _snapshot(store.connection, row)


def operation_resume_for_source(store, origin_run_id, source_run_id):
    row = store.connection.execute("""SELECT * FROM durable_operation_resumes
        WHERE origin_run_id=? AND source_run_id=?""", (origin_run_id, source_run_id)).fetchone()
    if row is not None:
        store._require_run_not_quarantined(origin_run_id)
        store._require_run_not_quarantined(source_run_id)
    return _snapshot(store.connection, row)


def pending(db, origin_run_id, source_run_id):
    row = db.execute("""SELECT t.* FROM durable_operation_resumes t
        JOIN durable_operations d ON d.origin_run_id=t.origin_run_id
        JOIN session_runs r ON r.id=t.source_run_id
        WHERE t.origin_run_id=? AND t.source_run_id=? AND t.state='pending'
        AND d.state='active' AND d.current_run_id=t.source_run_id AND d.segment=t.segment-1
        AND r.status IN ('failed','success') AND coalesce(json_extract(r.metadata_json,'$.cancel_requested'),0)=0""",
        (origin_run_id, source_run_id)).fetchone()
    return _snapshot(db, row)


def pending_operation_resume(store, origin_run_id, source_run_id):
    row = pending(store.connection, origin_run_id, source_run_id)
    if row is not None:
        store._require_run_not_quarantined(origin_run_id)
        store._require_run_not_quarantined(source_run_id)
    return row


def request_operation_resume(store, origin_run_id, source_run_id, key, fingerprint, *, now, requirements=None):
    if (any(not isinstance(v, str) or not v for v in (origin_run_id, source_run_id, key, fingerprint))
            or isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now)):
        raise ValueError("Invalid operation recovery request")
    if requirements is not None:
        requirements = validate_requirements_proof(requirements)
        if requirements_fingerprint(origin_run_id, source_run_id, key, requirements) != fingerprint:
            raise IdempotencyConflict("Requirements recovery fingerprint changed")
    with store._transaction() as db:
        store._require_run_not_quarantined(origin_run_id)
        existing = db.execute("""SELECT * FROM durable_operation_resumes
            WHERE origin_run_id=? AND idempotency_key=?""", (origin_run_id, key)).fetchone()
        if existing is not None:
            if existing["fingerprint"] != fingerprint:
                raise IdempotencyConflict("Operation recovery request changed")
            store._require_run_not_quarantined(existing["source_run_id"])
            result = _snapshot(db, existing)
            if result.get("requirements") != requirements:
                raise IdempotencyConflict("Operation recovery type changed")
            return result
        store._require_run_not_quarantined(source_run_id)
        op = db.execute("SELECT * FROM durable_operations WHERE origin_run_id=?", (origin_run_id,)).fetchone()
        source = db.execute("SELECT * FROM session_runs WHERE id=?", (source_run_id,)).fetchone()
        origin = db.execute("SELECT * FROM session_runs WHERE id=?", (origin_run_id,)).fetchone()
        metadata = json.loads(source["metadata_json"]) if source else {}
        descriptor = metadata.get("operation_continuation") or {}
        allowed = {"failed", "active"} if requirements is None else {"success", "active"}
        status = "failed" if requirements is None else "success"
        if (op is None or source is None or origin is None or op["current_run_id"] != source_run_id
                or op["state"] not in allowed or source["status"] != status
                or source["tenant_id"] != origin["tenant_id"] or source["agent_id"] != origin["agent_id"]
                or metadata.get("cancel_requested") or descriptor.get("origin_run_id") != origin_run_id
                or descriptor.get("segment") != op["segment"]
                or descriptor.get("expires_at", 0) <= now
                or op["segment"] + 1 >= descriptor.get("max_segments", 0)
                or db.execute("SELECT 1 FROM durable_operation_resumes WHERE origin_run_id=? AND source_run_id=?",
                              (origin_run_id, source_run_id)).fetchone()):
            raise IdempotencyConflict("Operation segment is not recoverable")
        if requirements is not None:
            _source_proof(db, source, requirements)
        if op["state"] != "active" and db.execute(
                "SELECT count(*) FROM durable_operations WHERE state='active'").fetchone()[0] >= 100:
            raise ValueError("Durable operation admission limit exceeded")
        segment = op["segment"] + 1
        next_run_id = str(uuid5(NAMESPACE_URL, f"openagent-operation:{origin_run_id}:{segment}"))
        db.execute("INSERT INTO durable_operation_resumes VALUES(?,?,?,?,?,?,?,?)",
                   (origin_run_id, source_run_id, key, fingerprint, next_run_id, segment, "pending", float(now)))
        db.execute("UPDATE durable_operations SET state='active' WHERE origin_run_id=?", (origin_run_id,))
        payload = {"source_run_id": source_run_id, "next_run_id": next_run_id, "segment": segment}
        if requirements is not None:
            payload.update(fingerprint=fingerprint, requirements=requirements)
        store._event(db, origin_run_id, REQUIREMENTS_EVENT if requirements is not None else
                     "run.operation.resume_requested", payload)
        return _snapshot(db, db.execute("""SELECT * FROM durable_operation_resumes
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
