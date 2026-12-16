"""Retention follows exact legacy revisions while live writers keep priority."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import time

from openagent_core.core import session_retention as sr
from openagent_core.memory.db import SCHEMA_SQL
from openagent_core.memory.operational.schema import operational_schema_sql


def database(tmp_path, n=1):
    path = tmp_path / "history.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA_SQL)
        db.executescript(operational_schema_sql())
        triggers = Path(sr.__file__).parents[1] / "memory/operational/sql/legacy_session_change_triggers.sql"
        db.executescript(triggers.read_text())
        now = int(time.time())
        db.executemany("INSERT INTO sessions(session_id, created_at, updated_at, runs) VALUES (?,?,?,?)",
                       [(str(i), now, now, '["a", "b"]') for i in range(n)])
        db.commit()
    return str(path)


def test_recheck_only_modified_transcripts_even_when_timestamp_and_size_match(tmp_path, monkeypatch):
    path = database(tmp_path, 263)
    seen = []
    trim = sr._trimmed_runs

    def record(raw, *args):
        seen.append(raw)
        return trim(raw, *args)

    monkeypatch.setattr(sr, "_trimmed_runs", record)
    assert sr.prune(path, 30, 3, 1) == (0, 0)
    assert len(seen) == 263
    seen.clear()
    assert sr.prune(path, 30, 3, 1) == (0, 0)
    assert not seen
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE sessions SET runs=? WHERE session_id='5'", ('["c", "d"]',))
        db.execute("DELETE FROM sessions WHERE session_id='4'")
        db.execute("UPDATE sessions SET updated_at=1 WHERE session_id='6'")
    assert sr.prune(path, 30, 3, 1) == (1, 0)
    assert seen == ['["c", "d"]']
    assert sr.prune(path, 30, 1, 1) == (0, 261)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT runs FROM sessions WHERE session_id='5'").fetchone() == ('["d"]',)
        assert db.execute("SELECT count(*) FROM retention_transcript_checks WHERE session_id IN ('4','6')").fetchone() == (0,)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def test_new_activity_cannot_be_overwritten_or_marked_checked(tmp_path, monkeypatch):
    path = database(tmp_path, 2)
    original = sr._trimmed_runs
    updated = False

    def race(raw, *args):
        nonlocal updated
        if not updated:
            with closing(sqlite3.connect(path)) as other, other:
                other.execute("UPDATE sessions SET runs=? WHERE session_id='0'", ('["a","b","new"]',))
                other.execute("INSERT INTO task_runs(session_id, status) VALUES ('1', 'running')")
            updated = True
        return original(raw, *args)

    with closing(sqlite3.connect(path)) as db:
        db.executescript("DROP TABLE IF EXISTS task_runs; CREATE TABLE task_runs(session_id TEXT, status TEXT);")
    monkeypatch.setattr(sr, "_trimmed_runs", race)
    assert sr.prune(path, 30, 1, 1) == (0, 0)
    with closing(sqlite3.connect(path)) as db, db:
        assert dict(db.execute("SELECT session_id, runs FROM sessions")) == {"0": '["a","b","new"]', "1": '["a", "b"]'}
        db.execute("UPDATE task_runs SET status='success'")
    assert sr.prune(path, 30, 1, 1) == (0, 2)
    with closing(sqlite3.connect(path)) as db:
        assert dict(db.execute("SELECT session_id, runs FROM sessions")) == {"0": '["new"]', "1": '["b"]'}


def test_missing_journal_bridge_never_skips_a_transcript(tmp_path):
    path = database(tmp_path)
    sr.prune(path, 30, 2, 1)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DROP TRIGGER trg_legacy_sessions_update_journal")
        db.execute("UPDATE sessions SET runs=?", ('["1","2","3"]',))
    assert sr.prune(path, 30, 2, 1) == (0, 1)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT runs FROM sessions").fetchone() == ('["2", "3"]',)


def test_exact_legacy_json_threshold_and_newest_run():
    runs = ["a", {"t": "café"}, ["尾"]]
    raw = json.dumps(runs, ensure_ascii=False)
    limit = len(json.dumps(runs[1:]))
    assert sr._trimmed_runs(raw, False, 1, 10, limit) == json.dumps(runs[1:])
    assert sr._trimmed_runs(raw, False, 1, 10, limit - 1) == json.dumps(runs[-1:])
    assert sr._trimmed_runs(raw, False, len(raw), 1, 0) is None
    assert sr._trimmed_runs('["one"]', True, 1, 1, 0) is None
    assert sr._trimmed_runs("bad json", False, 1, 1, 0) is None


def test_empty_tombstones_do_not_take_writer_lock():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE sessions(session_id TEXT PRIMARY KEY);
            CREATE TABLE sessions_v2(id TEXT PRIMARY KEY, deleted_at_ms INTEGER);
            CREATE TABLE session_messages(session_id TEXT);
            INSERT INTO sessions_v2 VALUES ('a', 1), ('b', 1), ('c', 1);
            INSERT INTO session_messages VALUES ('a'), ('b'), ('c');
        """)
        assert sr.prune_deleted_payloads(db, batch_size=1) == {"session_messages": 3}
        queries = []
        db.set_trace_callback(queries.append)
        assert sr.prune_deleted_payloads(db, batch_size=1) == {"session_messages": 0}
        assert not any(sql.startswith(("BEGIN", "DELETE")) for sql in queries)


def test_reinstalled_journal_bridge_invalidates_pre_repair_revisions(tmp_path):
    path = database(tmp_path)
    sr.prune(path, 30, 2, 1)
    with closing(sqlite3.connect(path)) as db, db:
        trigger = db.execute("SELECT sql FROM sqlite_master WHERE name='trg_legacy_sessions_update_journal'").fetchone()[0]
        db.execute("DROP TRIGGER trg_legacy_sessions_update_journal")
        db.execute("UPDATE sessions SET runs=?", ('["1","2","3"]',))
        db.execute(trigger)
    assert sr.prune(path, 30, 2, 1) == (0, 1)


def test_bulk_inactivity_is_null_safe():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE task_runs(session_id TEXT, status TEXT);
            INSERT INTO task_runs VALUES (NULL, 'queued'), ('live', 'running'), ('done', 'success');
        """)
        for bulk in (False, True):
            check = sr.inactive_session_predicate(db, "?", bulk=bulk)
            assert db.execute("SELECT " + check, ("done",)).fetchone() == (1,)
            assert db.execute("SELECT " + check, ("live",)).fetchone() == (0,)
