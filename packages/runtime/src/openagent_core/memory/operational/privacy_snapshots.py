"""Canonical SQLite snapshot admission; protected cohorts need a managed sink."""
import json
from contextlib import asynccontextmanager
from pathlib import Path


from openagent_core.content_privacy import PrivacyFence


def guard_snapshot_transaction(connection):
    """Called inside the snapshot's stable read transaction, never product SQL."""
    if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='privacy_revisions'").fetchone():
        if connection.execute("SELECT 1 FROM privacy_revisions WHERE origins!='[]' LIMIT 1").fetchone():
            raise PrivacyFence('Protected state snapshots require a managed provenance and erasure adapter')


def managed_history(connection, session_id):
    """Untracked copies cannot participate in selective, path-based erasure."""
    tables = {r[0] for r in connection.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN "
        "('engine_privacy_nodes','journal_privacy_nodes','runtime_privacy_origins','session_runs')"
    )}
    for table in ("engine_privacy_nodes", "journal_privacy_nodes"):
        if table in tables and connection.execute(
                f"SELECT 1 FROM {table} WHERE session=? LIMIT 1", (session_id,)).fetchone():
            return True
    if {"runtime_privacy_origins", "session_runs"} <= tables:
        return bool(connection.execute(
            "SELECT 1 FROM session_runs r JOIN runtime_privacy_origins o ON o.run_id=r.id "
            "WHERE r.session_id=? AND o.origins!='[]' LIMIT 1", (session_id,)).fetchone())
    return False


def withheld_replies(connection, tenant_id, session_id, run_ids):
    """A redacted terminal frame no longer necessarily carries its kind."""
    if not run_ids:
        return set()
    keys = (tenant_id, session_id, json.dumps(run_ids))
    rows = connection.execute(
        """SELECT run_id FROM domain_events
           WHERE tenant_id=? AND session_id=? AND run_id IN (SELECT value FROM json_each(?))
             AND event_type IN ('run.stream','run.delta','run.status')
             AND (sensitivity<>'normal' OR json_extract(metadata_json,'$.privacy_redacted')=1)
           UNION SELECT run_id FROM session_messages
           WHERE tenant_id=? AND session_id=? AND run_id IN (SELECT value FROM json_each(?))
             AND role='assistant' AND json_extract(raw_envelope_json,'$.privacy_redacted')=1""",
        (*keys, *keys),
    )
    return {r[0] for r in rows}


def erasure_mark(connection):
    """A number that grows with every erased artifact, without scanning content."""
    if not connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='runtime_privacy_erased'").fetchone():
        return 0
    return connection.execute("SELECT coalesce(max(rowid),0) FROM runtime_privacy_erased").fetchone()[0]


def visible_provider_runs(session, runs):
    """Exclude untracked witnesses and masked replies without changing storage."""
    withheld = getattr(session, "_withheld_replies", None)
    if not withheld and not getattr(session, "_managed_history", False):
        return runs
    return [r for r in runs if not untracked_recovery(r) and (not withheld or r.run_id not in withheld)]


def untracked_recovery(run):
    meta = run.get("metadata") if isinstance(run, dict) else getattr(run, "metadata", None)
    return isinstance(meta, dict) and bool(meta.get("continuity_recovery"))


def guard_unscoped_history_transaction(connection, session_id, serialized=None):
    """Unscoped legacy writers cannot silently bypass an opted-in cohort."""
    tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    protected = 'engine_privacy_nodes' in tables and connection.execute(
        'SELECT 1 FROM engine_privacy_nodes WHERE session=? LIMIT 1', (session_id,)).fetchone()
    if not protected and serialized and 'runtime_privacy_origins' in tables:
        for run in serialized.get('runs') or ():
            if isinstance(run, dict) and connection.execute(
                    "SELECT 1 FROM runtime_privacy_origins WHERE run_id=? AND origins!='[]' LIMIT 1",
                    (run.get('run_id'),)).fetchone():
                protected = True
                break
    if protected:
        raise PrivacyFence('Protected history writes require an admitted canonical privacy writer')


@asynccontextmanager
async def checked_snapshot_source(path):
    """Pin the checked source snapshot before any destination/copy is created."""
    import aiosqlite
    async with aiosqlite.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True) as source:
        await source.execute('BEGIN')
        try:
            exists=await (await source.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='privacy_revisions'")).fetchone()
            if exists and await (await source.execute("SELECT 1 FROM privacy_revisions WHERE origins!='[]' LIMIT 1")).fetchone():
                raise PrivacyFence('Protected state snapshots require a managed provenance and erasure adapter')
            yield source
        finally:
            await source.rollback()
