"""Checksummed additive migration for normalized ordered message parts."""

from __future__ import annotations

import hashlib
import os
import time
from importlib.resources import files
from typing import Any


MIGRATION_ID = "message-parts-v1"
MIGRATION_DESCRIPTION = "add canonical ordered text, attachment, and Custom View message parts"
REQUIRED_TABLE = "session_message_parts"
_REPLACEMENT_TABLE = "session_message_parts_reconcile"
_VIEW_REVISIONS = "ui_view_revisions"
_VIEW_FOREIGN_KEY = (
    "    FOREIGN KEY (ui_view_id, ui_revision)\n"
    "        REFERENCES ui_view_revisions(view_id, revision) ON DELETE RESTRICT,\n"
)
_PART_COLUMNS = (
    "id, tenant_id, session_id, message_id, ordinal, kind, text_content, "
    "artifact_link_id, ui_view_id, ui_revision, created_at_ms"
)


class MessagePartsMigrationError(RuntimeError):
    pass


def migration_sql() -> str:
    return files("openagent_core.memory.operational.sql").joinpath("message_parts_v1.sql").read_text(
        encoding="utf-8"
    )


def migration_checksum() -> str:
    return hashlib.sha256(migration_sql().encode("utf-8")).hexdigest()


async def _view_catalog_binding(conn: Any) -> tuple[bool, bool]:
    catalog = await (
        await conn.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?",
            (_VIEW_REVISIONS,),
        )
    ).fetchone()
    foreign_keys = await (
        await conn.execute(f"PRAGMA foreign_key_list({REQUIRED_TABLE})")
    ).fetchall()
    return catalog is not None, any(row[2] == _VIEW_REVISIONS for row in foreign_keys)


def _replacement_schema(*, bind_views: bool) -> tuple[str, list[str]]:
    # Use the owned v1 DDL as the base for both forms without changing its
    # shipped bytes/checksum. Only the optional catalog relationship varies.
    marker = f"CREATE TABLE IF NOT EXISTS {REQUIRED_TABLE} ("
    _, found, body = migration_sql().partition(marker)
    definition, end, remainder = body.partition(") STRICT;")
    if not found or not end or _VIEW_FOREIGN_KEY not in definition:
        raise MessagePartsMigrationError("message-parts-v1 definition could not be reconciled")
    if not bind_views:
        definition = definition.replace(_VIEW_FOREIGN_KEY, "", 1)
    indexes = [
        statement.strip()
        for statement in remainder.split(";")
        if statement.lstrip().startswith("CREATE INDEX ")
    ]
    return f"CREATE TABLE {_REPLACEMENT_TABLE} ({definition}) STRICT", indexes


async def _align_view_catalog(conn: Any) -> bool:
    """Reconcile the foreign key with the installed optional catalog.

    A SQLite cascade checks all child-table foreign keys, even when no
    message part refers to a view. Without a parent table, stale-message
    deletion can therefore stop otherwise unrelated transcript projection.
    """
    catalog, bound = await _view_catalog_binding(conn)
    if catalog == bound:
        await _verify(conn)
        return False

    await conn.execute("BEGIN IMMEDIATE")
    try:
        # Another connection may have completed this swap while we waited
        # for the writer lock, including a host installing the catalog.
        catalog, bound = await _view_catalog_binding(conn)
        if catalog != bound:
            table, indexes = _replacement_schema(bind_views=catalog)
            await conn.execute(table)
            await conn.execute(
                f"INSERT INTO {_REPLACEMENT_TABLE} ({_PART_COLUMNS}) "
                f"SELECT {_PART_COLUMNS} FROM {REQUIRED_TABLE}"
            )
            await conn.execute(f"DROP TABLE {REQUIRED_TABLE}")
            await conn.execute(f"ALTER TABLE {_REPLACEMENT_TABLE} RENAME TO {REQUIRED_TABLE}")
            for statement in indexes:
                await conn.execute(statement)
        await _verify(conn)
        await conn.commit()
        return catalog != bound
    except BaseException:
        await conn.rollback()
        raise


async def _verify(conn: Any) -> None:
    row = await (
        await conn.execute(
            "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?",
            (REQUIRED_TABLE,),
        )
    ).fetchone()
    if row is None:
        raise MessagePartsMigrationError("message-parts-v1 is missing its table")
    # Scoped to this migration's own table. See the same note in
    # `src/custom_views/migration.py`: the unscoped form checks the WHOLE
    # database, so one dangling `task_runs` row left by a deleted scheduled
    # task failed this migration, and because the check runs inside
    # `db.connect()` the agent stopped booting entirely.
    foreign_keys = await (
        await conn.execute(f"PRAGMA foreign_key_check({REQUIRED_TABLE})")
    ).fetchall()
    if foreign_keys:
        raise MessagePartsMigrationError(
            f"message-parts-v1 foreign key verification failed on {REQUIRED_TABLE}"
        )


async def ensure_message_parts_storage(conn: Any, *, app_version: str) -> bool:
    """Install or verify message parts and reconcile the optional view catalog."""

    # Keep the shipped v1 migration byte-identical. Each card augments a text
    # fallback so a previous reader still sees a useful message after rollback.
    # Bind to the message, since optional dashboard installation may rebuild
    # session_message_parts while preserving its primary keys.
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS session_response_blocks (
            part_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            message_id TEXT NOT NULL,
            block_json TEXT NOT NULL CHECK(length(CAST(block_json AS BLOB)) <= 32768),
            FOREIGN KEY (message_id, session_id)
                REFERENCES session_messages(id, session_id) ON DELETE CASCADE
        ) STRICT
    """)
    await conn.execute("CREATE INDEX IF NOT EXISTS idx_response_blocks_message "
                       "ON session_response_blocks(message_id)")
    checksum = migration_checksum()
    existing = await (
        await conn.execute(
            "SELECT checksum, status FROM schema_migrations WHERE migration_id=?",
            (MIGRATION_ID,),
        )
    ).fetchone()
    if existing is not None and str(existing[0]) != checksum:
        raise MessagePartsMigrationError(
            "message-parts-v1 checksum differs from the migration ledger"
        )
    if existing is not None and str(existing[1]) == "complete":
        return await _align_view_catalog(conn)

    now_ms = int(time.time() * 1000)
    runner_id = f"pid:{os.getpid()}"
    if existing is None:
        await conn.execute(
            "INSERT INTO schema_migrations "
            "(migration_id, checksum, description, status, started_at_ms, completed_at_ms, "
            "app_version, runner_id, error_class, created_at_ms, updated_at_ms) "
            "VALUES (?, ?, ?, 'running', ?, NULL, ?, ?, NULL, ?, ?)",
            (
                MIGRATION_ID,
                checksum,
                MIGRATION_DESCRIPTION,
                now_ms,
                app_version,
                runner_id,
                now_ms,
                now_ms,
            ),
        )
    else:
        # Clamp every stamp against the one already on the row. The ledger
        # CHECKs require completed_at_ms >= started_at_ms and updated_at_ms >=
        # created_at_ms, and a host clock can step backwards between the two
        # writes: without this, one NTP correction wedges the migration until
        # real time catches up, the failure bookkeeping included.
        await conn.execute(
            "UPDATE schema_migrations SET status='running', "
            "started_at_ms=COALESCE(started_at_ms, ?), completed_at_ms=NULL, "
            "app_version=?, runner_id=?, error_class=NULL, updated_at_ms=MAX(?, created_at_ms) "
            "WHERE migration_id=? AND status<>'complete'",
            (now_ms, app_version, runner_id, now_ms, MIGRATION_ID),
        )
    await conn.commit()
    try:
        await conn.executescript(migration_sql())
        await _align_view_catalog(conn)
        done_ms = int(time.time() * 1000)
        await conn.execute(
            "UPDATE schema_migrations SET status='complete', completed_at_ms=MAX(?, started_at_ms), "
            "error_class=NULL, updated_at_ms=MAX(?, created_at_ms) WHERE migration_id=? AND status<>'complete'",
            (done_ms, done_ms, MIGRATION_ID),
        )
        await conn.commit()
        return True
    except Exception as exc:
        await conn.rollback()
        failed_ms = int(time.time() * 1000)
        try:
            await conn.execute(
                "UPDATE schema_migrations SET status='failed', completed_at_ms=MAX(?, started_at_ms), "
                "error_class=?, updated_at_ms=MAX(?, created_at_ms) WHERE migration_id=? AND status<>'complete'",
                (failed_ms, type(exc).__name__[:200], failed_ms, MIGRATION_ID),
            )
            await conn.commit()
        except Exception:
            await conn.rollback()
        raise


__all__ = [
    "MIGRATION_ID",
    "MessagePartsMigrationError",
    "ensure_message_parts_storage",
    "migration_checksum",
    "migration_sql",
]
