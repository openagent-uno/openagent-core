"""Opt-in local history for host-registered filesystem and editor providers."""

from __future__ import annotations

import asyncio
import hashlib
import os
import sqlite3
import stat
import tempfile
import uuid
from pathlib import Path

from openagent_tool_protocol.types import HostError

from ._sqlite import transaction

_OPERATIONS = {
    ("filesystem", "write_file"): "path",
    ("filesystem", "edit_file"): "path",
    ("editor", "edit"): "file_path",
    ("editor", "apply_patch"): "file_path",
}


class FileHistory:
    """The host explicitly chooses a workspace, retention and eligible files."""

    def __init__(self, root: Path, *, include, keep=32, max_bytes=2 * 1024 * 1024):
        self.root = Path(root).resolve(strict=True)
        if not self.root.is_dir() or not callable(include) or keep < 1 or max_bytes < 1:
            raise ValueError("Invalid history configuration")
        self.include = include
        self.keep = keep
        self.max_bytes = max_bytes
        self.lock = asyncio.Lock()

    def _target(self, provider, raw):
        if not isinstance(raw, str) or not raw or not hasattr(provider, "cwd"):
            raise HostError("history_path", "Expected a local provider path")
        path = Path(raw).expanduser()
        if not path.is_absolute():
            path = Path(provider.cwd) / path
        if path.resolve() != path or not path.is_relative_to(self.root):
            raise HostError(
                "history_path", "Expected a regular path inside the protected workspace"
            )
        roots = getattr(provider, "allowed_roots", None)
        if roots is not None and not any(path.is_relative_to(r) for r in roots):
            raise HostError("history_path", "Provider no longer grants this path")
        relative = path.relative_to(self.root)
        if any(part.startswith(".") for part in relative.parts) or not self.include(
            relative
        ):
            raise HostError("history_path", "Path not enrolled in file history")
        return path

    def _read(self, path):
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None, None
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_size > self.max_bytes
        ):
            raise HostError(
                "history_limit", "Expected a bounded, single-link regular file"
            )
        with path.open("rb") as handle:
            opened = os.fstat(handle.fileno())
            if not os.path.samestat(info, opened):
                raise HostError("history_conflict", "File changed during capture")
            data = handle.read(self.max_bytes + 1)
        if len(data) > self.max_bytes:
            raise HostError("history_limit", "File exceeds checkpoint limit")
        return data, stat.S_IMODE(info.st_mode)

    def _database(self, host):
        name = host.paths.internal / "file-history.sqlite"
        if name.resolve().is_relative_to(self.root):
            raise HostError("history_path", "History must live outside the workspace")
        host.paths.ensure()
        return name

    def _capture(self, host, provider, principal, server, tool, args):
        path = self._target(provider, args.get(_OPERATIONS[server, tool]))
        if tool == "write_file":
            content = args.get("content")
            if not isinstance(content, str) or len(content.encode()) > self.max_bytes:
                raise HostError("history_limit", "Write exceeds checkpoint limit")
        data, _ = self._read(path)
        key = uuid.uuid4().hex
        with transaction(self._database(host)) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS checkpoints(
                key TEXT PRIMARY KEY, principal TEXT NOT NULL, server TEXT NOT NULL,
                path TEXT NOT NULL, original BLOB, after_hash TEXT)""")
            db.execute(
                "INSERT INTO checkpoints VALUES(?,?,?,?,?,NULL)",
                (key, principal, server, str(path), data),
            )
            db.execute(
                "DELETE FROM checkpoints WHERE after_hash IS NULL AND rowid NOT IN "
                "(SELECT rowid FROM checkpoints WHERE after_hash IS NULL ORDER BY rowid DESC LIMIT 1)"
            )
        return key, path, data

    def _finish(self, host, key, path, before, expected):
        after, _ = self._read(path)
        if after is None or after == before:
            self._discard(host, key)
            return False
        if expected is not None and after != expected:
            raise HostError("history_conflict", "File changed before sealing")
        with transaction(self._database(host)) as db:
            updated = db.execute(
                "UPDATE checkpoints SET after_hash=? WHERE key=?",
                (hashlib.sha256(after).hexdigest(), key),
            )
            if updated.rowcount != 1:
                raise HostError("history_conflict", "Checkpoint superseded")
            db.execute(
                "DELETE FROM checkpoints WHERE after_hash IS NOT NULL AND rowid NOT IN "
                "(SELECT rowid FROM checkpoints WHERE after_hash IS NOT NULL ORDER BY rowid DESC LIMIT ?)",
                (self.keep,),
            )
        return True

    def _discard(self, host, key):
        with transaction(self._database(host)) as db:
            db.execute("DELETE FROM checkpoints WHERE key=?", (key,))

    async def dispatch(self, host, provider, principal, server, tool, args):
        if (server, tool) not in _OPERATIONS or (
            tool == "edit_file" and args.get("dryRun")
        ):
            return await provider.call(tool, args)
        async with self.lock:
            key, path, before = await asyncio.to_thread(
                self._capture, host, provider, principal, server, tool, args
            )
            if not host.consent().enabled:
                await asyncio.to_thread(self._discard, host, key)
                raise HostError(
                    "consent_required", "Local tools were disabled before dispatch"
                )
            # A provider may fail after touching disk. Its unsealed snapshot is
            # never eligible for restore and expires at the next capture.
            result = await provider.call(tool, args)
            if result.is_error:
                return result
            try:
                expected = (
                    args["content"].replace("\n", os.linesep).encode()
                    if tool == "write_file"
                    else None
                )
                if await asyncio.to_thread(
                    self._finish, host, key, path, before, expected
                ):
                    result.meta["openagent/checkpoint"] = key
            except (HostError, OSError, sqlite3.Error):
                # Never report a completed write as retryable when sealing its receipt failed.
                result.meta["openagent/checkpoint_unavailable"] = True
            return result

    def _access(self, host, principal, key, restore):
        if host.file_history is not self or not host.consent().enabled:
            raise HostError("consent_required", "File history unavailable")
        with transaction(self._database(host)) as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='checkpoints'"
            ).fetchone():
                raise HostError("history_missing", "Checkpoint unavailable")
            row = db.execute(
                "SELECT * FROM checkpoints WHERE key=? AND principal=? AND after_hash IS NOT NULL",
                (key, principal),
            ).fetchone()
            if row is None or row["server"] not in host._registered_names:
                raise HostError("history_missing", "Checkpoint unavailable")
            provider = host._servers[row["server"]]
            path = self._target(provider, row["path"])
            current, mode = self._read(path)
            if (
                current is None
                or hashlib.sha256(current).hexdigest() != row["after_hash"]
            ):
                raise HostError(
                    "history_conflict", "File has changed since this operation"
                )
            if not restore:
                return path.relative_to(self.root), row["original"], current
            tmp = None
            try:
                if row["original"] is not None:
                    with tempfile.NamedTemporaryFile(
                        dir=path.parent, delete=False
                    ) as out:
                        tmp = Path(out.name)
                        out.write(row["original"])
                        out.flush()
                        os.fsync(out.fileno())
                    os.chmod(tmp, mode & 0o777)
                self._target(provider, str(path))
                if not host.consent().enabled or self._read(path) != (current, mode):
                    raise HostError(
                        "history_conflict", "File or consent changed during restore"
                    )
                if tmp is None:
                    path.unlink()
                else:
                    os.replace(tmp, path)
                db.execute("DELETE FROM checkpoints WHERE key=?", (key,))
            finally:
                if tmp is not None:
                    tmp.unlink(missing_ok=True)

    async def preview(self, host, principal, key):
        """Trusted UI operation. Never publish original bytes to the model."""
        async with self.lock:
            return await asyncio.to_thread(
                self._access, host, host._normalize_principal(principal), key, False
            )

    async def restore(self, host, principal, key):
        """Trusted local operator only. Revalidate consent, ownership, path and post-image."""
        owner = host._normalize_principal(principal)
        call_id = uuid.uuid4().hex
        async with host._admission_lock, self.lock:
            await host.lease.enter(owner, call_id, "history.restore")
            try:
                work = asyncio.create_task(
                    asyncio.to_thread(self._access, host, owner, key, True)
                )
                try:
                    await asyncio.shield(work)
                except asyncio.CancelledError:
                    await work
                    raise
            finally:
                await host.lease.leave(owner, call_id)
