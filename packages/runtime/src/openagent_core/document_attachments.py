"""Private scratch space for host-generated files in a document-aware turn."""
from __future__ import annotations

import asyncio
import mimetypes
import os
from pathlib import Path
import stat
import shutil
import tempfile

from .memory.document_exposure import document_output_turn

_MAX_BYTES = 32 * 1024 * 1024


class OutputDirectoryRequired(ValueError):
    """A recoverable request for a newly generated file in this turn."""

    def __init__(self, directory):
        self.directory = str(directory)
        super().__init__("Use filename and text for text documents. For a binary, generate a new "
                         "file (up to 32 MiB, no links) directly in output_directory, then retry "
                         "with its absolute path. Never include this directory in the reply.")


class _OutputDirectory:
    def __init__(self):
        self.path = Path(tempfile.mkdtemp(prefix="oa-output-")).resolve()
        self.identity = self.path.stat()

    def close(self):
        # Never traverse a directory substituted for the original scratch space.
        try:
            if os.path.samestat(self.identity, self.path.lstat()):
                shutil.rmtree(self.path)
        except OSError:
            pass

    def read(self, path):
        if path.parent != self.path or ":" in path.name or path.name in ("", ".", ".."):
            raise ValueError
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        directory = None
        try:
            if os.open in os.supports_dir_fd and hasattr(os, "O_DIRECTORY"):
                directory = os.open(self.path, flags | os.O_DIRECTORY)
                if not os.path.samestat(self.identity, os.fstat(directory)):
                    raise ValueError
                fd = os.open(path.name, flags, dir_fd=directory)
            else:
                if not os.path.samestat(self.identity, self.path.lstat()) or path.resolve() != path:
                    raise ValueError
                fd = os.open(path, flags | getattr(os, "O_BINARY", 0))
            with os.fdopen(fd, "rb") as handle:
                before = os.fstat(fd)
                if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1
                        or not os.path.samestat(before, path.lstat()) or before.st_size > _MAX_BYTES):
                    raise ValueError
                data = handle.read(before.st_size + 1)
                after = os.fstat(fd)
                if (len(data) != before.st_size or before.st_mtime_ns != after.st_mtime_ns
                        or before.st_ctime_ns != after.st_ctime_ns or after.st_nlink != 1):
                    raise ValueError
                return data
        finally:
            if directory is not None:
                os.close(directory)


async def read_staged_document_file(context, path: str) -> tuple[bytes, str, str]:
    """Optional DocumentAttachmentSink reader for hosts offering a local filesystem.

    The first path request allocates a private directory. Only a newly generated
    regular file in that directory may be published before this turn ends.
    """
    from .runtime import current_runtime, current_run_id

    turn = document_output_turn(current_runtime(), context, current_run_id())
    if turn.staging is None:
        turn.staging = _OutputDirectory()
    candidate = Path(path)
    try:
        data = await asyncio.to_thread(turn.staging.read, candidate)
    except (OSError, ValueError):
        raise OutputDirectoryRequired(turn.staging.path) from None
    return data, candidate.name, mimetypes.guess_type(candidate.name)[0] or "application/octet-stream"
