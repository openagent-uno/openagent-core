"""Private, versioned text files. Logical names never become host paths."""

from __future__ import annotations

import difflib
import re
import time
from uuid import uuid4

from ..learning.procedure_store import digest
from .store import Conflict

_NAME = re.compile(
    r"[\w][\w .-]{0,80}\.(?:txt|csv|json|md|yaml|yml|tsv|log|py|js|ts|sql)",
    re.IGNORECASE,
)


def summary(row):
    return {
        **{k: row[k] for k in ("name", "revision", "id", "updated", "watch")},
        "versions": [
            {k: v[k] for k in ("id", "size", "time", "restored")}
            for v in row["versions"]
        ],
    }


def _version(row, version):
    for item in row["versions"]:
        if item["id"] == version:
            return item
    raise LookupError("Unknown version")


async def preview(room, key, revision, version):
    row = await room.one("file", key, revision)
    item = _version(row, version)
    current = row["versions"][0]
    # Bound even the worst-case diff. Full text remains available for review.
    before, after = (
        current["text"].splitlines(keepends=True),
        item["text"].splitlines(keepends=True),
    )
    lines = None
    if max(len(before), len(after)) <= 1000:
        lines = "".join(
            difflib.unified_diff(before, after, fromfile="current", tofile="selected")
        )
    await room.require()
    return {
        "id": item["id"],
        "text": item["text"],
        "diff": lines,
        "current": current["id"],
    }


async def save(room, name, text, *, revision=""):
    if (
        not isinstance(name, str)
        or not _NAME.fullmatch(name)
        or ".." in name
        or not isinstance(text, str)
        or "\0" in text
        or len(text.encode()) > 32768
    ):
        raise ValueError("Expected a text file up to 32 KiB")
    key = digest(name.casefold())
    return await room.change(
        "file",
        key,
        revision,
        lambda row: _append(
            row or {"name": name, "watch": False, "versions": []}, text
        ),
    )


def _append(row, text, source=None):
    if row["versions"] and row["versions"][0]["text"] == text:
        raise Conflict("Unchanged file")
    item = {
        "id": uuid4().hex,
        "time": int(time.time()),
        "text": text,
        "size": len(text.encode()),
        "restored": source,
    }
    history = [item] + row["versions"][:9]
    # Reserve room for JSON escaping in the stored value.
    import json

    while len(json.dumps(history, ensure_ascii=False).encode()) > 510000:
        history.pop()
    row["versions"] = history
    return row


async def edit(room, key, revision, action, version=None):
    def apply(row):
        if not row:
            raise LookupError("Unknown file")
        if action == "restore":
            return _append(row, _version(row, version)["text"], version)
        if action == "watch":
            return dict(row, watch=not row["watch"], baseline=row["versions"][0]["id"])
        if action == "forget":
            return None
        raise ValueError("Unsupported file action")

    return await room.change("file", key, revision, apply)
