"""Why an automation run was cancelled.

A stop request, a deadline of the embedding host and a shutdown all arrive as
the same exception. Only the first one is the user's doing.
"""

from __future__ import annotations

import asyncio
from typing import Any

STOPPED_BY_USER = "Stopped by user"
INTERRUPTED = "Interrupted before it finished: time limit reached or runtime stopped"


async def cancellation_error(db: Any, kind: str, run_id: str | None, exc: asyncio.CancelledError) -> str:
    """Return the text to store for a cancelled run.

    A stop marks the run ``cancelling`` before anything is cancelled. The message
    of the exception covers a row that has already left that state.
    """
    if STOPPED_BY_USER in exc.args:
        return STOPPED_BY_USER
    read = getattr(db, "get_workflow_run" if kind == "workflow" else "get_task_run", None)
    if read is None or not run_id:
        return INTERRUPTED
    try:
        row = await read(run_id)
    except Exception:  # noqa: BLE001 - the outcome is still written, less precisely
        return INTERRUPTED
    if row and row.get("status") == "cancelled" and row.get("error"):
        return str(row["error"])  # already settled by the layer below
    return STOPPED_BY_USER if row and row.get("status") == "cancelling" else INTERRUPTED
