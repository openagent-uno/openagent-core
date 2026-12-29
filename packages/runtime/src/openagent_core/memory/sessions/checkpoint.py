"""Preserve stopped turns through the normal, scrubbed session writer."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from openagent_core.core._run_state.base import RunStatus
from openagent_core.memory.sessions.interrupted import recover_interrupted_messages
from openagent_core.models.providers.message import Message
from openagent_core.persistence import complete_before_cancelling


def retain_interruption(run: Any, context: Any, *, stopped: bool) -> None:
    """Capture live messages *before* a cancellation reason replaces empty text."""
    if stopped:
        run.status = RunStatus.cancelled
        run.metadata = {**(run.metadata or {}), "interrupted": True}
    if run.messages or context is None or not context.messages:
        return
    run.messages = recover_interrupted_messages(context.messages)
    if not stopped or not isinstance(run.content, str):
        return
    # Some providers aggregate earlier visible narration into the final
    # stream buffer. Never repeat text already present before a tool call.
    partial = run.content.strip()
    for message in run.messages:
        if message.role != "assistant" or message.from_history or not isinstance(message.content, str):
            continue
        if partial.startswith(message.content.strip()):
            partial = partial[len(message.content.strip()):].lstrip()
    if partial and partial not in {"Operation cancelled by user", f"Run {run.run_id} was cancelled"}:
        run.messages.append(Message(role="assistant", content=partial))


async def checkpoint_cancelled(run: Any, context: Any, session: Any,
                               write: Callable[[], Awaitable[None]]) -> None:
    """A cancelled task cannot emit another event. Drain its normal writer."""
    if session is None or run is None or run.status in (RunStatus.completed, RunStatus.error, RunStatus.paused):
        return
    try:
        retain_interruption(run, context, stopped=True)
        await complete_before_cancelling(write())
    except Exception as exc:
        # Keep the original cancellation rather than substituting a write
        # exception. Never log the prompt or raw exception text.
        from openagent_core.core.logging import elog

        elog("runtime.cancelled_checkpoint_failed", level="error", run_id=run.run_id, error_type=type(exc).__name__)
