"""History for runs that ended without a final answer.

A run that fails or is cancelled after executing tools has already changed
the world: files were written, commands ran, notes were saved. If the next
turn's history omits that run, the model neither knows what it already did
nor that it may be repeating side effects. These helpers keep the consistent
part of such a run (every assistant tool call paired with its results) and
close it with an explicit note that no final answer was produced.
"""

from __future__ import annotations

from typing import Any, Awaitable, Callable, Iterable, List, Optional, Sequence

from openagent_core.core._run_state.base import RunStatus
from openagent_core.memory.sessions._synth import INTERRUPTED, completed_history_messages, streamed_text
from openagent_core.models.providers.message import Message

INTERRUPTED_NOTE = (
    "[This turn ended with an error or was cancelled before a final answer. "
    "The tool calls and results above did happen; do not assume they were undone.]"
)
STOPPED_NOTE = "[This answer was stopped here, before it was complete.]"


def _call_ids(message: Message) -> List[str]:
    ids: List[str] = []
    for call in message.tool_calls or []:
        call_id = call.get("id") if isinstance(call, dict) else getattr(call, "id", None)
        if call_id:
            ids.append(str(call_id))
    return ids


def consistent_prefix(messages: Sequence[Message]) -> List[Message]:
    """Return the longest prefix in which every tool call has its results.

    Providers reject an assistant tool call without its tool results, and a
    tool result without its call. The prefix ends before the first assistant
    tool-call message whose results are incomplete.
    """
    kept: List[Message] = []
    index = 0
    while index < len(messages):
        message = messages[index]
        if message.role == "assistant" and message.tool_calls:
            expected = set(_call_ids(message))
            group = [message]
            cursor = index + 1
            while cursor < len(messages) and messages[cursor].role == "tool":
                group.append(messages[cursor])
                cursor += 1
            answered = {str(m.tool_call_id) for m in group[1:] if m.tool_call_id}
            if not expected or not expected.issubset(answered):
                break
            kept.extend(group)
            index = cursor
            continue
        if message.role == "tool":
            # A result without its call cannot be replayed.
            break
        kept.append(message)
        index += 1
    return kept


def recover_interrupted_messages(messages: Iterable[Message]) -> List[Message]:
    """Messages to persist for a failed or cancelled run.

    History messages carried into the run keep their ``from_history`` tag and
    are kept as-is (readers skip them); the run's own messages are trimmed to
    a consistent prefix.
    """
    selected = [m for m in messages if m.add_to_agent_memory]
    carried = [m for m in selected if m.from_history]
    own = [m for m in selected if not m.from_history]
    return carried + consistent_prefix(own)


def interrupted_history(messages: Sequence[Message]) -> List[Message]:
    """The replayable history of an interrupted run, closed by a note."""
    own = consistent_prefix([m for m in messages if not m.from_history])
    if not any(m.role == "user" for m in own):
        return []
    last = own[-1]
    if not (last.role == "assistant" and not last.tool_calls and last.content):
        own = own + [Message(role="assistant", content=INTERRUPTED_NOTE)]
    return own


def run_history(run: Any) -> List[Message]:
    """The messages of a stored run as the next turn must read them."""
    if (getattr(run, "metadata", None) or {}).get(INTERRUPTED):
        own = interrupted_history(list(run.messages or []))
        if own and own[-1].role == "assistant" and own[-1].content != INTERRUPTED_NOTE:
            # A copy: the stored answer stays what the person saw.
            own[-1] = Message(role="assistant", content=f"{own[-1].content}\n\n{STOPPED_NOTE}")
        return own
    messages = completed_history_messages(run)
    if getattr(run, "status", None) in (RunStatus.error, RunStatus.cancelled):
        return interrupted_history(messages)
    return messages


def _unrecorded_answer(run: Any, messages: Sequence[Message]) -> str:
    """The text streamed after the last complete model message.

    A run's content accumulates every step's text, while each finished step is
    already an assistant message.
    """
    text = streamed_text(run)
    for message in messages:
        if message.role != "assistant" or message.from_history or not isinstance(message.content, str):
            continue
        said = message.content.strip()
        if said and text.startswith(said):
            text = text[len(said):].lstrip()
    return text


def keep_interrupted_messages(run: Any, run_context: Optional[Any]) -> None:
    """Persist the consistent part of a failed or cancelled run's messages.

    ``run.messages`` is normally filled only after the model stream completes,
    so a run that ends before that would be stored without the tool calls it
    already executed and without the text the person already read.
    """
    if run.status not in (RunStatus.error, RunStatus.cancelled):
        return
    if run.messages or run_context is None or not run_context.messages:
        return
    run.messages = recover_interrupted_messages(run_context.messages)
    # A failed run's content may be its error text, never an answer.
    if run.status == RunStatus.cancelled:
        partial = _unrecorded_answer(run, run.messages)
        if partial:
            run.messages.append(Message(role="assistant", content=partial))


async def store_stopped_run(run: Any, session: Any, store: Callable[[], Awaitable[None]]) -> None:
    """Record a run whose task is being cancelled, before the cancellation goes on.

    A stop, a correction, a deadline and a parent that ends all cancel the task
    from outside. Without this the turn would leave no trace in the session and
    the next one would repeat work that already happened.
    """
    if session is None or run is None or run.status in (RunStatus.completed, RunStatus.error, RunStatus.paused):
        return
    from openagent_core.core.logging import elog
    from openagent_core.persistence import complete_before_cancelling

    run.status = RunStatus.cancelled
    try:
        await complete_before_cancelling(store())
    except Exception as exc:  # noqa: BLE001 - the cancellation itself must go on
        elog("runtime.stopped_run_not_stored", level="error", run_id=run.run_id, error_type=type(exc).__name__)
