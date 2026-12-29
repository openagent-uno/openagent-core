"""History for runs that ended without a final answer.

A run that fails or is cancelled after executing tools has already changed
the world: files were written, commands ran, notes were saved. If the next
turn's history omits that run, the model neither knows what it already did
nor that it may be repeating side effects. These helpers keep the consistent
part of such a run (every assistant tool call paired with its results) and
close it with an explicit note that no final answer was produced.
"""

from __future__ import annotations

from collections import Counter
from typing import Iterable, List, Sequence

from openagent_core.models.providers.message import Message

INTERRUPTED_NOTE = (
    "[This turn ended with an error or was cancelled before a final answer. "
    "The tool calls and results above did happen; do not assume they were undone.]"
)

PARTIAL_TOOL_NOTE = (
    "[Interrupted tool group. Only matched results are shown. "
    "Other effects are unknown. Verify them before repeating any action.]"
)

LOST_CHECKPOINT_NOTE = (
    "[Interrupted turn. Tool history is unavailable and actions may have taken effect. "
    "Verify the current state before continuing. Do not retry actions automatically.]"
)


def _call_id(call) -> str:
    value = call.get("id") if isinstance(call, dict) else getattr(call, "id", None)
    return str(value) if value else ""


def consistent_prefix(messages: Sequence[Message]) -> List[Message]:
    """Return the prefix before the first incomplete or ambiguous group."""
    return _prefix(messages, keep_paired=False)


def _prefix(messages: Sequence[Message], *, keep_paired: bool) -> List[Message]:
    """Only replay calls with exactly one matching result in their group."""
    kept: List[Message] = []
    index = 0
    while index < len(messages):
        message = messages[index]
        if message.role == "assistant" and message.tool_calls:
            cursor = index + 1
            while cursor < len(messages) and messages[cursor].role == "tool":
                cursor += 1
            results = messages[index + 1:cursor]
            requested = Counter(_call_id(call) for call in message.tool_calls)
            answered = Counter(str(m.tool_call_id) for m in results if m.tool_call_id)
            paired = {key for key, n in requested.items() if key and n == 1 and answered[key] == 1}
            if len(paired) != len(message.tool_calls) or len(paired) != len(results):
                if paired and keep_paired:
                    # Do not mutate the source request, synthesize a missing
                    # result, or expose an unrelated tool response.
                    calls = [call for call in message.tool_calls if _call_id(call) in paired]
                    kept.append(message.model_copy(update={"tool_calls": calls}))
                    kept.extend(m for m in results if m.tool_call_id and str(m.tool_call_id) in paired)
                    kept.append(Message(role="assistant", content=PARTIAL_TOOL_NOTE))
                break
            kept.extend(messages[index:cursor])
            index = cursor
            continue
        if message.role == "tool":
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
    return carried + _prefix(own, keep_paired=True)


def interrupted_history(messages: Sequence[Message]) -> List[Message]:
    """The replayable history of an interrupted run, closed by a note."""
    own = _prefix([m for m in messages if not m.from_history], keep_paired=True)
    if not any(m.role == "user" for m in own):
        return []
    last = own[-1]
    if not (last.role == "assistant" and not last.tool_calls and last.content):
        own = own + [Message(role="assistant", content=INTERRUPTED_NOTE)]
    return own
