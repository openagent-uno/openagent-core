"""Refuse a whole tool batch when the model output was cut off mid-response.

A token limit can stop generation inside the arguments of any call. Some SDKs
close the partial JSON themselves, so a cut call can look valid while missing
fields. Nothing in such a batch is executed. Every call gets an explicit result
and the model may answer again, within a small bound.
"""

from __future__ import annotations

import json
from typing import Any

MAX_CUT_ROUNDS = 3
# Stop reasons that end a generation before the model finished its message.
TOKEN_REASONS = frozenset({"length", "max_tokens", "max_output_tokens"})
CUT_REASONS = TOKEN_REASONS | {
    "content_filter", "model_context_window_exceeded", "refusal", "safety", "blocklist",
    "prohibited_content", "recitation", "spii", "image_safety", "image_prohibited_content", "image_recitation",
}
NOT_EXECUTED = (
    "Error: this tool was NOT executed. The model output was cut off before the message was complete, "
    "so the arguments of this group of calls may be incomplete. No call in the group ran. "
    "If the action is still needed, send it again with shorter arguments, one call at a time."
)


def token_limit_reason(value: Any) -> bool:
    """Context exhaustion and provider refusals must never trigger continuation."""
    return str(getattr(value, "value", value)).lower() in TOKEN_REASONS


def cut_reason(value: Any) -> bool:
    """Compare a provider's stop reason, given as a string or an enum."""
    if value is None:
        return False
    return str(getattr(value, "value", value)).lower() in CUT_REASONS


def _open_json(text: Any) -> bool:
    """True when the text stops inside a JSON object, never for other malformed input."""
    if not isinstance(text, str) or not text.lstrip().startswith("{"):
        return False
    depth, quoted, escaped = 0, False, False
    for char in text:
        if quoted:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            quoted = True
        elif char in "{[":
            depth += 1
        elif char in "}]":
            depth -= 1
            if depth <= 0:
                return False
    return True


def _arguments(call: dict[str, Any]) -> Any:
    return (call.get("function") or {}).get("arguments")


def is_cut(message: Any) -> bool:
    """The provider said so, or the last call stops inside its arguments.

    Some compatible servers report a normal stop after exhausting their token
    allowance. Only the end of the generation can be cut, so malformed JSON in
    an earlier call keeps its ordinary error.
    """
    calls = message.tool_calls or []
    return bool(calls) and (bool(message.output_cut) or _open_json(_arguments(calls[-1])))


def refuse(message: Any) -> None:
    """Keep the transcript valid for the next request. Partial arguments are dropped."""
    message.output_cut = True
    for call in message.tool_calls or []:
        function = call.get("function")
        if not function:
            continue
        try:
            valid = isinstance(json.loads(function.get("arguments") or "{}"), dict)
        except (TypeError, ValueError):
            valid = False
        if not valid:
            function["arguments"] = "{}"


def consecutive_cuts(messages: list[Any]) -> int:
    """Rounds refused since the last successful step, including the current one."""
    rounds = 0
    for message in reversed(messages):
        if message.role == "assistant":
            if not (message.output_cut and message.tool_calls):
                break
            rounds += 1
        elif message.content != NOT_EXECUTED:
            break
    return rounds


def require_reply(message: Any) -> None:
    """Stop when the output ended before any visible text or call.

    Some servers drop an unfinished call and report only the stop reason. The
    empty message would otherwise look like a turn that ended normally.
    """
    if (
        message.output_cut
        and not message.tool_calls
        and not str(message.content or "").strip()
        and not (message.audio_output or message.image_output or message.video_output or message.file_output)
    ):
        raise output_limit()


def output_limit():
    from openagent_core.core.public_errors import PUBLIC_MESSAGES, RunTurnError

    code = "output_limit"
    return RunTurnError(PUBLIC_MESSAGES[code], code=code)
