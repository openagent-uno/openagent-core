"""Authoritative completed-run answer boundary; no prose classification."""
from typing import Any


ANSWER_FROM_RESULTS = (
    "<system-reminder>\n"
    "The previous step ended after its tool calls without an answer. This is not a new human message. "
    "Use the results already in this session and write the final answer to the user's request, in the user's "
    "language. Do not repeat actions that already ran. Distinguish verified results from unfinished "
    "work and state what remains. Do not claim completion without evidence.\n"
    "</system-reminder>"
)


def incomplete_after_tools():
    from openagent_core.core.public_errors import PUBLIC_MESSAGES, RunTurnError

    code = "incomplete_after_tools"
    return RunTurnError(PUBLIC_MESSAGES[code], code=code)


def is_parent_run_event(event: Any, runtime: Any, session_id: str) -> bool:
    """Only the actual root Agent/Team may attest this stream's answer."""
    identity = getattr(runtime, "id", None)
    if not isinstance(identity, str) or not identity:
        return False
    return (getattr(event, "session_id", None) == session_id
            and (getattr(event, "team_id", None) or getattr(event, "agent_id", None)) == identity)


def completed_final_answer(output: Any) -> dict[str, str] | None:
    """Use the completed run's terminal fresh, tool-free assistant message.

    Never search backwards: a tool/user terminal message, missing messages or
    history-only completion provides no attested answer. Aggregate run content
    may contain narration from earlier model requests and is not a substitute.
    """
    messages = getattr(output, "messages", None)
    if not isinstance(messages, (list, tuple)) or not messages:
        return None
    message = messages[-1]
    if (getattr(message, "role", None) != "assistant"
            or getattr(message, "from_history", False)
            or getattr(message, "tool_calls", None)):
        return None
    content = getattr(message, "content", None)
    audio = getattr(getattr(message, "audio_output", None), "content", None)
    audio_proof = {}
    if isinstance(audio, bytes) and 0 < len(audio) <= 50 * 1024 * 1024:
        import hashlib
        audio_proof = {"native_audio_sha256":hashlib.sha256(audio).hexdigest()}
    if isinstance(content, str) or (content is None and audio_proof):
        return {"text": content or "", **audio_proof}
    # Structured textual blocks are read by their provider type, never by
    # guessing which line or paragraph looks final. Unsupported content is
    # explicitly unknown rather than stringified into an invented answer.
    if isinstance(content, list) and all(
        isinstance(part, dict) and part.get("type") in {"text", "output_text"}
        and isinstance(part.get("text"), str) for part in content
    ):
        return {"text": "".join(part["text"] for part in content), **audio_proof}
    return None
