"""Model input for continuing unfinished work after an authenticated update."""
from __future__ import annotations

from collections.abc import Sequence

_PREFIX = (
    "Continue the unfinished work using the latest instruction to adjust it. "
    "Keep earlier requirements that still apply and use completed tool results from the session. "
    "Avoid repeating actions that already succeeded.\n\n"
    "Unfinished request\n"
)
_LATEST = "\n\nLatest instruction\n"


def continuation_input(previous: Sequence[str], current: str) -> str:
    unfinished = "\n\n".join(text for text in previous if text.strip())
    if not unfinished:
        return current
    return f"{_PREFIX}{unfinished}{_LATEST}{current}"


def _without_context(value: str):
    """Yield possible inputs from the outside in, without trimming user text."""
    text = value
    while text.startswith("<system-reminder>"):
        _, end, tail = text.partition("</system-reminder>\n\n")
        if not end:
            return
        text = tail
        yield text
    if text.startswith(("[Memory checkpoint ", "[Memory review: ")):
        from .learning.vault_reminder import after_checkpoint

        tail = after_checkpoint(text)
        if tail != text:
            text = tail
            yield text
    if text.startswith(_PREFIX) and _LATEST in text:
        yield text.rsplit(_LATEST, 1)[-1]


def authored_candidate(value: str) -> str:
    """A comparison key for matching an old journal witness, never an identity."""
    text = value.strip()
    for candidate in _without_context(text):
        text = candidate.strip()
    return text or value.strip()


def replay_input(value: str, authored: str) -> str:
    """Strip generated prefixes only up to the exact witnessed user input.

    Media preparation can append inline extracts or references after that
    input. Keep the entire suffix, including embedded tags and whitespace.
    """
    if not authored or value == authored:
        return value
    for candidate in _without_context(value):
        if candidate == authored:
            return candidate
        if candidate.startswith(authored):
            suffix = candidate[len(authored):]
            if (suffix.startswith(("\n\n<attachment_reference>\n", '\n\n<attachment filename="'))
                    and suffix.endswith(("</attachment_reference>", "</attachment>"))):
                return candidate
    return value
