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


def authored_candidate(value: str) -> str:
    """Compare old provider input with a witness, never parse arbitrary suffixes."""
    text = value.strip()
    while text.startswith("<system-reminder>"):
        _, end, tail = text.partition("</system-reminder>\n\n")
        if not end or not tail.strip():
            break
        text = tail.strip()
    if text.startswith(_PREFIX) and _LATEST in text:
        # Legacy steering could wrap an already steered input.
        text = text.rsplit(_LATEST, 1)[-1].strip()
    return text or value.strip()
