"""Static task guidance. No permissions, provider choices or user data in the returned text."""

from __future__ import annotations

import re
from enum import Enum


class Strategy(str, Enum):
    GENERAL = "general"
    TRANSFORM = "transform"
    CODE = "code"
    TRIAGE = "triage"
    DIAGNOSE = "diagnose"


def select_strategy(message: str) -> Strategy:
    if not isinstance(message, str):
        return Strategy.GENERAL
    text = message[:8192].casefold()
    if re.search(
        r"\b(inbox|triage|emails?|e-mail|posta|classifica\w* messaggi)\b", text
    ):
        return Strategy.TRIAGE
    if re.search(
        r"\b(bug|bugfix|refactor|unit tests?|fix the code|correggi il codice|debug)\b",
        text,
    ):
        return Strategy.CODE
    if re.search(r"\b(logs?|outage|root cause|disservizio)\b", text):
        return Strategy.DIAGNOSE
    if ".json" in text and re.search(
        r"\b(write|save|convert|transform|salva|scrivi|converti|trasforma)\b", text
    ):
        return Strategy.TRANSFORM
    return Strategy.GENERAL


_HINTS = {
    Strategy.CODE: "Exercise independent instances and interacting rules. Check boundary cases beyond provided tests.",
    Strategy.TRIAGE: "Before extracting fields, separate each current request from quoted or resolved history. Check source-to-output alignment.",
    Strategy.DIAGNOSE: "Filter large logs at source. Compare the event window with a baseline and verify the suspected cause independently.",
    Strategy.TRANSFORM: "For a requested local conversion, combine inspection, computation and validation when possible. Check units, grouping and exact JSON shape against the original input.",
}


def guidance(message: str) -> str:
    strategy = select_strategy(message)
    hint = _HINTS.get(strategy)
    if strategy is not Strategy.GENERAL and ".json" in message[:8192].casefold():
        hint += (
            " For JSON use a bare scalar for a single quantity, an array for a list, "
            "or a keyed object for a mapping unless explicitly instructed otherwise. "
            "Use exact function names from the current tool list, including any prefixes."
        )
    return "\n\nWhen applicable within the authorized task: " + hint if hint else ""
