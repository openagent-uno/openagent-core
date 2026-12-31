"""Small, conservative checks for private final answers."""

from __future__ import annotations

import re

from ..learning.preferences import numeric_method, private
from .plans import numeric_delivery

_SUMMARY = re.compile(
    r"(?i)^(?:summari[sz]e|riassumi|sintetizza)"
    r"(?: (?:this|the|questa|questo|la|il) (?:meeting|note|text|update|riunione|nota|testo|messaggio))?"
    r"[.:]\s+([\w][\w ,'-]{4,199}[.]?)$"
)
_ANCHOR = re.compile(
    r"\d+|\b(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday|"
    r"luned[ìi]|marted[ìi]|mercoled[ìi]|gioved[ìi]|venerd[ìi]|sabato|domenica|"
    r"january|february|march|april|may|june|july|august|september|october|november|december|"
    r"gennaio|febbraio|marzo|aprile|maggio|giugno|luglio|agosto|settembre|ottobre|novembre|dicembre)\b",
    re.IGNORECASE,
)


def projection(agent, context, request):
    if (
        not getattr(getattr(agent, "extensions", None), "personal_workroom", False)
        or not private(context)
        or request.attachments
        or request.steer_run_id
    ):
        return None
    if numeric_method(context, request.run_id):
        return numeric_delivery

    # Only a single, self-contained fact. For an unsupported calendar anchor
    # or quantity keep the user's original sentence instead of guessing.
    match = _SUMMARY.fullmatch(request.input.strip())
    if not match:
        return None
    sentence = match[1]
    supported = set(_ANCHOR.findall(sentence.casefold()))

    def grounded(text):
        if text.strip() and set(_ANCHOR.findall(text.casefold())) - supported:
            return sentence
        return text

    return grounded
