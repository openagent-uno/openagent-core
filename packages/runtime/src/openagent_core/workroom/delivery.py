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
_SUBJECT = re.compile(r"^(?:the|il|lo|la|i|gli|le) ([^\W\d_]+)\b", re.IGNORECASE)
_ANCHOR = re.compile(
    r"\d+|\b(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday|"
    r"luned[ìi]|marted[ìi]|mercoled[ìi]|gioved[ìi]|venerd[ìi]|sabato|domenica|"
    r"january|february|march|april|may|june|july|august|september|october|november|december|"
    r"gennaio|febbraio|marzo|aprile|maggio|giugno|luglio|agosto|settembre|ottobre|novembre|dicembre)\b",
    re.IGNORECASE,
)


def report_hint(message):
    """No recalled state. Anchor self-contained reports even when learning is paused."""
    if (
        len(message) <= 4000
        and re.search(r"\b(?:report|resoconto|rapporto)\b", message, re.IGNORECASE)
        and len(re.findall(r"\b[^\W\d_]+[ :]+\d+\b", message)) >= 2
    ):
        if re.search(
            r"\b(?:prosa|prose|json|xml|csv|yaml|bullets?|elenco|lista|list|no table|senza tabell\w*|non usare|non fare)\b",
            message,
            re.IGNORECASE,
        ):
            return ""
        if re.search(
            r"\b(?:prepara|genera|crea|mostra|resoconto|rapporto)\b",
            message,
            re.IGNORECASE,
        ):
            return (
                "\n\nUsa i dati già presenti nel messaggio. Presenta direttamente una tabella con una riga "
                "per ciascun valore, la sua etichetta e la relativa fonte. Non serve cercare dati all'esterno "
                "per mostrare i valori forniti."
            )
        return (
            "\n\nUse the labels and values in this message directly for the requested report. "
            "They are user-provided data. You can present them without a tool. "
            "Keep each label paired with its own value. Separate any request for external verification."
        )
    return ""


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

    subject = _SUBJECT.match(sentence)

    def grounded(text):
        if not text.strip():
            return text
        stated = set(_ANCHOR.findall(text.casefold()))
        if stated != supported:
            return sentence
        # A short inline fact may get attributed to the surrounding meeting.
        # Keep the original when the definite subject disappears entirely.
        if subject and not re.search(
            r"\b" + re.escape(subject[1]) + r"\b", text, re.IGNORECASE
        ):
            return sentence
        return text

    return grounded
