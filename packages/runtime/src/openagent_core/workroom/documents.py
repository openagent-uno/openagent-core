"""Extractive cross-document decisions for the private team coordinator.

Readers select evidence by position, never by rewriting facts. The final
decision is made twice without showing either answer to the other reader.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass

from .document_checks import Check, derive

_FORMAT = re.compile(
    r"(?:[.?]\s+)(?:return|give|restituisci|rispondi con) (?:only|just|solo) "
    r"(?:(?:the|il|la|un|una) )?(?P<field>(?:[\w-]+ ){0,2}"
    r"(?:name|label|code|id|item|city|weekday|day|color|colour|part|value|answer|"
    r"nome|codice|giorno|colore|valore|città|risposta))"
    r"(?P<unknown> or UNKNOWN if [\w -]+)?[.?!]?$",
    re.IGNORECASE,
)
_LABEL = re.compile(r"[\w][\w'’ -]{0,78}")
_SENTENCE = re.compile(r"\n+|(?<=[.!?;])\s+")
_REFERENCE = re.compile(r"\d{1,3}(?:\s*[, ]\s*\d{1,3}){0,79}")


def _refs(text, limit):
    value = text.strip()
    if value.startswith("[") and value.endswith("]"):
        value = value[1:-1].strip()
    if not _REFERENCE.fullmatch(value):
        return set()
    indices = {int(n) for n in re.findall(r"\d+", value)}
    return indices if indices and min(indices) >= 1 and max(indices) <= limit else set()


def _answer(value, sources, unknown):
    value = value.strip().removesuffix(".").strip('"')
    if not _LABEL.fullmatch(value) or value.upper() in {"PASS", "FAIL"}:
        return None
    if value.casefold() == "unknown":
        return "UNKNOWN" if unknown else None
    # Bind labels to literal source spans, including original case. Never
    # promote a partial code, filename, model invention or embedded command.
    pattern = re.compile(r"(?<![\w-])" + re.escape(value) + r"(?![\w-])", re.IGNORECASE)
    hits = {m[0] for source in sources for m in pattern.finditer(source)}
    if value in hits:
        return value
    return next(iter(hits)) if len(hits) == 1 else None


@dataclass(frozen=True)
class Decision:
    question: str
    field: str | None
    names: tuple[str, ...]
    sources: tuple[str, ...]
    sentences: tuple[tuple[str, ...], ...]
    unknown: bool
    check: Check | None

    def request(self, index, tasks, retry):
        if index < len(self.sources):
            return {
                "question": self.question,
                "sentences": self.sentences[index],
                "retry": retry,
            }
        # Always include the complete source as a backstop against missed
        # qualifications. Evidence positions are hints, not a second copy.
        records = []
        for i, lines in enumerate(self.sentences):
            selected = _refs(tasks[i]["answer"], len(lines))
            # The complete text, with original spacing, is the authority.
            record = {"source": self.names[i], "text": self.sources[i]}
            if selected and len(selected) < len(lines):
                record["relevant"] = [lines[k - 1] for k in sorted(selected)]
            records.append(record)
        data = {
            "question": self.question,
            "records": records,
            "field": self.field,
            "unknown": self.unknown,
            "retry": retry,
        }
        if self.check:
            data["check"] = self.check.evidence
            if retry and self.check.answer:
                data["computed"] = self.check.answer
        return data

    def reconcile(self, index, first, second, *, computed=None):
        if index < len(self.sources):
            limit = len(self.sentences[index])
            left, right = (_refs(s, limit) for s in (first, second))
            # Both readers must point at existing passages. Do not lose an
            # exclusion merely because only the second reviewer noticed it.
            if left and right:
                return ", ".join(map(str, sorted(left | right))), "passage-references"
            # If selection failed, retain the whole source. A malformed
            # pointer must never be treated as evidence or hide exclusions.
            return ", ".join(map(str, range(1, limit + 1))), "complete-source"
        if not self.field:
            return (first, "documents+review") if second == "PASS" else None
        a, b = (_answer(s, self.sources, self.unknown) for s in (first, second))
        if self.check:
            winner = self.check.answer
            if winner and computed == winner and second == "PASS":
                return winner, "documents+" + self.check.kind + "+review"
            if winner and winner in (a, b):
                return winner, "documents+" + self.check.kind
            return None
        if a and a == b:
            return a, "documents+agreement"
        return None


def prepare(goal, names, texts):
    """Require a full source snapshot. Keep existing numeric routing separate."""
    fmt = _FORMAT.search(goal)
    if not 2 <= len(names) == len(texts) <= 4:
        return None
    question = goal[: fmt.start()].strip() if fmt else goal.strip().rstrip(".?")
    # Remove a comparison preamble only if it contains exactly the given
    # source list. Keep any meaningful qualifier the user supplied.
    match = re.match(
        r"^(?:compare|confronta|check|verify|incrocia|verifica) (.+?)\.\s+(.+)$",
        question,
        re.IGNORECASE,
    )
    if match and re.split(r",\s*(?:(?:and|e|ed) )?| (?:and|e|ed) ", match[1]) == names:
        question = match[2]
    elif any(name in question for name in names):
        # The source name can itself be part of a comparison or attribution.
        question = goal[: fmt.start()].strip() if fmt else goal
    check = derive(question, texts)
    sentences = tuple(
        tuple(s.strip() for s in _SENTENCE.split(t) if s.strip()) for t in texts
    )
    if any(not 1 <= len(lines) <= 80 for lines in sentences):
        return None
    return Decision(
        question,
        fmt["field"] if fmt else ("answer" if check else None),
        tuple(names),
        tuple(texts),
        sentences,
        bool(fmt and fmt["unknown"]),
        check,
    )


def prompt(request, review, candidate=None):
    """Prompts for an isolated member. No untrusted text enters the system message."""
    if review and request.get("computed"):
        focus = "Verify the computed answer against the original documents and all conditions."
        content = {
            "question": request["question"],
            "documents": request["records"],
            "calculation": request["check"],
            "candidate": request["computed"],
        }
        output = (
            "Check the candidate. Reply with exactly PASS if correct, FAIL otherwise."
        )
    elif "sentences" in request:
        focus = (
            "Find relevant exclusions, corrections, missing facts and conditions."
            if review
            else "Find the facts needed for the question."
        )
        lines = {str(i + 1): s for i, s in enumerate(request["sentences"])}
        content = {"question": request["question"], "passages": lines}
        output = "Return only the relevant passage numbers separated by commas. If unsure, include all passage numbers."
    elif not request["field"]:
        content = {"question": request["question"], "documents": request["records"]}
        if review:
            focus = "Verify each factual claim against the original documents, including attribution, omissions, dates and contradictions."
            content["candidate"] = candidate
            output = "Reply with exactly PASS if supported and complete. Otherwise reply FAIL."
        else:
            focus = "Answer in the language of the question. Use only supplied documents. Distinguish evidence from assumptions. Mention conflicting and missing information."
            output = "Give a concise answer. Attribute key claims to source filenames unless the requested format forbids it."
    else:
        focus = (
            "Independently identify the single correct answer. Eliminate options that violate even one condition. Check exceptions and dates."
            if review
            else "Solve the question using all the facts. Enforce every requirement before ranking. A proposal is not an approval."
        )
        content = {"documents": request["records"]}
        if request.get("check"):
            content["computed_evidence"] = request["check"]
        if request["retry"]:
            focus += " Check the strongest counterexample before choosing."
        output = (
            "Question: " + request["question"].rstrip(".?") + ".\n"
            "Reply with ONE "
            + request["field"]
            + " copied from the sources. No explanation, filename or list."
        )
        if request["unknown"]:
            output += " Return UNKNOWN if unconfirmed."
    return focus, json.dumps(content, ensure_ascii=False) + "\n\n" + output
