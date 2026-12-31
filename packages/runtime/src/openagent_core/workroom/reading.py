"""Ephemeral views of authorized document passages for multi-source reading.

All references are local positions in the supplied snapshot. A shared spelling
is a navigation hint. It says nothing about identity, truth or priority.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict

_TERM = re.compile(r"[^\W_]+(?:[-'’][^\W_]+)*")
_FUNCTION_WORDS = """about after also and another are at before both but by each for from
    has have her his if in is it its no of on one only or other that the
    their them then there they this to two was were when which who with
    agli ai al alla alle anche con dai dal dalla dei del della delle dopo
    due ed gli il in invece la le lo ma nel nella non per più prima se
    solo sono su un una"""
_SKIP = frozenset(_FUNCTION_WORDS.split())


def window(lines, selected):
    """Expand a narrow match by one sentence on either side, merging overlaps."""
    if not selected or len(selected) >= len(lines):
        return ()
    indexes = sorted(
        {i for n in selected for i in (n - 2, n - 1, n) if 0 <= i < len(lines)}
    )
    if len(indexes) >= len(lines) or len(indexes) > 12:
        return ()
    result = tuple(lines[i] for i in indexes)
    return result if sum(map(len, result)) <= 1200 else ()


def references(sentences):
    """Index repeated text across distinct sources. Return bounded exact spans."""
    terms = defaultdict(list)
    for source, lines in enumerate(sentences, 1):
        for number, line in enumerate(lines, 1):
            for token in dict.fromkeys(_TERM.findall(line)):
                if 2 <= len(token) <= 48 and token.casefold() not in _SKIP:
                    terms[token].append((source, number))
    shared = {
        token: refs
        for token, refs in terms.items()
        if 2 <= len(refs) <= 8 and refs[0][0] != refs[-1][0]
    }
    # Prefer identifiers and rare names over repeated generic nouns.
    ranked = sorted(
        shared,
        key=lambda t: (
            not any(c.isdigit() for c in t),
            not t[0].isupper(),
            len(shared[t]),
            -len(t),
            t,
        ),
    )
    return {t: shared[t] for t in ranked[:12]}


def linked_evidence(sentences):
    """An extractive cross-reference list with a hard cap on repeated text."""
    # Different mentions can connect the same passages. Keep those
    # relationships together without amplifying the evidence by repetition.
    groups = defaultdict(list)
    for term, refs in references(sentences).items():
        groups[tuple(refs)].append(term)
    result = []
    remaining = 1200
    for refs, terms in groups.items():
        matches = [(s, n, sentences[s - 1][n - 1]) for s, n in refs]
        cost = sum(map(len, terms)) + sum(len(line) for _, _, line in matches)
        if cost > remaining:
            continue
        result.append({"mentions": terms, "passages": matches})
        remaining -= cost
        if len(result) == 5:
            break
    return result


_ANSWER_LINE = re.compile(r"^(?:answer|risposta)\s*:[ \t]*(.+)$", re.IGNORECASE)
_CODE = re.compile(r"(?<![\w-])[\w-]{2,40}(?![\w-])")
_CITE = re.compile(
    r"\b(?:cite|cita|citate|citando|indica le fonti|include citations)\b", re.IGNORECASE
)
_FILE = re.compile(
    r"(?<![\w./\\-])[\w][\w-]{0,63}\.(?:csv|tsv|json|txt|md|log)\b", re.IGNORECASE
)


def conclusion(value):
    """Extract one labelled, terminal conclusion. Never scan prose for a winner."""
    lines = value.strip().splitlines()
    if not lines:
        return ""
    last = _ANSWER_LINE.fullmatch(lines[-1].strip())
    if not last and len(lines) == 1:
        return value
    if not last or any(_ANSWER_LINE.fullmatch(line.strip()) for line in lines[:-1]):
        return ""
    return last[1].strip()


def needs_citations(question):
    return bool(_CITE.search(question))


def cite_all(question):
    return bool(
        re.search(
            r"\b(?:cite (?:all|both|each|the (?:files|documents|sources))|"
            r"cita (?:tutt[ei]|entramb[ei]|ciascun[oa]?|i (?:file|documenti)|le fonti))\b",
            question,
            re.IGNORECASE,
        )
    )


def citations_supported(question, answer, names):
    if not needs_citations(question):
        return True
    cited = set(_FILE.findall(answer))
    if not cited or not cited.issubset(names):
        return False
    return not cite_all(question) or cited == set(names)


def codes(field, records):
    """Find literal alphanumeric identifiers. Never manufacture an answer."""
    if field.casefold().split()[-1] not in {"code", "codice", "id"}:
        return ()
    values = {
        t
        for r in records
        for t in _CODE.findall(r["text"])
        if any(c.isdigit() for c in t) and any(c.isalpha() for c in t)
    }
    return tuple(sorted(values)) if 2 <= len(values) <= 16 else ()


def _literal(text):
    # Prevent a line break in a document from creating a new record or an
    # instruction section. The caller passes only bounded, untrusted text.
    if len(text.splitlines()) != 1 or any(c in text for c in "\r\n"):
        return json.dumps(text)
    return text


def perspective(request, review):
    """Vary the evidence presentation, never the underlying source set."""
    question = request["question"].rstrip(".?") + "?"
    records = request["records"]
    field = request["field"]
    if not request["retry"]:
        focus = "Check the question against every source. Distinguish rules from exceptions, proposals from approvals and previous assignments from current ones."
        data = "\n".join(f"{r['source']}: {_literal(r['text'])}" for r in records)
        output = (
            "Write a short justification using the decisive facts. End with a separate line ANSWER: followed only by the exact "
            + field
            + " from the sources."
        )
    else:
        # Keep original source order and labels when the question names a
        # document. Otherwise reduce anchoring on the filenames by replacing
        # them with their stable ordinal positions.
        named = any(r["source"] in question for r in records)
        numbered = list(enumerate(records, 1))
        if review and not request["unknown"]:
            data = "\n\n".join(
                f"Document {i + 1}:\n"
                + (r["source"] + ": " if named else "")
                + _literal(r["text"])
                for i, r in enumerate(records)
            )
            focus = "Use the documents to answer the question. Follow relationships and apply exceptions to the specific person, item or event asked about. Return only the answer."
            output = (
                "Reply with the "
                + field
                + " alone, exactly as written. Do not output an explanation or label."
            )
            return focus, question + "\n\n" + data + "\n\n" + question + "\n" + output
        data = "\n\n".join(
            f"{i}. " + (r["source"] + ": " if named else "") + _literal(r["text"])
            for i, r in numbered
        )
        if review:
            focus = "An option requires explicit confirmation in the documents. Consider the authority of each speaker and exclude every deferred or merely proposed choice."
            output = "Reply with one exact " + field + " and no other text."
        else:
            focus = "Use exact evidence from all the sources to resolve the question. Follow the links between records."
            output = (
                "Identify the decisive facts in order, then give one final answer. Format:\nFacts: (one short sentence)\nANSWER: (only the "
                + field
                + " exactly as written)"
            )
    if not request["retry"] and (identifiers := codes(field, records)):
        data += "\nIdentifiers in the text: " + ", ".join(identifiers)
    if request["unknown"]:
        output += (
            " Unless the authorized decision is explicitly confirmed, answer UNKNOWN."
        )
    return focus, data + "\n\n" + question + "\n" + output
