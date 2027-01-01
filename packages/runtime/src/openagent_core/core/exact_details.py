"""Exact names that a recap left out, copied from the conversation by code.

A summary keeps the meaning and often loses the one string that cannot be
rephrased: a path, an order number, an error code. List those with a few words
around them, so the next turn can use them or search the stored history for
them. Nothing here is generated, and nothing that looks like a credential is kept.
"""

from __future__ import annotations

import re

from ..stream.presentation import mask_assistant_content

LIMIT = 24
AROUND = 70
HEADER = "Exact details from the earlier conversation:"
_NAME = re.compile(
    r"https?://[^\s<>\"'`|)\]]+"  # links
    r"|(?<![\w/])(?:~|\.{1,2})?/?(?:[\w.@+-]+/)+[\w.@+-]*[\w]"  # paths
    r"|(?<![\w.])[\w-]+\.(?:[A-Za-z]{2,5}\d?)\b(?!\()"  # file names
    r"|(?<![\w-])(?=[\w.:#-]*\d)(?=[\w.:#-]*[A-Za-z])[A-Za-z0-9#][\w.:#-]{2,38}[\w]"  # codes with letters and digits
    r"|(?<![\w-])[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+"  # CONSTANT_NAMES
)
# Measures, "and/or", and a plain word with a small number such as "step-2".
_ORDINARY = re.compile(r"\d+(?:st|nd|rd|th|am|pm|h|ms|s|m|km|kg|g|cm|mm|px|x|k|gb|mb|kb)|(?:and|or|e|i)/\w+|\w/\w|(?-i:[a-z]{3,})-\d{1,2}", re.IGNORECASE)
# Leave out the whole line: a missing detail can be looked up, a leaked key cannot be undone.
_SECRET = re.compile(
    r"passw|\bpwd\b|secret|token|bearer|credential|api[ _-]?key|private key|authorization"
    r"|\b(?:sk|pk|rk|ghp|gho|xox[abp]|AKIA|eyJ)[-_A-Za-z0-9]{6}|://[^\s/]*@|://\S*[?#]|[A-Za-z0-9_+/=-]{41,}",
    re.IGNORECASE,
)


def _names(text):
    for match in _NAME.finditer(text):
        name = match[0].rstrip(".,:;-")
        if len(name) > 3 and not _ORDINARY.fullmatch(name):
            yield name, match.start(), match.start() + len(name)


def missing(blocks: list[str], summary: str) -> list[str]:
    """One line per exact name of the conversation that the summary does not contain."""
    known = summary.casefold()
    found: dict[str, tuple[int, int, str]] = {}
    order = 0
    for block in blocks:
        source = 1
        for line in block.splitlines():
            if line.startswith(("User: ", "Assistant: ", "Tool (")):
                source = 0 if line.startswith("Tool (") else 1
            for name, start, stop in _names(line):
                order += 1
                key = name.casefold()
                if key in known:
                    continue
                left, right = max(0, start - AROUND), min(len(line), stop + AROUND)
                around = line[left:right].strip()
                around = ("…" if left else "") + around + ("…" if right < len(line) else "")
                old = found.get(key)
                # What a person or the assistant said matters more than tool
                # output. The latest mention carries the current state.
                if old is None or source >= old[0]:
                    found[key] = (source, order, around)
    ranked = sorted(found.values(), key=lambda row: row[:2], reverse=True)
    lines: dict[str, int] = {}
    for _, position, around in ranked:
        if len(lines) < LIMIT and not _SECRET.search(around) and mask_assistant_content(around) == around:
            lines.setdefault(around, position)
    return sorted(lines, key=lines.get)


def with_exact_details(summary: str, blocks: list[str]) -> str:
    if not summary or not (lines := missing(blocks, summary)):
        return summary
    return summary.rstrip() + "\n\n" + HEADER + "\n" + "\n".join("- " + line for line in lines)
