"""Read a long private source in bounded pages without losing or inventing text.

A page is a range of passages in one pinned snapshot. The board keeps the source
stamp and content hash, so a page number has no meaning for another revision,
session or authorization. Nothing here is exposed to a model as a cursor.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass

from .reading import _SKIP, _TERM

PAGE = 4000
WIDTH = 60
SHORT = 80
MAX_PAGES = 22
MAX_CALLS = 49
EVIDENCE = 16000
# A word is rare up to RARE passages. At most SHARED passages are added for it.
RARE = 4
SHARED = 12
_PIECE = 1000
_SENTENCE = re.compile(r"\n+|(?<=[.!?;])\s+")


class TooLarge(ValueError):
    """The complete source cannot be checked within the hard limits."""


@dataclass(frozen=True)
class Page:
    source: int
    start: int
    stop: int
    number: int
    total: int


def passages(text):
    """Every passage in order. A very long line is divided at whitespace."""
    result = []
    limit = _PIECE if is_long(text) else PAGE
    for line in (s.strip() for s in _SENTENCE.split(text)):
        while len(line) > limit:
            cut = line.rfind(" ", limit // 2, limit)
            cut = cut if cut > 0 else limit
            result.append(line[:cut].strip())
            line = line[cut:].strip()
        if line:
            result.append(line)
    return tuple(result)


def is_long(text):
    return len(text) > PAGE or sum(
        bool(s.strip()) for s in _SENTENCE.split(text)
    ) > SHORT


def layout(sources, sentences):
    """One page per short source. Long sources overlap by one passage."""
    pages = []
    for source, (text, lines) in enumerate(zip(sources, sentences, strict=True)):
        if not is_long(text):
            pages.append(Page(source, 0, len(lines), 1, 1))
            continue
        ranges, start = [], 0
        while start < len(lines):
            stop, size = start, 0
            while (
                stop < len(lines)
                and stop - start < WIDTH
                and (stop == start or size + len(lines[stop]) <= PAGE)
            ):
                size += len(lines[stop])
                stop += 1
            ranges.append((start, stop))
            if stop == len(lines):
                break
            # The repeated passage keeps a qualification beside its subject.
            start = stop - 1 if stop - start > 1 else stop
        pages.extend(
            Page(source, a, b, n, len(ranges)) for n, (a, b) in enumerate(ranges, 1)
        )
    if len(pages) > MAX_PAGES:
        raise TooLarge("Use fewer or shorter documents")
    return tuple(pages)


def calls(count):
    """Two calls per page, three for the answer, and room for a retry of each kind."""
    return min(MAX_CALLS, 2 * count + 3 + 5)


def _linked(sentences, long, selected):
    """Passages that share a rare name or code with one already selected.

    A reader of one page cannot know that a name on it matters because of
    another page. Follow exact spellings only, and only while they are rare.
    """
    where = defaultdict(set)
    common = {
        token
        for lines in sentences
        for line in lines
        for token in _TERM.findall(line)
        if token[0].islower()
    }
    for source, lines in enumerate(sentences):
        for i, line in enumerate(lines):
            for token in _TERM.findall(line):
                coded = any(c.isdigit() for c in token) and any(
                    c.isalpha() for c in token
                )
                if len(token) > 1 and (coded or token[0].isupper()):
                    if token.casefold() not in _SKIP and token.casefold() not in common:
                        where[token].add((source, i))
    found = set(selected)
    for _ in range(2):
        found |= {
            spot
            for spots in where.values()
            if len(spots) <= 4 and spots & found
            for spot in spots
            if spot[0] in long
        }
    return found


def _shared(sentences, long, selected, question):
    """Passages that repeat a rare ordinary word of a selected one or the question.

    "Fed by whoever runs the greenhouse" on one page needs "Kim runs the
    greenhouse" on another, and neither reader can see that. This follows one
    step only and keeps the few passages with the most words in common.
    """
    where = defaultdict(set)
    for source, lines in enumerate(sentences):
        for i, line in enumerate(lines):
            for token in _TERM.findall(line):
                word = token.casefold()
                if len(word) > 4 and word.isalpha() and word not in _SKIP:
                    where[word].add((source, i))
    asked = {w.casefold() for w in _TERM.findall(question)}
    score = defaultdict(int)
    for word, spots in where.items():
        if len(spots) <= RARE and (word in asked or spots & selected):
            for spot in spots - selected:
                if spot[0] in long:
                    score[spot] += 1
    return set(sorted(score, key=lambda s: (-score[s], s))[:SHARED])


def evidence(sources, sentences, selected, question=""):
    """Passages for the final answer. Short sources always stay complete.

    Drop only the added context when the evidence is too large. Never drop a
    passage that a reader selected.
    """
    long = {i for i, text in enumerate(sources) if is_long(text)}
    fixed = {
        (i, n)
        for i, lines in enumerate(sentences)
        if i not in long
        for n in range(len(lines))
    }
    selected = {s for s in selected if s[0] in long}

    def size(spots):
        return sum(len(sentences[i][n]) for i, n in spots)

    linked = _linked(sentences, long, selected | fixed) if long else set()
    shared = _shared(sentences, long, selected | fixed, question) if long else set()
    near = {
        (i, m)
        for i, n in selected | {s for s in linked if s[0] in long}
        for m in (n - 1, n, n + 1)
        if 0 <= m < len(sentences[i])
    }
    for choice in (near | linked | shared, linked | shared, linked, selected):
        chosen = fixed | selected | {s for s in choice if s[0] in long}
        if size(chosen) <= EVIDENCE:
            return tuple(sorted(chosen))
    raise TooLarge("Ask a narrower question")


def excerpt(lines, numbers):
    """Original passages in order, with a visible mark where text was left out."""
    if not numbers:
        return "No relevant passage was found in this document."
    parts, last = [], -1
    for n in numbers:
        if n != last + 1:
            parts.append("…")
        parts.append(lines[n])
        last = n
    if last != len(lines) - 1:
        parts.append("…")
    return " ".join(parts)
