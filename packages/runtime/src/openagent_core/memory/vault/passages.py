"""Block boundaries shared by the document index and authorized reads."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
import re

from .parser import split_frontmatter


BLOCK_ID = re.compile(r"[A-Za-z0-9._-]{1,128}")
_MARKER = re.compile(r"^<!-- block:([A-Za-z0-9._-]{1,128}) -->[ \t]*\r?$", re.MULTILINE)
_HEADING = re.compile(r"^#{1,6}[ \t]+([^\n]+)", re.MULTILINE)
_PASSAGE_CHARS = 1000


@dataclass(frozen=True, slots=True)
class Block:
    id: str
    title: str
    text: str


def document_blocks(content: str, title: str) -> Iterator[Block]:
    """Use explicit block identifiers or treat unmarked Markdown as one block."""
    _, body = split_frontmatter(content)
    markers = list(_MARKER.finditer(body))
    preamble = body[:markers[0].start()] if markers else body
    heading = _HEADING.search(preamble)
    label = (heading[1].strip() if heading else title)[:300]
    if not markers:
        yield Block("body", label, body.strip())
        return
    if len({marker[1] for marker in markers}) != len(markers):
        # An ambiguous marker must never widen a grant for a single block.
        # This also preserves arbitrary Markdown in older full-document vaults.
        yield Block("", label, body.strip())
        return
    for index, marker in enumerate(markers):
        end = markers[index + 1].start() if index + 1 < len(markers) else len(body)
        yield Block(marker[1], label, body[marker.end():end].strip())


def _sections(text: str) -> Iterator[str]:
    start = 0
    for heading in _HEADING.finditer(text):
        if heading.start() > start:
            yield text[start:heading.start()].strip()
        start = heading.start()
    yield text[start:].strip()


def _chunks(section: str) -> Iterator[str]:
    """Prefer paragraph, line and word boundaries in that order."""
    start = 0
    while len(section) - start > _PASSAGE_CHARS:
        end = start + _PASSAGE_CHARS
        minimum = start + _PASSAGE_CHARS // 2
        for delimiter in ("\n\n", "\n", " "):
            boundary = section.rfind(delimiter, minimum, end)
            if boundary >= minimum:
                end = boundary
                break
        chunk = section[start:end].strip()
        if chunk:
            yield chunk
        start = end
    tail = section[start:].strip()
    if tail:
        yield tail


def passages(content: str, title: str) -> Iterator[dict]:
    """Produce bounded, independently searchable excerpts from one revision."""
    for block in document_blocks(content, title):
        for section in _sections(block.text):
            heading = _HEADING.match(section)
            label = heading[1].strip()[:200] if heading else ""
            for index, excerpt in enumerate(_chunks(section)):
                prefix = [block.title]
                if index and label:
                    prefix.append(label)
                yield {
                    "block_id": block.id, "title": block.title, "excerpt": excerpt,
                    "search_text": "\n".join([*prefix, excerpt]).strip(),
                }
