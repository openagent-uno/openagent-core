"""Present assistant prose without tool progress or explicit password literals."""
from __future__ import annotations

import re
from typing import Any

from .content_parts import CONTENT_MARKER_PREFIXES


# The provider currently emits this exact progress sentence as response
# content. Strip it only at the public presentation boundary: inner streams
# still see activity, so a tool-only turn does not trigger a second generate.
_TOOL_PROGRESS = re.compile(
    r"(?<![\w.])[A-Za-z_][\w.-]*\([^\n]{0,500}?\) completed in \d+(?:\.\d+)?s\.\s*"
)


# Deliberately narrow: a standalone label introducing an inline literal.
# No guessing at high-entropy strings, filenames, code or arbitrary numbers.
_PASSWORD = re.compile(r"(?<![\w./-])password\b[ \t]{0,24}(?::[ \t]{0,24})?(?:\([ \t]{0,24})?\Z", re.I)
_TOKENS = re.compile(r"`+|[\n\[\]]|[^`\n\[\]]+")


class AssistantCredentialFilter:
    """One per response. Emit immediately, keeping bounded syntax state only.

    The opening delimiter itself is safe to send. Count adjacent backticks
    across deltas so fenced examples and OA-UI blocks remain opaque. Mask
    from the first value character, even if a stream is interrupted.
    """

    def __init__(self) -> None:
        self._tail = ""
        self._ticks = self._quote = 0
        self._secret = self._marker = False

    def _delimiter(self) -> None:
        if not self._quote:
            self._quote = self._ticks
            self._secret = self._quote == 1 and bool(_PASSWORD.search(self._tail))
        elif self._ticks == self._quote or self._ticks >= self._quote >= 3:
            self._quote = 0
            self._secret = False
        self._ticks = 0
        self._tail = ""

    def _token(self, token: str) -> str:
        if self._marker:
            if token == "]":
                self._marker = False
            return token
        if token[0] == "`":
            self._ticks += len(token)
            return token
        if self._ticks:
            self._delimiter()
        if token == "\n" and self._quote < 3:
            self._quote = 0
            self._secret = False
            self._tail = ""
        if self._quote:
            return "•" * len(token) if self._secret else token

        # Keep paths and structured transport markers untouched even when
        # their opening prefix straddles a delta boundary.
        if token == "[":
            self._tail = ""
        if (self._tail + token[:32]).startswith(CONTENT_MARKER_PREFIXES):
            self._marker = True
            self._tail = ""
        else:
            self._tail = (self._tail + token[-96:])[-96:]
        return token

    def feed(self, text: str) -> str:
        return "".join(self._token(m.group()) for m in _TOKENS.finditer(text))


def mask_assistant_credentials(value: str) -> str:
    """Mask labeled password literals in assistant prose, preserving offsets."""
    if "`" not in value or "password" not in value.lower():
        return value
    return AssistantCredentialFilter().feed(value)


def mask_assistant_content(value: Any, *, scanner: AssistantCredentialFilter | None = None) -> Any:
    """Read-only variant for stored assistant strings and multipart text.

    A tool call separates messages but can interrupt one literal. Mark the
    word boundary without closing an open quote or changing any offsets.
    """
    if scanner is not None:
        scanner.feed(" ")
    if isinstance(value, str):
        masked = scanner.feed(value) if scanner else mask_assistant_credentials(value)
        return value if masked == value else masked
    if not isinstance(value, list):
        return value
    result = value
    scanner = scanner or AssistantCredentialFilter()
    for i, part in enumerate(value):
        if isinstance(part, str):
            text = part
        elif isinstance(part, dict) and part.get("type", part.get("kind")) in (None, "text", "output_text"):
            text = part.get("text")
        else:
            continue
        if isinstance(text, str) and (masked := scanner.feed(text)) != text:
            if result is value:
                result = list(value)
            result[i] = masked if isinstance(part, str) else {**part, "text": masked}
    return result


def assistant_text(value: str, *, scanner: AssistantCredentialFilter | None = None) -> str:
    prose = _TOOL_PROGRESS.sub("", value)
    return scanner.feed(prose) if scanner else mask_assistant_credentials(prose)
