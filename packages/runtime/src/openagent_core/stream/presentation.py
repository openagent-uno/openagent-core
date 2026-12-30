"""Present assistant prose without tool progress or explicit password literals."""
from __future__ import annotations

import re
from typing import Any

from ..learning.checkpoint import after_checkpoint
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


_HEADERS = (
    "<openagent-turn-context>", "<session-id>", "[memory checkpoint (turn ",
    "private procedure for this task only.", "personal defaults for this user only.",
)
_HEADER = re.compile("|".join(map(re.escape, _HEADERS)), re.I | re.ASCII)
_PREFIXES = {h[:i] for h in _HEADERS for i in range(1, len(h))}
_LIMIT = max(map(len, _HEADERS)) - 1
WITHHELD = "The model returned internal context. Please retry."


def echoes_context(text: str) -> bool:
    return bool(_HEADER.search(text))


class ContextFilter:
    """Hold only an incomplete reserved header. Never resume after a match."""

    def __init__(self) -> None:
        self.pending = ""
        self.blocked = False

    def feed(self, text: str, *, final: bool = False) -> str:
        if self.blocked:
            return ""
        value = self.pending + text
        self.pending = ""
        if match := _HEADER.search(value):
            self.blocked = True
            return value[:match.start()]
        if not final:
            tail = value[-_LIMIT:].lower()
            for i, char in enumerate(tail):
                if char in "<p[" and tail[i:] in _PREFIXES:
                    self.pending = value[i - len(tail):]
                    return value[:i - len(tail)]
        return value


class AssistantCredentialFilter:
    """One per response. Emit immediately, keeping bounded syntax state only.

    The opening delimiter itself is safe to send. Count adjacent backticks
    across deltas so fenced examples and OA-UI blocks remain opaque. Mask
    from the first value character, even if a stream is interrupted.
    """

    def __init__(self) -> None:
        self._context = ContextFilter()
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
        # Storage cannot shift an unfinished prefix between different
        # messages. Keep the lookbehind for detection but never re-emit it.
        if self._context.blocked:
            return ""
        previous = len(self._context.pending)
        safe = self._context.feed(text)
        if self._context.blocked:
            text = safe[previous:] + (WITHHELD if safe or text else "")
        return self._credentials(text)

    def _credentials(self, text: str) -> str:
        return "".join(self._token(m.group()) for m in _TOKENS.finditer(text))


def mask_assistant_credentials(value: str) -> str:
    """Mask labeled password literals in assistant prose, preserving offsets."""
    value = after_checkpoint(value)
    if echoes_context(value):
        return WITHHELD
    if "`" not in value or "password" not in value.lower():
        return value
    return AssistantCredentialFilter().feed(value)


def mask_assistant_content(value: Any, *, scanner: AssistantCredentialFilter | None = None) -> Any:
    """Read-only variant for stored assistant strings and multipart text.

    A tool call separates messages but can interrupt one literal. Mark the
    word boundary without closing an open quote or changing any offsets.
    """
    if scanner is not None:
        scanner._credentials(" ")
    if isinstance(value, str):
        masked = scanner.feed(after_checkpoint(value)) if scanner else mask_assistant_credentials(value)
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
