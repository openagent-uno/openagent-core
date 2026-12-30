"""Literal vault reminder shared by prompt assembly, steering and presentation."""
import re

# Uses the same tool names and rules as the vault module's prompt blocks.
_REMINDER_TEMPLATE = (
    "[Memory checkpoint (turn {n}): ALWAYS save what matters. Before "
    "replying, save to the memory vault (vault_patch_note for an existing "
    "note, vault_write_note for a new one) anything this conversation taught "
    "you that is not there yet: preferences, corrections, decisions, facts, "
    "names, deadlines, gotchas, completed tasks. Search first with "
    "vault_search to avoid duplicates, and link related notes with real "
    "[[wikilinks]]. Saving is the default and every change is "
    "version-controlled, so write freely.]"
)


_CHECKPOINT = re.compile(re.escape(_REMINDER_TEMPLATE + "\n\n").replace(re.escape("{n}"), r"[1-9][0-9]*"))


def after_checkpoint(value: str) -> str:
    """Recognize the complete runtime template, including its separator."""
    match = _CHECKPOINT.match(value)
    return value[match.end():] if match else value


_START, _REST = _REMINDER_TEMPLATE.split("{n}")
_TURN = re.compile(r"[1-9][0-9]{0,18}")


class CheckpointFilter:
    """Strip only an exact leading reminder, including across provider deltas.

    Hold at most one template plus a bounded turn number. Other bracketed
    prose and tool markers pass through as soon as the prefix differs.
    """

    def __init__(self):
        self.pending = ""
        self.finished = False

    def feed(self, text: str, *, final: bool = False) -> str:
        if self.finished:
            return text
        value = self.pending + text
        self.pending = ""
        if value.startswith(_START):
            turn = _TURN.match(value, len(_START))
            if turn:
                prefix = _START + turn.group() + _REST + "\n\n"
                if value.startswith(prefix):
                    self.finished = True
                    return value[len(prefix):]
                if not final and prefix.startswith(value):
                    self.pending = value
                    return ""
        if not final and _START.startswith(value):
            self.pending = value
            return ""
        self.finished = True
        return value
