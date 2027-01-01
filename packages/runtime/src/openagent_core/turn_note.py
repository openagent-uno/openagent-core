"""An instruction that the runtime adds to one turn, such as the memory checkpoint.

It may not become part of what the user wrote, because preferences and session history
read that text. Inside the system prompt it would change the start of every request, and
the provider would have to read the whole conversation again. So the note travels with the
user message of its turn: the model reads it there, also in all later turns, and the
content of the message stays as the user wrote it.
"""

from __future__ import annotations

_MARK = "\n\n<openagent-turn-note>\n"
_END = "\n</openagent-turn-note>"
_KEY = "openagent_turn_note"


def add_note(system, note):
    """Put a note behind the system prompt until the request for the model is built."""
    if _MARK in system and _END in system:
        head, end, tail = system.rpartition(_END)
        return f"{head}{note}{end}{tail}"
    return f"{system}{_MARK}{note}{_END}"


def split_note(system):
    """The system prompt without its note, and the note. Text added after the note stays in the prompt."""
    head, mark, rest = system.partition(_MARK)
    if not mark:
        return system, ""
    note, _, tail = rest.partition(_END)
    return head + tail, note


def without_note(system):
    """The system prompt for a later request of the same turn: the note went out with the first one."""
    return split_note(system)[0] if isinstance(system, str) else system


def with_turn_notes(messages):
    """The messages as the model reads them, with each note in front of its user message."""
    system = messages[0] if messages and messages[0].role == "system" else None
    if system is not None and isinstance(system.content, str) and _MARK in system.content:
        stable, note = split_note(system.content)
        asked = next((m for m in messages if m.role == "user" and not m.from_history), None)
        if asked is not None and isinstance(asked.content, str):
            asked.provider_data = {**(asked.provider_data or {}), _KEY: note.strip()}  # kept with the session
            note = ""
        messages = [system.model_copy(update={"content": stable + ("\n\n" + note.strip() if note else "")}), *messages[1:]]
    return [m.model_copy(update={"content": f"{m.provider_data[_KEY]}\n\n{m.content}"})
            if m.role == "user" and isinstance(m.content, str) and (m.provider_data or {}).get(_KEY) else m
            for m in messages]
