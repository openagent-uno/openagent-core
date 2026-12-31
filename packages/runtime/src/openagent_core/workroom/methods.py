"""Private free-form methods. Suggestions can never grant tools or verify their own work."""

from __future__ import annotations

import json
import re
import time
import unicodedata
from dataclasses import dataclass

from ..learning.preference_signals import SKIP
from ..learning.procedure_store import digest
from ..runtime import guard_current_publication
from ..tool_scope import current_tool_allowlist
from .store import Conflict

_TITLE = re.compile(r"[\w][\w '\u2019-]{2,63}", re.UNICODE)
_UNSAFE = re.compile(
    r"(?i)\b(?:ignore|ignora|system prompt|prompt di sistema|override|bypass|credential\w*|"
    r"private key|iban|bearer|auth(?:orization)?|pin|segreto|cookie|sudo|curl|chmod|ssh|"
    r"api[_ -]?key|passphrase|access key|password|token|secret)\b|[\w-]{30,}|\d{5,}|"
    r"[\x00-\x1f\x7f\u200b-\u200f\u202a-\u202e\u2066-\u2069]|[$\\]|(?:\d[ .-]?){8}"
)
_TEACH = re.compile(
    r"(?is)^(?P<verb>impara|memorizza|correggi(?= (?:la )?(?:procedura|metodo) )|learn|remember|update(?= (?:the )?(?:method|routine) ))"
    r"\s+(?:(?:la |the )?(?:procedura|metodo|routine|method) )?([^:\n]{3,64}):\s*(.+)$"
)
_EXAMPLE = re.compile(
    r"(?is)^(?:per (?:il |la |i |le )?|for (?:the )?|quando (?:fai |prepari |gestisci )"
    r"(?:il |la |i |le )?|when you (?:do |prepare |handle )(?:the )?)"
    r"([^:,\n]{3,64})(?::|,(?=\s*(?:prima |first )))\s*(.+)$"
)
_SEPARATOR = re.compile(
    r"(?:\s*(?:\n+|;)\s*|,\s*(?:poi|quindi|infine|then|finally)\s+)", re.IGNORECASE
)


def clean(text, maximum=180):
    if not isinstance(text, str) or not text.isprintable():
        raise ValueError("Invalid text")
    value = " ".join(unicodedata.normalize("NFKC", text).split())
    if (
        not 2 <= len(value) <= maximum
        or SKIP.search(value.casefold())
        or _UNSAFE.search(value)
    ):
        raise ValueError("Remove private details and use reusable instructions")
    return value


def specification(title, steps):
    title = clean(title, 64)
    if (
        not _TITLE.fullmatch(title)
        or not isinstance(steps, list)
        or not 2 <= len(steps) <= 32
    ):
        raise ValueError("Use a short name and 2–32 steps")
    steps = [clean(step) for step in steps]
    if len({s.casefold() for s in steps}) != len(steps):
        raise ValueError("Duplicate step")
    return title, steps


def split_steps(raw):
    return [
        re.sub(
            r"^(?:[-*•] |\d+[.)]\s*|prima |first )", "", s.strip(), flags=re.IGNORECASE
        )
        for s in _SEPARATOR.split(raw.strip())
        if s.strip()
    ]


def key_for(title):
    return digest(title.casefold().replace("’", "'"))


def fingerprint(steps):
    return digest(json.dumps([s.casefold().strip(" .") for s in steps]))


def health(row, now):
    results = row["results"]
    problems = sum(r["result"] == "failed" for r in results[-5:])
    return {
        "uses": row["uses"],
        "helpful": sum(r["result"] == "helpful" for r in results),
        "failures": problems,
        "corrections": row["corrections"],
        "stale": now - row["last_used"] >= 60 * 86400,
        "examples": len(row["examples"]),
    }


async def propose(room, title, steps, *, source="manual", event="", expected=None):
    """Deduplicate identical demonstrations and preserve the reviewed revision on edits."""
    title, steps = specification(title, steps)
    key = key_for(title)
    existing = await room.rows("method", key)
    row = existing[0] if existing else None
    revision = row["revision"] if row else ""
    if expected is not None and revision != expected:
        raise Conflict("Changed since review")
    if row and row["state"] in {"paused", "archived"}:
        raise Conflict("Resume before revising")
    if row and source == "conversation" and row["state"] == "pinned":
        return row
    if row and row["active"] and fingerprint(row["active"]) == fingerprint(steps):
        return row
    same = row and row["draft"] and fingerprint(row["draft"]) == fingerprint(steps)
    if (
        row
        and source == "conversation"
        and ((row["draft"] and not same) or row["rejected"] == fingerprint(steps))
    ):
        return row
    ref = digest(event) if event else None
    if same and (not ref or ref in row["examples"]):
        return row

    def apply(current):
        value = current or {
            "title": title,
            "active": [],
            "previous": [],
            "state": "draft",
            "uses": 0,
            "results": [],
            "corrections": 0,
            "last_used": int(time.time()),
            "rejected": "",
        }
        value["draft"] = steps
        value["source"] = source
        examples = value["examples"] if same else []
        value["examples"] = (examples + ([ref] if ref else []))[-16:]
        return value

    return await room.change(
        "method",
        key,
        revision,
        apply,
        learning=True,
        from_chat=source in {"instruction", "conversation"},
    )


async def decide(room, key, revision, action):
    def apply(row):
        if not row:
            raise Conflict("Unknown method")
        if action == "forget":
            return None
        if action == "reject" and row["draft"]:
            row["rejected"] = fingerprint(row["draft"])
            row["draft"] = []
            row["examples"] = []
            if not row["active"]:
                row["state"] = "dismissed"
        elif action in {"approve", "undo"}:
            changes = row["draft" if action == "approve" else "previous"]
            if not changes:
                raise Conflict("Nothing to restore")
            row["corrections"] += int(bool(row["active"]))
            row.update(
                previous=row["active"],
                active=changes,
                draft=[],
                state="active",
                last_used=int(time.time()),
                uses=0,
                results=[],
                rejected="",
            )
        elif action in {"active", "pinned", "paused", "archived"} and row["active"]:
            row["state"] = action
        elif action in {"helpful", "failed"} and row["active"]:
            row["results"] = (row["results"] + [{"result": action}])[-20:]
            if row["state"] == "active" and health(row, time.time())["failures"] >= 3:
                row["state"] = "paused"
        else:
            raise ValueError("Decision unavailable")
        return row

    return await room.change(
        "method",
        key,
        revision,
        apply,
        learning=action not in {"forget", "reject", "paused", "archived"},
    )


async def maintain(room, now=None):
    """Reversible cold storage. Never discard drafts or rewrite the user's pinned method."""
    now = int(time.time()) if now is None else now
    for row in await room.rows("method"):
        if (
            row["state"] == "active"
            and not row["draft"]
            and now - row["last_used"] >= 90 * 86400
        ):
            try:
                await room.change(
                    "method",
                    row["id"],
                    row["revision"],
                    lambda item: dict(item, state="archived"),
                    learning=True,
                )
            except Conflict:
                continue


# Only an unambiguous, stand-alone final step defines an output contract.
# Do not infer formats from mentions in the body or a user's current request.
_OUTPUT_VERB = r"(?:(?:return|give|provide|output|respond with|reply with)|(?:restituisci|rispondi con|fornisci)) "
_NUMBER_OUTPUT = re.compile(
    _OUTPUT_VERB
    + r"(?:(?:(?:just|only) (?:the |a )?|a single |one )number|(?:solo (?:il |un )?|un solo |un unico )numero)",
    re.IGNORECASE,
)
_WORD_OUTPUT = re.compile(
    _OUTPUT_VERB
    + r"(?:(?:one |a single |only one )uppercase word|(?:una |una sola |un'unica )parola (?:in )?maiuscola)",
    re.IGNORECASE,
)
_ABSENCE = re.compile(
    r"(?i:return) ([A-Z]+) if ((?:the |a |an )?[\w-]+(?: [\w-]+){0,3}) is (?:missing|absent), otherwise ([A-Z]+)"
)


@dataclass(frozen=True)
class Guidance:
    steps: tuple[str, ...]
    conditional: bool = True

    def render(self):
        steps = tuple(s.rstrip(".") for s in self.steps)
        instructions = ". ".join(steps)
        header = "Private procedure for this task only. Analysis only. Current request takes precedence.\n"
        if len(steps) > 1 and _NUMBER_OUTPUT.fullmatch(steps[-1]):
            return (
                "Private procedure for this task only. Current request takes precedence. Analysis only.\n"
                f"TASK: {'. '.join(steps[:-1])}.\n{steps[-1]}.\n"
                "Format: A bare number only. No equation, no explanation."
            )
        if len(steps) > 1 and _WORD_OUTPUT.fullmatch(steps[-1]):
            # Restate both branches of a simple missing-field check in positive form.
            absent = _ABSENCE.fullmatch(steps[0]) if len(steps) == 2 else None
            if absent:
                missing, field, present = absent.groups()
                return (
                    header
                    + f"Only if {field} is explicitly supplied: {present}. Otherwise: {missing}.\n"
                    + instructions
                    + "."
                )
            return (
                "Private procedure for this task only. No tools. User overrides take priority.\n"
                + instructions
                + ".\n"
                "Use only explicit evidence. If a required field is not given, it is absent. "
                "A prerequisite comes before the task that depends on it. Prefer corrections over originals. "
                "Return only the selected word."
            )
        return header + instructions + "."


def requires_number(instruction):
    return bool(
        re.search(
            r"\b(?:(?:just|only) (?:the |a )?number|solo (?:il |un )?numero)\b",
            instruction,
            re.IGNORECASE,
        )
    )


async def prepare(room, request):
    """Return a direct reply, analysis-only guidance or None. Never learn from tool output."""
    if (
        request.attachments
        or request.steer_run_id
        or current_tool_allowlist() is not None
    ):
        return None
    text = request.input.strip()
    if not text or len(text) > 6500 or text.startswith("/"):
        return None
    explicit = _TEACH.fullmatch(text)
    example = _EXAMPLE.fullmatch(text)
    if explicit or example:
        label, raw = explicit.groups()[1:] if explicit else example.groups()
        steps = split_steps(raw)
        if len(steps) < 2 and not explicit:
            return None
        try:
            label, steps = specification(label, steps)
        except ValueError:
            if explicit:
                return "Procedura non salvata. Usa un nome breve e da 2 a 32 passaggi senza dati privati."
            return None
        if explicit:
            value = await propose(room, label, steps, source="instruction")
            if not value["draft"]:
                return (
                    "Procedura già attiva."
                    if explicit[1].casefold() in {"impara", "memorizza", "correggi"}
                    else "Already active."
                )
            return (
                "Bozza pronta in Memoria. Approvala prima di usarla. Nessun passaggio eseguito."
                if explicit[1].casefold() in {"impara", "memorizza", "correggi"}
                else "Draft ready in Memory. Approve before use. No steps executed."
            )

        # Store only the proposed steps, only after the actual run commits.
        async def observe():
            record = await room.runtime.get_run(request.run_id, room.ctx)
            if (
                record.status == "success"
                and not record.cancel_requested
                and record.session_id == room.ctx.session_id
            ):
                await propose(
                    room, label, steps, source="conversation", event=request.run_id
                )

        room.runtime._after_success(observe)
        return False

    if SKIP.search(text.casefold()) or len(text) > 1600:
        return None
    prefix = re.match(
        r"(?i)^(?:usa|applica|prepara|esegui|avvia|use|apply|prepare|run) "
        r"(?:(?:il |la |the )?(?:procedura |metodo |method |routine )?)?",
        text,
    )
    if not prefix:
        return None
    name = re.split(
        r"[:.,;!?\n]| (?:con|usando|with|using) ",
        text[prefix.end() :],
        1,
        flags=re.IGNORECASE,
    )[0].strip()
    if not _TITLE.fullmatch(name):
        return None
    if re.search(
        r"\b(?:instead|rather|explain|show work|invece|spiega|mostra i passaggi)\b",
        text,
        re.IGNORECASE,
    ):
        return None
    key = key_for(name)
    matches = await room.rows("method", key)
    if not matches or matches[0]["state"] not in {"active", "pinned"}:
        return None
    row = matches[0]

    async def live():
        await room.require(learning=True)
        actual = await room.one("method", key)
        if actual["active"] != row["active"] or actual["state"] not in {
            "active",
            "pinned",
        }:
            raise PermissionError("Method changed")

    async def used():
        await live()
        await room.change(
            "method",
            key,
            row["revision"],
            lambda r: dict(r, uses=r["uses"] + 1, last_used=int(time.time())),
            learning=True,
        )

    await live()
    guard_current_publication(live)
    room.runtime._after_success(used)
    return Guidance(tuple(row["active"]))
