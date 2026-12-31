"""A private inbox derived from current records. Never retain the underlying feed."""

from __future__ import annotations

import time
from uuid import uuid4

from ..learning.preferences import PreferenceStore
from ..learning.procedure_store import digest
from . import files, methods
from .store import Conflict


async def remind(room, label, due, *, repeat=0):
    if (
        type(due) is not int
        or not 0 < due < 4102444800
        or type(repeat) is not int
        or repeat not in (0, 86400, 604800)
        or not isinstance(label, str)
        or not label.isprintable()
        or not 1 <= len(label.strip()) <= 180
    ):
        raise ValueError("Invalid reminder")
    return await room.change(
        "reminder",
        uuid4().hex,
        "",
        lambda _: {"label": label.strip(), "due": due, "repeat": repeat},
    )


async def complete(room, key, revision, *, remove=False):
    def apply(row):
        if not row:
            raise LookupError("Unknown reminder")
        if not row["repeat"] or remove:
            return None
        period = row["repeat"]
        return dict(
            row,
            due=row["due"]
            + period * max(1, 1 + (int(time.time()) - row["due"]) // period),
        )

    return await room.change("reminder", key, revision, apply)


async def acknowledge(room, tokens):
    if not isinstance(tokens, list) or not 1 <= len(tokens) <= 128:
        raise ValueError("Invalid selection")
    valid = {item["id"] for item in (await snapshot(room))["inbox"]}
    if any(type(t) is not str or t not in valid for t in tokens):
        raise Conflict("Inbox has changed")
    old = await room.rows("brief", "seen")
    return await room.change(
        "brief",
        "seen",
        old[0]["revision"] if old else "",
        lambda row: {
            "tokens": list(dict.fromkeys((row or {}).get("tokens", []) + tokens))[-256:]
        },
    )


async def snapshot(room, *, now=None, signals=()):
    """Rebuild on app focus and refresh. External signals must already be audience-filtered."""
    now = int(time.time()) if now is None else now
    await room.require()
    paused = await PreferenceStore(room.db).paused(room.ctx)
    seen = await room.rows("brief", "seen")
    hidden = set(seen[0]["tokens"]) if seen else set()
    inbox, library, groups = [], [], {}

    def add(kind, key, revision, title, priority=1):
        token = digest(f"{kind}:{key}:{revision}")
        if token not in hidden:
            inbox.append(
                {
                    "id": token,
                    "kind": kind,
                    "key": key,
                    "title": title,
                    "priority": priority,
                }
            )

    reminders = sorted(await room.rows("reminder"), key=lambda r: r["due"])
    for row in reminders:
        if row["due"] <= now:
            add("due", row["id"], row["revision"], row["label"], 0)
    for row in await room.rows("method"):
        if row["state"] == "dismissed":
            continue
        info = methods.health(row, now)
        library.append(
            {
                k: row[k]
                for k in (
                    "id",
                    "title",
                    "revision",
                    "active",
                    "previous",
                    "draft",
                    "state",
                    "source",
                )
            }
            | {"health": info}
        )
        if paused:
            continue
        if row["draft"]:
            add(
                "repeated" if info["examples"] >= 2 else "proposal",
                row["id"],
                methods.fingerprint(row["draft"]),
                row["title"],
            )
        if row["active"]:
            if row["state"] in {"active", "pinned"}:
                groups.setdefault(methods.fingerprint(row["active"]), []).append(row)
            if info["failures"] >= 2:
                add(
                    "rollback" if row["previous"] else "errors",
                    row["id"],
                    digest(str(info["failures"]) + methods.fingerprint(row["active"])),
                    row["title"],
                    0,
                )
            elif info["stale"] and row["state"] != "pinned":
                add(
                    "archived" if row["state"] == "archived" else "stale",
                    row["id"],
                    str(row["last_used"]),
                    row["title"],
                    2,
                )
    for group in groups.values():
        if len(group) > 1:
            add(
                "similar",
                group[0]["id"],
                digest(str(sorted(r["id"] for r in group))),
                " · ".join(sorted(r["title"] for r in group))[:260],
                2,
            )
    docs = await room.rows("file")
    for row in docs:
        if row["watch"] and row["versions"][0]["id"] != row["baseline"]:
            add("changed", row["id"], row["versions"][0]["id"], row["name"])
    from .evidence import validate
    from .plans import public
    from .teams import public as team_view

    teams = []
    for row in await room.rows("team"):
        try:
            await validate(room, row)
        except Exception:  # noqa: BLE001 - unavailable source must fail closed
            teams.append(
                {
                    "id": row["id"],
                    "revision": row["revision"],
                    "title": "Source unavailable",
                    "state": "unavailable",
                    "tasks": [],
                    "context": "",
                    "strategy": "sources",
                    "spent": row["spent"],
                    "budget": row["budget"],
                }
            )
        else:
            teams.append(team_view(row, now))
    for item in teams:
        if item["state"] in {"interrupted", "blocked", "review", "exhausted"}:
            add(item["state"], item["id"], item["revision"], item["title"], 0)
    plans = []
    for row in await room.rows("plan"):
        item = public(row, now)
        plans.append(item)
        if item["state"] in {"interrupted", "blocked", "review", "exhausted"}:
            add(item["state"], row["id"], row["revision"], row["title"], 0)
    for kind, key, revision, title in signals:
        add(kind, key, revision, title)
    preferences = await room.rows("automation", "teams")
    allowed = room.agent.config.get("automatic_teams", True) is True
    await room.require()
    return {
        "automation": {
            "enabled": allowed and (not preferences or preferences[0]["enabled"]),
            "available": allowed,
            "budget": room.agent.config.get("automatic_team_budget", 17),
            "revision": preferences[0]["revision"] if preferences else "",
        },
        "paused": paused,
        "generated": now,
        "inbox": sorted(inbox, key=lambda i: i["priority"])[:128],
        "methods": library,
        "reminders": reminders,
        "files": [files.summary(row) for row in docs],
        "teams": teams,
        "plans": plans,
    }


async def control(room, request):
    """Exact private controls. No model, time-zone guessing or external delivery."""
    import re

    from ..runtime import guard_current_publication

    if request.attachments or request.steer_run_id:
        return None
    text = request.input.strip()
    from .teams import launch_from_chat

    launch = await launch_from_chat(room, request)
    if launch is not None:
        return launch
    command = text.casefold().rstrip(".?!")
    if command in {
        "il mio briefing",
        "mostra il mio briefing",
        "my briefing",
        "show my briefing",
    }:
        data = await snapshot(room)
        items = data["inbox"]
        tokens = [item["id"] for item in items]

        async def live():
            current = await snapshot(room)
            if tokens != [item["id"] for item in current["inbox"]]:
                raise PermissionError("Briefing changed")

        guard_current_publication(live)
        italian = "mio" in command
        if not items:
            return "Nessuna novità." if italian else "Nothing pending."
        # Reminders and filenames are arbitrary text. Never emit inline media,
        # links, instructions or file contents into the conversation history.
        counts = {}
        for item in items:
            key = item["kind"]
            counts[key] = counts.get(key, 0) + 1
        groups = (
            ("Promemoria" if italian else "Due", ("due",)),
            ("File modificati" if italian else "Changed files", ("changed",)),
            (
                "Piani" if italian else "Plans",
                ("interrupted", "blocked", "review", "exhausted"),
            ),
        )
        other = len(items)
        lines = []
        for label, kinds in groups:
            n = sum(counts.get(k, 0) for k in kinds)
            if n:
                lines.append(f"{label} · {n}")
                other -= n
        if other:
            lines.append(("Metodi" if italian else "Methods") + f" · {other}")
        return "\n".join(lines) + (
            "\nApri Memoria per i dettagli."
            if italian
            else "\nOpen Memory for details."
        )
    match = re.fullmatch(
        r"(ricordami tra|remind me in) ([1-9]\d{0,3}) (minut[io]|minutes?|or[ae]|hours?)[: ]+(.{2,180})",
        text,
        re.IGNORECASE,
    )
    if not match:
        return None
    from .methods import clean

    language, quantity, unit, label = match.groups()
    italian = language.casefold().startswith("ricordami")
    scale = 60 if unit.casefold().startswith("min") else 3600
    try:
        # A run ID is stable across retries, scoped by the owner and project.
        key = digest(request.run_id)
        label = clean(label)
        await room.change(
            "reminder",
            key,
            "",
            lambda _: {
                "label": label,
                "due": int(time.time()) + scale * int(quantity),
                "repeat": 0,
            },
            from_chat=True,
        )
        guard_current_publication(room.require)
    except (ValueError, PermissionError):
        return "Promemoria non salvato." if italian else "Reminder not saved."
    return (
        "Promemoria salvato nel briefing privato."
        if italian
        else "Saved to your private briefing."
    )
