"""Pointers to sources that compaction moves out of the conversation.

A summary keeps what the model wrote about a file, but not the fact that a
precise revision was read or changed. Keep that fact as data beside the recap:
which source, through which exact tool, when, and a digest of what was seen.
Never keep source text or any other argument.

A pointer grants nothing. It survives a compaction only while its tool is still
discoverable and callable for the current identity, and it expires. The model
sees the list as a rendered notice, so an expired pointer disappears without a
rewrite. Every new read goes through normal authorization.

A recap can also repeat what a source said. Each pointer therefore lists the
recap lines that may come from its source. When the authorizer denies that
source, the next compaction leaves out those lines and the original results
before a model sees them. An outage is not a denial and removes no text.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from typing import Any

from ..contracts import ExecutionContext, ResourceRef

LIFETIME = 72 * 3600
LIMIT = 24
_KEYS = ("path", "file_path", "filename", "uri", "document_id", "file_id")
_CHANGES = re.compile(
    r"(?:^|_)(?:write|edit|patch|delete|remove|move|rename|create|update|append|save)(?:_|$)"
)
WITHHELD = "[Result withheld: access to this source has ended.]"
REMOVED = "[Some details were removed because access to their source has ended.]"
_WORD = re.compile(r"[^\W_]{3,}|\d+(?:[.,]\d+)*")
# Words of the recap itself. Any other word must come from the conversation.
_RECAP = frozenset(
    """the and for with from that this have has had was were are not but its into about then than also been will
    user assistant asked asks wants wanted requested request goal goals current state status pending next step steps
    task tasks done completed complete open question questions answer answered recap summary conversation context
    decision decisions rationale file files path paths outcome none further action required waiting
    che non con per del della dei delle degli una uno sono stato stata utente assistente chiesto richiesto obiettivo
    stato attuale prossimo passo attività completato completata domanda domande risposta riepilogo contesto decisione
    decisioni nessuna nessun""".split()
)
# One plain line. Queries and user information in a URI can carry a credential.
_SOURCE = re.compile(r"[^\s\x00-\x1f`\[\]<>?#@][^\x00-\x1f\x7f`\[\]<>?#@\u2028\u2029]{0,299}")


def _object(value: Any) -> dict:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (ValueError, RecursionError):
            return {}
    return value if isinstance(value, dict) else {}


def _plain(value: Any) -> str | None:
    from ..stream.presentation import mask_assistant_content

    if not isinstance(value, str) or not _SOURCE.fullmatch(value.strip()):
        return None
    value = value.strip()
    return value if mask_assistant_content(value) == value else None


def _calls(runs: list[dict[str, Any]]):
    """Successful calls that name one source, oldest first, with their result."""
    for run in runs or []:
        meta = run.get("metadata") or {}
        if meta.get("privacy_redacted") or meta.get("compaction"):
            continue
        messages = [m for m in run.get("messages") or [] if isinstance(m, dict) and not m.get("from_history")]
        results = {
            m.get("tool_call_id"): m
            for m in messages
            if m.get("role") == "tool" and not m.get("tool_call_error") and m.get("content")
        }
        for message in messages:
            for call in message.get("tool_calls") or []:
                result = results.get((call or {}).get("id"))
                function = (call or {}).get("function") or {}
                args = _object(function.get("arguments"))
                if result is None:
                    continue
                target: Any = str(function.get("name") or "")
                if isinstance(args.get("tool_ref"), str):
                    target, args = ("ref", args["tool_ref"]), _object(args.get("args"))
                elif isinstance(args.get("source_ref"), str) and isinstance(args.get("tool_name"), str):
                    target, args = ("name", args["source_ref"], args["tool_name"]), _object(args.get("args"))
                source = next((s for k in _KEYS if (s := _plain(args.get(k)))), None)
                if source is None:
                    continue
                content = result["content"]
                raw = content if isinstance(content, str) else json.dumps(content, sort_keys=True, default=str)
                seen = message.get("created_at") or run.get("created_at") or 0
                yield target, source, raw, int(seen), call.get("id")


async def _allowed(catalog: Any, context: ExecutionContext, source_id: str, name: str) -> bool:
    try:
        return bool(await catalog.authorizer.authorize(
            context, "tool.call", ResourceRef("tool", context.tenant_id, f"{source_id}/{name}"),
            audience=context.audience,
        ))
    except PermissionError:
        return False


async def _binding(catalog: Any, context: ExecutionContext, target: Any) -> tuple[str, str] | bool | None:
    """The logical tool that this identity can still find and call.

    False means that the authorizer denies the call. None means that the tool
    is unknown or unavailable, which says nothing about the permission.
    """
    try:
        if isinstance(target, str):
            from ..mcp.pool import _safe_prefix

            names = {
                (r.source_id, target[len(prefix):])
                for r in catalog._registrations_for_context(context)
                if target.startswith(prefix := _safe_prefix(r.source_id) + "_")
            }
            found = [await _binding(catalog, context, ("name", *n)) for n in sorted(names)]
            live = [f for f in found if f]
            return live[0] if len(live) == 1 else False if found and not live and False in found else None
        if target[0] == "ref":
            # A denied tool cannot be discovered, but its reference is still known here.
            registration, tool = catalog._refs.get(target[1]) or (None, None)
            if registration is None:
                return None
            source_id, name = registration.source_id, tool.name
        else:
            _, source_id, name = target
        if not await _allowed(catalog, context, source_id, name):
            return False
        await catalog.resolve_tool_ref(source_id, name, context)
        return source_id, name
    except (PermissionError, LookupError, RuntimeError, ValueError):
        return None


class Review:
    """Live access to every source that the folded runs used."""

    def __init__(self, runs: list[dict[str, Any]], now: int | None = None):
        self.runs, self.now = runs, int(time.time()) if now is None else now
        self.kept: dict[tuple[str, str], dict[str, Any]] = {}
        self.calls: dict[str, tuple[str, str]] = {}
        self.denied_calls: set[str] = set()
        self.denied: set[tuple[str, str]] = set()

    async def check(self) -> Review:
        """Without a live identity there are no pointers, and nothing is denied."""
        from ..runtime import current_execution_context, current_runtime

        runtime, context = current_runtime(), current_execution_context()
        catalog = getattr(runtime, "capabilities", None)
        if catalog is None or not isinstance(context, ExecutionContext):
            return self
        checked: dict[Any, Any] = {}

        async def live(target):
            if target not in checked:
                try:
                    checked[target] = await asyncio.wait_for(_binding(catalog, context, target), 5)
                except TimeoutError:
                    checked[target] = None
            return checked[target]

        for run in self.runs or []:
            for item in sources(run.get("metadata"), self.now):
                key = item["source_id"], item["source"]
                binding = await live(("name", item["source_id"], item["tool"]))
                if binding:
                    self.kept[key] = {k: v for k, v in item.items() if k != "lines"}
                elif binding is False:
                    self.denied.add(key)
        for target, source, raw, seen, call in _calls(self.runs):
            binding = await live(target)
            if binding is False:
                self.denied_calls.add(call)
            if not binding:
                continue
            key = binding[0], source
            self.calls[call] = key
            seen = min(seen or self.now, self.now)
            if seen + LIFETIME <= self.now:
                continue
            old = self.kept.pop(key, None)
            changed = bool(_CHANGES.search(binding[1])) or bool(old and old["changed"])
            self.kept[key] = {
                "source_id": binding[0], "tool": binding[1], "source": source, "changed": changed,
                "digest": hashlib.sha256(raw.encode()).hexdigest()[:16], "seen_at": seen, "expires_at": seen + LIFETIME,
            }
        return self

    def withhold(self, runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """The same runs without the results and recap lines of denied sources."""
        if not self.denied and not self.denied_calls:
            return runs
        result = []
        for run in runs:
            messages = run.get("messages") or []
            if (run.get("metadata") or {}).get("compaction"):
                gone = {
                    n for item in sources(run.get("metadata"), self.now)
                    if (item["source_id"], item["source"]) in self.denied for n in item.get("lines", ())
                }
                old = str(run.get("content") or "")
                new = _without(old, gone)
                run = {**run, "content": new, "messages": [
                    {**m, "content": new} if isinstance(m, dict) and m.get("content") == old else m for m in messages]}
            else:
                run = {**run, "messages": [
                    {**m, "content": WITHHELD}
                    if isinstance(m, dict) and m.get("role") == "tool" and m.get("tool_call_id") in self.denied_calls
                    else m for m in messages]}
            result.append(run)
        return result

    def finish(self, summary: str, before: Review) -> tuple[str, list[dict[str, Any]]]:
        """Bind recap lines to sources, and drop those of a grant that ended meanwhile."""
        safe, bags = set(_RECAP), {}
        for run in before.withhold(self.runs):
            if (run.get("metadata") or {}).get("compaction"):
                lines = str(run.get("content") or "").splitlines()
                # Line numbers refer to the stored recap, not to the reduced copy.
                stored = next((str(r.get("content") or "").splitlines() for r in self.runs
                               if r.get("run_id") == run.get("run_id")), lines)
                bound = set()
                for item in sources(run.get("metadata"), self.now):
                    key = item["source_id"], item["source"]
                    if key in before.denied:
                        continue
                    for n in item.get("lines", ()):
                        if n < len(stored) and stored[n] in lines:
                            bound.add(stored[n])
                            bags.setdefault(key, set()).update(_words(stored[n]))
                for line in lines:
                    if line not in bound:
                        safe |= _words(line)
                continue
            for m in run.get("messages") or []:
                if not isinstance(m, dict) or m.get("role") == "system" or m.get("from_history"):
                    continue
                key = before.calls.get(m.get("tool_call_id")) if m.get("role") == "tool" else None
                (bags.setdefault(key, set()) if key else safe).update(_words(m.get("content")))
            safe |= _words(run.get("content")) | _words(run.get("input"))
        origin: dict[tuple[str, str], list[int]] = {}
        known = set().union(*bags.values()) if bags else set()
        for n, line in enumerate(summary.splitlines()):
            open_words = _words(line) - safe
            for key, words in bags.items():
                # A word from nowhere can paraphrase any of the sources.
                if open_words & words or open_words - known:
                    origin.setdefault(key, []).append(n)
        ended = {key for call, key in before.calls.items() if call in self.denied_calls} | self.denied - before.denied
        gone = {n for key in ended for n in origin.get(key, ())}
        text = _without(summary, gone)
        order = [v for k, v in self.kept.items() if k not in ended]
        # Keep changed sources first when the list is full, then the most recent.
        ranked = sorted(range(len(order)), key=lambda i: (order[i]["changed"], order[i]["seen_at"], i), reverse=True)
        left = [n for n in range(len(summary.splitlines())) if n not in gone]
        moved = {n: i for i, n in enumerate(left)}
        rows = []
        for item in (order[i] for i in sorted(ranked[:LIMIT])):
            lines = [moved[n] for n in origin.get((item["source_id"], item["source"]), ()) if n in moved]
            rows.append({**item, **({"lines": lines} if lines else {})})
        return text, rows


def _words(value: Any) -> set[str]:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str) if value else ""
    return {w.casefold() for w in _WORD.findall(text)}


def _without(text: str, gone: set[int]) -> str:
    if not gone:
        return text
    return "\n".join([*(line for n, line in enumerate(text.splitlines()) if n not in gone), REMOVED])


def sources(metadata: Any, now: int | None = None) -> list[dict[str, Any]]:
    """Valid, unexpired pointers of one recap. Erased or malformed data yields nothing."""
    now = int(time.time()) if now is None else now
    rows = (metadata or {}).get("sources") if isinstance(metadata, dict) else None
    result = []
    for row in rows if isinstance(rows, list) else ():
        if (
            isinstance(row, dict)
            and all(isinstance(row.get(k), str) for k in ("source_id", "tool", "source", "digest"))
            and all(type(row.get(k)) is int for k in ("seen_at", "expires_at"))
            and type(row.get("changed")) is bool
            and all(type(n) is int and n >= 0 for n in row.get("lines") or ())
            and _SOURCE.fullmatch(row["source"])
            and now < row["expires_at"] <= row["seen_at"] + LIFETIME
        ):
            result.append(row)
    return result[:LIMIT]


def notice(metadata: Any, now: int | None = None) -> str:
    rows = sources(metadata, now)
    if not rows:
        return ""
    lines = [
        f"- {'changed' if r['changed'] else 'read'}: {r['source']} ({r['source_id']}/{r['tool']})"
        for r in rows
    ]
    return (
        "\n\n[Sources used before this summary. Their text is no longer in context and can have "
        "changed since. Read a source again before you rely on its details or edit it.\n"
        + "\n".join(lines) + "]"
    )
