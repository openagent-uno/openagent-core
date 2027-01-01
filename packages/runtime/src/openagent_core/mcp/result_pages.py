"""Model-facing pages over an already published structured tool result."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import secrets
from typing import Any

from openagent_core.capability_map import descriptor_target
from openagent_core.contracts import ResourceRef, SessionRef
from openagent_core.core.tool_output import max_tool_result_chars
from openagent_core.mcp.pagination import collection_page, page_character_budget
from openagent_core.read_convergence import result_cursors
from openagent_core.runtime import current_run_id, current_runtime

_PAGE_ITEMS = 20
_PIECE = 1_000
_NEARBY = 2
_PROVIDER_PAGING = {
    "next_cursor", "nextCursor", "next_page_token", "nextPageToken",
    "has_more", "hasMore", "pagination",
}
_MEDIA_FIELDS = {"images", "videos", "audios", "files"}
_MCP_MEDIA_FIELDS = {"image": "data", "audio": "data", "resource": "resource", "resource_link": "uri"}


def _structured_payload(value: Any) -> Any:
    if isinstance(value, dict):
        if value.get("isError") or value.get("child_session_id") or value.get("child_run_id"):
            return None
        if isinstance(value.get("mcp_result"), dict):
            if any(value.get(key) for key in _MEDIA_FIELDS):
                return None
            return _structured_payload(value["mcp_result"])
        blocks = value.get("content")
        if "structuredContent" in value or (
            isinstance(blocks, list) and blocks
            and all(isinstance(block, dict) and "type" in block for block in blocks)
        ):
            # Leave binary and resource blocks to the existing media presenter.
            if blocks and (
                not isinstance(blocks, list)
                or any(not isinstance(block, dict) or block.get("type") != "text" for block in blocks)
                or any(value.get(key) for key in _MEDIA_FIELDS)
            ):
                return None
            text = _structured_payload(blocks[0].get("text")) if blocks and len(blocks) == 1 else None
            structured = value.get("structuredContent")
            if structured is None:
                return text if isinstance(text, (dict, list)) else value
            if not blocks or text == structured or (
                isinstance(structured, dict) and set(structured) == {"result"}
                and text == structured["result"]
            ):
                return structured
            # Independent text may contain status or instructions. Keep it in
            # the projection instead of treating it as a redundant JSON echo.
            return value
    if isinstance(value, str) and value.lstrip().startswith(("[", "{")):
        try:
            return json.loads(value)
        except (ValueError, RecursionError):
            return None
    return value


def _lists(value: Any, path: tuple[str, ...] = ()):
    if isinstance(value, list):
        if not any(
            isinstance(item, dict) and isinstance(item.get("type"), str)
            and _MCP_MEDIA_FIELDS.get(item["type"]) in item
            for item in value
        ):
            yield path, value
    elif isinstance(value, dict) and not value.keys() & _PROVIDER_PAGING:
        for key, child in value.items():
            if key != "_meta" and isinstance(child, (list, dict)):
                yield from _lists(child, (*path, key))


def _texts(value: Any, path: tuple = ()):
    """Long texts at any depth. They are read in pages only if the result is too large."""
    if isinstance(value, str):
        if len(value) > page_character_budget():
            yield path, value
    elif isinstance(value, (list, dict)):
        for key, child in (value.items() if isinstance(value, dict) else enumerate(value)):
            if key != "_meta":
                yield from _texts(child, (*path, key))


def _pieces(text: str) -> list[str]:
    """Whole lines, or parts of a very long line. Together they are the exact text."""
    return [line[at:at + _PIECE] for line in text.splitlines(keepends=True)
            for at in range(0, len(line), _PIECE)]


def _text_page(pieces: list[str], start: int) -> tuple[str, int]:
    end, size = start, 0
    while end < len(pieces) and (end == start or size + len(json.dumps(pieces[end])) <= page_character_budget()):
        size += len(json.dumps(pieces[end]))
        end += 1
    return "".join(pieces[start:end]), end


def _words(phrase: str) -> list[str]:
    """The words that can identify a line when nobody wrote the whole phrase."""
    words = re.findall(r"\w+", phrase)
    return list(dict.fromkeys(w for w in words if len(w) > 3 or any(c.isdigit() for c in w)))


def _found(pieces: list[str], needles: list[str]) -> list[str]:
    """The lines with the most needles, each with the lines around it. Close matches are returned together."""
    def hits(i):
        # A word can continue in the next part of a very long line.
        rest = pieces[i + 1] if i + 1 < len(pieces) and not pieces[i].endswith("\n") else ""
        return sum(needle in (pieces[i] + rest[:len(needle) - 1]).casefold() for needle in needles)

    found = [hits(i) for i in range(len(pieces))]
    best = max(found, default=0)
    groups, stop = [], 0
    for i in (i for i, count in enumerate(found) if count and count == best):
        start = max(stop, i - _NEARBY)
        end = min(len(pieces), i + _NEARBY + 1)
        if end <= stop:
            continue
        if groups and start == stop and len(groups[-1]) < 2 * _PIECE:
            groups[-1] += "".join(pieces[start:end])
        else:
            groups.append("".join(pieces[start:end]))
        stop = end
    return groups


def _matches(item, needle):
    """Match scalar values without matching every row on a common column name."""
    if isinstance(item, dict):
        return any(_matches(value, needle) for value in item.values())
    if isinstance(item, list):
        return any(_matches(value, needle) for value in item)
    return item is not None and needle in str(item).casefold()


class ModelResultPages:
    """Continue a page without rerunning the tool or copying its persisted output."""

    def __init__(self):
        self._key = secrets.token_bytes(32)

    def _signature(self, payload, context, run_id):
        scope = json.dumps([run_id, context.coalescing_key]).encode()
        return hmac.digest(self._key, scope + b"\0" + payload, hashlib.sha256)

    def _cursor(self, context, run_id, tool_ref, invocation, path, offset, query=None):
        path_hash = self._path_hash(path)
        payload = json.dumps([tool_ref, invocation, path_hash, offset, query], separators=(",", ":")).encode()
        signed = base64.urlsafe_b64encode(payload + self._signature(payload, context, run_id)).decode()
        # A long receipt is hard for a model to reproduce exactly. Keep the
        # signed proof, never the result rows. At capacity use the full cursor
        # instead of expiring previously issued handles.
        cursors = result_cursors()
        if cursors is None or len(cursors) >= 256:
            return signed
        handle = secrets.token_urlsafe(16)
        cursors[handle] = signed
        return handle

    @staticmethod
    def _path_hash(path):
        return hashlib.sha256(json.dumps(path, separators=(",", ":")).encode()).hexdigest()

    def first(self, value, *, context, tool_ref, invocation):
        runtime, run_id = current_runtime(), current_run_id()
        if run_id is None or not callable(getattr(runtime.services.store, "read_tool_invocation", None)):
            return value
        structured = _structured_payload(value)
        paging = {}

        def add(path, page, returned, total, position, **unit):
            paging[path] = (page, {
                "path": list(path), "returned": returned, "total": total, **unit,
                "result_cursor": self._cursor(context, run_id, tool_ref, invocation, path, position),
            })

        def project(part, path=()):
            if path in paging:
                part = paging[path][0]
            if isinstance(part, list):
                return [project(child, (*path, i)) for i, child in enumerate(part)]
            if isinstance(part, dict):
                visible = {key: project(child, (*path, key)) for key, child in part.items()}
                # The producer's completeness flags concern the source, not
                # this smaller view. Never change the durable result.
                if any((*path, key) in paging for key in part):
                    if visible.get("truncated") is False:
                        visible["truncated"] = True
                    if visible.get("complete") is True:
                        visible["complete"] = False
                return visible
            return part

        collections = [(path, items) for path, items in _lists(structured) if items]
        budget = max(100, page_character_budget() // max(1, len(collections)))
        for path, items in collections:
            page = collection_page(items, 0, _PAGE_ITEMS, budget)
            if len(page) < len(items):
                add(path, page, len(page), len(items), len(page))
        # Text stays whole while the result fits. Past the provider ceiling the
        # middle would be cut and lost, so show a page of it instead.
        limit = max_tool_result_chars()
        view = project(structured)
        if structured is not None and 0 < limit < len(json.dumps(view, ensure_ascii=False, default=str)):
            for path, text in list(_texts(view)):
                page, end = _text_page(_pieces(text), 0)
                add(path, page, len(page), len(text), end, unit="characters")
            view = project(structured)
        if not paging:
            return value
        return {
            "openagent_notice": "Partial result. Before ruling out a match, read the remaining pages "
                                "or search all saved rows and text with "
                                "tool_search_call_tool(result_cursor=..., result_query=...).",
            "openagent_pages": [page_info for _, page_info in paging.values()],
            "result": view,
            **self._rest_of_text(paging),
        }

    @staticmethod
    def _rest_of_text(paging):
        """After a long text the notice above it is easily forgotten. Repeat the exact next call."""
        info = next((info for _, info in paging.values() if info.get("unit") == "characters"), None)
        if info is None:
            return {}
        # Models stop at the first page unless they read how little of the text it is.
        share = max(1, 100 * info["returned"] // info["total"])
        call = json.dumps({"result_cursor": info["result_cursor"], "result_query": "<one word to find>"})
        return {"openagent_next": f"Only {share}% of the text is shown above. Unless you already found the answer, "
                                  f"send this call in your next reply: tool_search_call_tool with {call}"}

    async def next(self, cursor, *, catalog, context, query=None):
        runtime, run_id = current_runtime(), current_run_id()
        read = getattr(runtime.services.store, "read_tool_invocation", None)
        if run_id is None or not callable(read):
            raise PermissionError("Tool result pages require the original active run")
        try:
            if not isinstance(cursor, str) or not 1 <= len(cursor) <= 4096:
                raise ValueError()
            cursor = (result_cursors() or {}).get(cursor, cursor)
            raw = base64.b64decode(cursor, altchars=b"-_", validate=True)
            payload, signature = raw[:-32], raw[-32:]
            if not hmac.compare_digest(signature, self._signature(payload, context, run_id)):
                raise ValueError()
            tool_ref, invocation, path_hash, offset, previous_query = json.loads(payload)
        except (ValueError, TypeError) as exc:
            raise ValueError("Invalid or expired tool result cursor") from exc
        if query is not None:
            if not isinstance(query, str) or not query.strip() or len(query) > 128:
                raise ValueError("result_query must be a non-empty substring of at most 128 characters")
            query = query.strip()
            if query != previous_query:
                offset = 0
        else:
            query = previous_query

        session = ResourceRef("session", context.tenant_id, context.session_id)

        async def authorize():
            descriptor = await catalog.describe_tool(tool_ref, context)
            tool = ResourceRef("tool", context.tenant_id, f"{descriptor.source_id}/{descriptor.name}")
            await runtime.authorize(context, "session.read", session, audience=context.audience)
            await runtime.authorize(context, "tool.publish", tool, audience=context.audience)
            return descriptor

        await authorize()
        reference = SessionRef(context.authority.authority, context.tenant_id, context.agent_id, context.session_id)
        saved = await read(reference, invocation, context)
        if saved.get("run_id") != run_id or saved.get("binding", {}).get("tool_ref") != tool_ref:
            raise PermissionError("Tool result no longer belongs to this run and binding")
        payload = _structured_payload(saved.get("result"))
        collection = next(
            ((path, items) for source in (_lists, _texts) for path, items in source(payload)
             if self._path_hash(path) == path_hash),
            None,
        )
        path, items = collection or ((), [])
        source_total = len(items)
        text = isinstance(items, str)
        if text:
            items = _pieces(items)
        if not 0 <= offset < len(items):
            raise LookupError("This page of the original tool result is unavailable")
        loose = False
        if query is not None:
            needle = query.casefold()
            if text:
                # An empty reply to "notice period" reads as proof that a text
                # with "days of notice" says nothing about it.
                whole = _found(items, [needle])
                items = whole or _found(items, _words(needle))
                loose = bool(items) and not whole
            else:
                items = [item for item in items if _matches(item, needle)]
        if text and query is None:
            page, end = _text_page(items, offset)
        else:
            page = collection_page(items, offset, _PAGE_ITEMS, page_character_budget())
            end = offset + len(page)
        descriptor = await authorize()
        target = descriptor_target(descriptor)
        return {
            **({"openagent_target": {**target, "target_label": descriptor.target_label,
                                     "source_ref": descriptor.source_id}} if target else {}),
            "path": list(path),
            **({"text": page, "offset": sum(map(len, items[:offset])), "total": source_total, "unit": "characters"}
               if text and query is None else {"items": page, "offset": offset, "total": len(items)}),
            **({"result_query": query, "searched": source_total} if query is not None else {}),
            **({"openagent_notice": "The text does not contain this exact phrase. "
                                    "These lines contain words of it."} if loose else {}),
            "result_cursor": self._cursor(context, run_id, tool_ref, invocation, path, end, query)
            if end < len(items) else None,
        }
