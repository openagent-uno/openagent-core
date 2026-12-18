"""Portable OA-UI response policy, independent of any client or rendering library."""
from __future__ import annotations

import json
import math
import re
from datetime import datetime
from collections.abc import Mapping
from dataclasses import dataclass
from importlib.resources import files

_SPEC = json.loads(files("openagent_core").joinpath("prompts/response_ui.json").read_text("utf-8"))
BLOCK_TYPES = frozenset(_SPEC["types"])
MAX_BLOCK_BYTES = 32_768
MAX_BLOCKS = 6
BLOCK_PREFIX = "```oa-ui"
BLOCK_END = "```"
_ITEM_TEXT = ("title", "subtitle", "detail", "badge", "imageId", "label", "ask")
_NUMBERS = ("min", "max", "step", "value")


@dataclass(frozen=True)
class ResponsePolicy:
    """Trusted destination limits. A renderer can narrow individual formats."""
    disabled: frozenset[str] = frozenset()

    def permits(self, kind: str) -> bool:
        if kind in {"ui_view", "inline_ui"}:
            return self.disabled.isdisjoint({"ui", "ui_view", "inline_ui"})
        if kind in BLOCK_TYPES or kind in {"ui", "ui_block"}:
            return kind not in self.disabled and self.disabled.isdisjoint({"ui", "ui_block"})
        return kind not in self.disabled and not (kind == "voice" and "audio" in self.disabled)

    def permits_tool(self, name: str, metadata) -> bool:
        """Output restrictions apply to discovery and previously issued handles."""
        declared = metadata.get("response_kind") if isinstance(metadata, Mapping) else None
        builtin = {"generate_image": "image", "generate_video": "video",
                   "generate_audio": "audio", "send_file_to_user": "file",
                   "ui_snapshot_to_chat": "ui_view"}.get(name)
        return (not builtin or self.permits(builtin)) and (
            not isinstance(declared, str) or self.permits(declared))

    @classmethod
    def for_turn(cls, context=None, turn=None):
        # Scopes come only from the authenticated host. Older hosts, jobs
        # and text channels have no renderer, irrespective of model output.
        scopes = getattr(context, "scopes", ()) or ()
        if turn is None:
            from .core.execution_origin import current_ingress_identity
            turn = getattr(current_ingress_identity(), "turn_context", None)
        enabled = ("response.ui" in scopes if turn is None else
                   turn.supports_client_capability("response_ui"))
        disabled = {s[17:] for s in scopes if s.startswith("response.disable.")}
        if turn:
            disabled.update(k[17:] for k, v in turn.client_capabilities
                            if k.startswith("response.disable.") and v is True)
        # Legacy revision references and portable blocks are independently
        # negotiated. An explicit global denial overrides both capabilities.
        if not enabled:
            disabled.add("ui_block")
        # A history reader has no live turn. Keep previously verified revisions
        # unless the reader opts out. A run still needs a live inline surface.
        from .administration import ManagementContext
        inline = (isinstance(context, ManagementContext) if turn is None else
                  turn.supports_client_capability("inline_ui"))
        if not inline:
            disabled.add("ui_view")
        if getattr(context, "deferred", False) or getattr(context, "parent_run_id", None):
            disabled.add("ui")
        return cls(frozenset(disabled))


def display_text(parts):
    return "".join(
        part["text"] if part["kind"] == "text" else part["block"]["fallback"]
        for part in parts if part["kind"] in ("text", "ui_block")
    )


def for_reader(parts, policy):
    """An existing message may be opened on a less capable destination."""
    for part in parts:
        if not isinstance(part, Mapping) or not isinstance(part.get("kind"), str):
            continue
        if part["kind"] == "ui_view" and not policy.permits("ui_view"):
            continue
        if part["kind"] == "ui_block":
            block = part.get("block")
            safe = validate_block(block, policy)
            if safe:
                yield {"kind": "ui_block", "block": safe}
            elif isinstance(block, Mapping) and _fallback(block.get("fallback")):
                yield {"kind": "text", "text": block["fallback"]}
        elif part["kind"] != "attachment" or _visible_attachment(part.get("attachment"), policy):
            yield part


def _visible_attachment(ref, policy):
    return (isinstance(ref, Mapping) and isinstance(ref.get("type", "file"), str)
            and policy.permits(ref.get("type", "file")))


def replay_for_reader(frame, policy):
    """Project both the terminal stream envelope and its selected answer."""
    def project(message):
        result = dict(message)
        if isinstance(message.get("parts"), (tuple, list)):
            result["parts"] = list(for_reader(message["parts"], policy))
        if isinstance(message.get("attachments"), (tuple, list)):
            result["attachments"] = [ref for ref in message["attachments"] if _visible_attachment(ref, policy)]
        return result

    result = project(frame)
    if isinstance(frame.get("final_answer"), Mapping):
        result["final_answer"] = project(frame["final_answer"])
    return result


def response_instructions(policy: ResponsePolicy = ResponsePolicy()) -> str:
    enabled = [kind for kind in _SPEC["types"] if policy.permits(kind)]
    if not enabled:
        return ""
    return "\n".join([_SPEC["instructions"],
                      *([_SPEC["mini"]] if "mini_app" in enabled else []),
                      "Only these types are enabled: " + ", ".join(enabled) + "."])


def _number(value):
    return type(value) in (int, float) and abs(value) <= 1e15 and math.isfinite(value)


def _label(value, limit=1024):
    return isinstance(value, str) and bool(value.strip()) and len(value) <= limit and "\x00" not in value


def _fallback(value):
    if _label(value, 2048) and all(c.isprintable() or c in "\r\n\t" for c in value):
        return value
    return ""


def _entity_text(value, limit):
    return (_label(value, limit) and value == value.strip()
            and len(value.encode("utf-16-le", "surrogatepass")) <= 2 * limit
            and not re.search(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff\u2028\u2029]", value))


def _entity(value):
    """Opaque references only. The reader owns resolution and all actions."""
    if not isinstance(value, dict) or set(value) - {"kind", "id", "params"}:
        return None
    kind, identifier = value.get("kind"), value.get("id")
    if (not isinstance(kind, str) or not re.fullmatch(r"[a-z][a-z0-9_]{0,47}", kind)
            or not _entity_text(identifier, 256)
            or re.search(r"^(?:[/\\]|[a-zA-Z][a-zA-Z0-9+.\-]*://|(?i:javascript|data|file):)", identifier)):
        return None
    params = value.get("params", {})
    if not isinstance(params, dict) or len(params) > 8:
        return None
    for key, text in params.items():
        if (not isinstance(key, str) or not re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]{0,31}", key)
                or key in {"constructor", "prototype"} or not _entity_text(text, 160)):
            return None
    result = {"kind": kind, "id": identifier}
    if params:
        result["params"] = dict(params)
    return result


def validate_block(value, policy: ResponsePolicy = ResponsePolicy()) -> dict | None:
    """Only copy typed display fields. No tool handles, URLs or raw HTML."""
    if not isinstance(value, Mapping) or type(value.get("version")) is not int or value["version"] != 1:
        return None
    kind = value.get("type")
    if not isinstance(kind, str) or kind not in BLOCK_TYPES or not policy.permits(kind):
        return None
    if not _label(value.get("title"), 160) or not _fallback(value.get("fallback")):
        return None
    out = {k: value[k] for k in ("version", "type", "title", "fallback")}
    for key in ("ask", "label"):
        if _label(value.get(key)):
            out[key] = value[key]
    # A timestamp is descriptive evidence, never a freshness guarantee.
    # Requesting an update is an explicit follow-up, not a tool grant.
    checked = value.get("checkedAt")
    if _label(checked, 20) and len(checked) == 20:
        try:
            instant = datetime.strptime(checked, "%Y-%m-%dT%H:%M:%SZ")
            if instant.strftime("%Y-%m-%dT%H:%M:%SZ") == checked:
                out["checkedAt"] = checked
        except ValueError:
            pass
    if _label(value.get("refreshAsk")):
        out["refreshAsk"] = value["refreshAsk"]
    if value.get("style") in ("line", "bar"):
        out["style"] = value["style"]
    if kind in ("form", "mini_app"):
        fields = value.get("fields")
        if not isinstance(fields, list) or not 1 <= len(fields) <= 12:
            return None
        keys = set()
        out["fields"] = []
        for field in fields:
            if not isinstance(field, dict) or not _label(field.get("label"), 80):
                return None
            key = field.get("key")
            if (not isinstance(key, str) or not re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]{0,31}", key)
                    or key in keys or key in {"constructor", "prototype"}):
                return None
            keys.add(key)
            if not all(_number(field.get(k)) for k in _NUMBERS):
                return None
            if not (field["min"] <= field["value"] <= field["max"] and field["step"] > 0):
                return None
            out["fields"].append({k: field[k] for k in ("key", "label", *_NUMBERS)})
        if kind == "mini_app":
            if not _label(value.get("program"), 4096):
                return None
            out["program"] = value["program"]
        elif _label(value.get("formula"), 256):
            out["formula"] = value["formula"]
    else:
        items = value.get("items")
        if not isinstance(items, list) or not 1 <= len(items) <= 40:
            return None
        out["items"] = []
        for item in items:
            if not isinstance(item, dict) or not _label(item.get("title"), 160):
                return None
            safe = {k: item[k] for k in _ITEM_TEXT if _label(item.get(k))}
            if kind == "list" and "entity" in item:
                safe.pop("ask", None)
                safe.pop("label", None)
                entity = _entity(item["entity"])
                if entity and policy.permits("entity"):
                    safe["entity"] = entity
            if ("imageId" in safe and (not policy.permits("image")
                    or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", safe["imageId"]))):
                del safe["imageId"]
            if _label(item.get("color"), 7) and re.fullmatch(r"#[0-9A-Fa-f]{6}", item["color"]):
                safe["color"] = item["color"]
            if _number(item.get("value")):
                safe["value"] = item["value"]
            if kind == "chart" and "value" not in safe:
                return None
            if kind == "places":
                lat, lon = item.get("lat"), item.get("lon")
                if not (_number(lat) and _number(lon) and abs(lat) <= 90 and abs(lon) <= 180):
                    return None
                safe.update(lat=lat, lon=lon)
            out["items"].append(safe)
    try:
        return out if len(json.dumps(out, ensure_ascii=False).encode()) <= MAX_BLOCK_BYTES else None
    except UnicodeError:
        return None


def read_block(raw: str, policy: ResponsePolicy):
    if len(raw) > MAX_BLOCK_BYTES:
        return None, ""
    try:
        value = json.loads(raw)
        if not isinstance(value, dict):
            return None, ""
        return validate_block(value, policy), _fallback(value.get("fallback"))
    except (ValueError, RecursionError, UnicodeError):
        return None, ""
