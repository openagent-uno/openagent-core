"""Portable OA-UI response policy, independent of any client or rendering library."""
from __future__ import annotations

import json
import math
import re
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
        return (kind not in self.disabled
                and not (kind in BLOCK_TYPES and "ui" in self.disabled)
                and not (kind == "voice" and "audio" in self.disabled))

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
        if not enabled or getattr(context, "deferred", False) or getattr(context, "parent_run_id", None):
            disabled.add("ui")
        return cls(frozenset(disabled))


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


def validate_block(value, policy: ResponsePolicy = ResponsePolicy()) -> dict | None:
    """Only copy typed display fields. No tool handles, URLs or raw HTML."""
    if not isinstance(value, Mapping) or type(value.get("version")) is not int or value["version"] != 1:
        return None
    kind = value.get("type")
    if not isinstance(kind, str) or kind not in BLOCK_TYPES or not policy.permits(kind):
        return None
    if not _label(value.get("title"), 160) or not _label(value.get("fallback"), 2048):
        return None
    out = {k: value[k] for k in ("version", "type", "title", "fallback")}
    for key in ("ask", "label"):
        if _label(value.get(key)):
            out[key] = value[key]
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
            if ("imageId" in safe and (not policy.permits("image")
                    or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", safe["imageId"]))):
                del safe["imageId"]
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
        fallback = value.get("fallback")
        if not _label(fallback, 2048) or not fallback.isprintable():
            fallback = ""
        return validate_block(value, policy), fallback
    except (ValueError, RecursionError, UnicodeError):
        return None, ""
