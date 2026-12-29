"""Translate the Chat Completions output contract before acquiring an account."""
from __future__ import annotations

import re


class InvalidResponseFormat(ValueError):
    """Malformed output contract. Never include request data in the public error."""


def output_format(value: object) -> dict | None:
    """Return a flat response format without forwarding unrelated request fields."""
    if value is None:
        return None
    if not isinstance(value, dict):
        raise InvalidResponseFormat
    kind = value.get("type")
    if kind == "text":
        return None
    if kind == "json_object":
        return {"type": kind}
    spec = value.get("json_schema")
    if kind != "json_schema" or not isinstance(spec, dict):
        raise InvalidResponseFormat
    name = spec.get("name")
    schema = spec.get("schema")
    if not isinstance(name, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", name) or not isinstance(schema, dict):
        raise InvalidResponseFormat
    result = {"type": kind, "name": name, "schema": schema}
    for key, expected in (("description", str), ("strict", bool)):
        if spec.get(key) is not None:
            if not isinstance(spec[key], expected):
                raise InvalidResponseFormat
            result[key] = spec[key]
    return result
