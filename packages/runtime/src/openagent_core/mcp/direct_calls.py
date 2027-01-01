"""Catalog tools that a model calls by their own name instead of through the discovery tools.

The frequent tools of a host are declared as functions. The prompt names many more, and models
often call those directly too, with correct arguments. Each such call runs as the named call it
stands for, with the same authorization, or not at all.
"""

from __future__ import annotations

import json
import re
from collections import Counter

from openagent_core.capability_map import hide_aliases
from openagent_core.core._runner.utils.functions import _decode_function_arguments
from openagent_core.core._runner.utils.tools import get_function_call_for_tool_call
from openagent_core.mcp._runtime.function import FunctionCall

_NAMED = "tool_search_call_named_tool"
_LISTED = 20
_GATEWAYS = (_NAMED, "tool_search_call_tool")
_FUNCTION_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")


_SCHEMA_MAPS = ("properties", "patternProperties", "$defs", "definitions", "dependentSchemas")


def _plain_schema(schema, names=False):
    """Without ``pattern`` and ``format``: a local engine that cannot turn one into a grammar refuses the whole request."""
    if isinstance(schema, list):
        return [_plain_schema(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    return {key: _plain_schema(value, names=not names and key in _SCHEMA_MAPS) for key, value in schema.items()
            if names or key not in ("pattern", "format") or not isinstance(value, str)}


def ready_tools(descriptors, offered):
    """The function declaration of each tool whose name can mean only one thing."""
    names = Counter(descriptor.name for descriptor in descriptors)
    return [(descriptor, {"type": "function", "function": {
        "name": descriptor.name, "description": descriptor.description,
        "parameters": _plain_schema(dict(descriptor.input_schema))}})
        for descriptor in descriptors
        if names[descriptor.name] == 1 and descriptor.name not in offered and _FUNCTION_NAME.fullmatch(descriptor.name)]


async def with_ready_tools(model, request):
    """Declare the frequent tools that this turn may use next to the discovery tools."""
    tools = request.get("tools")
    offered = {(tool.get("function") or {}).get("name") for tool in tools or () if isinstance(tool, dict)}
    if (model.authorized_hot_tools is None or _NAMED not in offered
            or request.get("tool_choice") not in (None, "auto", "required")
            or getattr(model, "_structured_tool_decisions", False)):  # declares them itself
        return request
    ready = ready_tools(await model.authorized_hot_tools(), offered)
    return {**request, "tools": [*tools, *(declared for _, declared in ready)]}


def plain_name(name):
    """A tool name that every provider accepts. Some models write source/tool."""
    return re.sub(r"[^A-Za-z0-9_-]", "_", name.rpartition("/")[2] or name)[:64]


def with_portable_names(request):
    """Providers refuse a whole conversation when an earlier call has a name they do not allow."""
    messages, updated = request.get("messages") or [], None
    for index, message in enumerate(messages):
        calls = message.tool_calls or []
        names = [(call.get("function") or {}).get("name") for call in calls if isinstance(call, dict)]
        changes = {}
        if any(name and not _FUNCTION_NAME.fullmatch(name) for name in names):
            changes["tool_calls"] = [
                {**call, "function": {**call["function"], "name": plain_name(name)}} if name else call
                for call, name in zip(calls, names)]
        if message.tool_name and not _FUNCTION_NAME.fullmatch(message.tool_name):
            changes["tool_name"] = plain_name(message.tool_name)
        if changes:
            updated = list(messages) if updated is None else updated
            updated[index] = message.model_copy(update=changes)
    return request if updated is None else {**request, "messages": updated}


async def _find(catalog, context, name, frequent):
    """The one tool that this name can mean, or an explanation. Nothing runs on a guess."""
    if frequent is not None:
        # The host chose this source, so the same name elsewhere does not matter.
        chosen = [tool for tool in await frequent() if tool.name == name]
        if len(chosen) == 1:
            return chosen[0]
    discovered = await catalog.discover(context)
    source, _, short = name.rpartition("/")
    found = [tool for tool in discovered if tool.name == name or (source and (tool.source_id, tool.name) == (source, short))]
    hidden = hide_aliases(tool.source_id for tool in found)
    found = [tool for tool in found if tool.source_id not in hidden]
    if not found:
        inside = sorted({tool.name for tool in discovered if tool.source_id == name})
        raise LookupError(f"Nothing ran: {name} is a source, not a tool. Call one of its tools by name: "
                          + ", ".join(inside[:_LISTED]) if inside else
                          f"Nothing ran: there is no tool named {name}. "
                          "Find the right one with tool_search_list_tools(query=...).")
    # A source that did not answer can have the same tool, for another account or computer.
    uncertain = getattr(discovered, "failed_sources", ()) and (
        found[0].name == name or catalog.ordered_source(found[0].tool_ref))
    if len(found) > 1 or uncertain:
        targets = ", ".join(json.dumps({"source_ref": tool.source_id, "target_label": tool.target_label},
                                       ensure_ascii=False) for tool in found[:5])
        others = " Some sources do not answer and can have it too." if uncertain else ""
        raise LookupError(f"Nothing ran: {name} can mean several targets.{others} Call it with {_NAMED} "
                          f"and the source_ref and target_label of the right one. Known now: {targets}")
    return found[0]


def _by_name(broker, name, frequent):
    async def call(**arguments):
        from openagent_core.runtime import current_execution_context, current_runtime

        runtime, context = current_runtime(), current_execution_context()
        if runtime is None or context is None:
            raise PermissionError("Tool calls require an authenticated runtime execution")
        tool = await _find(runtime.capabilities, context, name, frequent)
        return await broker.entrypoint(source_ref=tool.source_id, tool_name=tool.name, args=arguments,
                                       target_label=tool.target_label)

    function = broker.model_copy()
    function.name, function.entrypoint = name, call
    return function


def function_call_for(tool_call, functions, frequent=None):
    """The function call for one model tool call, or ``None`` if nothing can answer it."""
    wanted = tool_call.get("function") or {}
    broker, name = (functions or {}).get(_NAMED), wanted.get("name")
    if name in (functions or {}) or broker is None or tool_call.get("type") != "function" or not name or name.startswith("tool_search_"):
        call = get_function_call_for_tool_call(tool_call, functions)
        # The word "arguments" is the usual name for what the gateway calls "args".
        given = call.arguments if call is not None else None
        if given and call.function.name in _GATEWAYS and "args" not in given and "arguments" in given:
            given["args"] = given.pop("arguments")
        return call
    call = FunctionCall(function=_by_name(broker, name, frequent), call_id=tool_call.get("id"))
    try:
        # Values stay exactly as written: they can be file contents or commands.
        call.arguments = _decode_function_arguments(wanted.get("arguments") or "{}")
    except Exception as error:  # noqa: BLE001 - any parser failure is the model's to correct
        call.error = f"Error while decoding function arguments: {error}\n\nPlease make sure we can json.loads() the arguments and retry."
    else:
        if not isinstance(call.arguments, dict):
            call.arguments, call.error = None, "Function arguments are not a valid JSON object.\n\n Please fix and retry."
    return call
