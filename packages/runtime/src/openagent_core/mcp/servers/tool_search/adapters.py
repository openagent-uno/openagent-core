"""Provider adapters for the in-process ``tool-search`` MCP.

This MCP gives the model a uniform, provider-agnostic way to discover
and invoke any tool from any other connected MCP. It exists because
deployments with many MCPs accumulate hundreds of tools that would
blow past any provider's per-request tool cap and bloat every prompt.

Since the v0.14 defer-all rewrite ``openagent.models.runtime.wire_model_runtime``
puts ONLY this MCP in the model's upfront tool list — every other
capability is reached through the four tools below (``list_servers`` /
``list_tools`` / ``describe_tool`` / ``call_tool``), regardless of tool
count. Because the model never sees the real tools upfront, it guesses
their registered keys and mis-prefixes them; ``_candidate_names`` /
``_resolve_tool`` absorb those mechanical slips so a near-miss key still
dispatches instead of burning a turn.

Both factories accept a ``pool`` kwarg so the adapter can navigate
the live ``MCPPool``. The pool is injected by ``MCPPool.connect_all``
when it detects via ``inspect.signature`` that the factory accepts
it; existing in-process adapters that don't take ``pool`` (e.g.
``shell``) keep working unchanged.
"""
from __future__ import annotations

from openagent_core.capability_map import canonical_source, descriptor_target, hide_aliases, source_summary
from openagent_core.computer_target import COMPUTER_SOURCES
from openagent_core.instance_state import InstanceMapping
from openagent_core.configuration import runtime_environment
import asyncio
import difflib
import inspect
import json
import os
import secrets
from dataclasses import dataclass, field
from typing import Any



# ── Shared helpers (provider-agnostic implementation) ───────────────


_MAX_MCP_RESULT_NESTING = 64
_MAX_MCP_RESULT_NODES = 100_000
# A materialised client artifact can legitimately contain 64 MiB of raw data,
# which expands to roughly 86 MiB as base64. Keep enough headroom for its MCP
# envelope and derived media fields while still bounding a hostile/custom MCP.
_MAX_MCP_RESULT_JSON_BYTES = 256 * 1024 * 1024
_MCP_VIDEO_MAX_PREVIEWS = 2


class MCPResultEnvelopeLimitError(ValueError):
    """A valid-looking MCP result exceeded a lossless envelope limit."""


@dataclass
class _JsonCoercionState:
    nodes: int = 0
    active: set[int] = field(default_factory=set)

    def add_node(self, depth: int) -> None:
        if depth > _MAX_MCP_RESULT_NESTING:
            raise MCPResultEnvelopeLimitError(
                "MCP result exceeds the maximum nesting depth "
                f"({_MAX_MCP_RESULT_NESTING})"
            )
        self.nodes += 1
        if self.nodes > _MAX_MCP_RESULT_NODES:
            raise MCPResultEnvelopeLimitError(
                "MCP result exceeds the maximum structural node count "
                f"({_MAX_MCP_RESULT_NODES})"
            )


def coerce_mcp_result_to_jsonable(value: Any, _depth: int = 0) -> Any:
    """Coerce an MCP result to JSON without corrupting valid JSON subtrees.

    Native JSON is preserved exactly. Results outside the explicit depth,
    structural-node, or serialised-byte budgets fail the tool call instead of
    silently turning a valid subtree into a Python repr string.
    """

    state = _JsonCoercionState()
    coerced = _coerce_json_value(value, _depth, state)
    encoded_bytes = 0
    encoder = json.JSONEncoder(
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=True,
    )
    for chunk in encoder.iterencode(coerced):
        encoded_bytes += len(chunk.encode("utf-8"))
        if encoded_bytes > _MAX_MCP_RESULT_JSON_BYTES:
            raise MCPResultEnvelopeLimitError(
                "MCP result exceeds the maximum serialised size "
                f"({_MAX_MCP_RESULT_JSON_BYTES} bytes)"
            )
    return coerced


# Backward-compatible internal name.  Workflow execution imports the public
# contract above so every MCP boundary uses this one lossless envelope codec;
# existing adapter callers and focused tests can keep the historical name.
_coerce_to_jsonable = coerce_mcp_result_to_jsonable


def _coerce_json_value(value: Any, depth: int, state: _JsonCoercionState) -> Any:
    state.add_node(depth)
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        import base64

        return base64.b64encode(bytes(value)).decode("ascii")
    if isinstance(value, dict):
        return _coerce_mapping(value, depth, state)
    if isinstance(value, (list, tuple)):
        return _coerce_sequence(value, depth, state)
    to_wire = getattr(value, "to_wire", None)
    if callable(to_wire):
        with _ActiveValue(value, state):
            return _coerce_json_value(to_wire(), depth + 1, state)
    # Runtime ``ToolResult`` keeps the original CallToolResult here because its
    # display ``content`` is intentionally a string. Prefer that envelope, then
    # enrich it with runtime-only media/child-session fields.
    raw_mcp_result = getattr(value, "mcp_result", None)
    if isinstance(raw_mcp_result, dict):
        with _ActiveValue(value, state):
            envelope = _coerce_json_value(raw_mcp_result, depth + 1, state)
            if not isinstance(envelope, dict):
                envelope = {"content": envelope}
            for attr, wire_key in (
                ("images", "images"),
                ("audios", "audios"),
                ("videos", "videos"),
                ("files", "files"),
                ("child_session_id", "child_session_id"),
                ("child_run_id", "child_run_id"),
            ):
                attr_value = getattr(value, attr, None)
                if attr_value is not None and wire_key not in envelope:
                    envelope[wire_key] = _coerce_json_value(
                        attr_value, depth + 1, state
                    )
            from openagent_core.mcp.media_dedup import deduplicate_image_aliases
            return deduplicate_image_aliases(envelope)
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        try:
            dumped = model_dump(by_alias=True, exclude_none=False)
            if isinstance(dumped, dict):
                with _ActiveValue(value, state):
                    return _coerce_json_value(dumped, depth + 1, state)
        except MCPResultEnvelopeLimitError:
            raise
        except Exception:  # noqa: BLE001 — fall through to attribute envelope
            pass
    # MCP CallToolResult objects carry more than ``content``. Preserve the
    # complete envelope (structured content, error bit and provider metadata)
    # instead of collapsing it to text/image blocks and silently losing data.
    if hasattr(value, "content"):
        with _ActiveValue(value, state):
            envelope: dict[str, Any] = {
                "content": _coerce_json_value(value.content, depth + 1, state),
            }
            for attr, wire_key in (
                ("structuredContent", "structuredContent"),
                ("structured_content", "structuredContent"),
                ("isError", "isError"),
                ("is_error", "isError"),
                ("_meta", "_meta"),
                ("images", "images"),
                ("audios", "audios"),
                ("audio", "audio"),
                ("videos", "videos"),
                ("files", "files"),
                ("child_session_id", "child_session_id"),
                ("child_run_id", "child_run_id"),
            ):
                if hasattr(value, attr) and wire_key not in envelope:
                    attr_value = getattr(value, attr)
                    if attr_value is not None:
                        envelope[wire_key] = _coerce_json_value(
                            attr_value, depth + 1, state
                        )
            return envelope
    return str(value)


class _ActiveValue:
    """Reject cycles while allowing the same object in separate branches."""

    def __init__(self, value: Any, state: _JsonCoercionState):
        self.identity = id(value)
        self.state = state

    def __enter__(self) -> None:
        if self.identity in self.state.active:
            raise MCPResultEnvelopeLimitError("MCP result contains a cyclic value")
        self.state.active.add(self.identity)

    def __exit__(self, *_exc: Any) -> None:
        self.state.active.discard(self.identity)


def _coerce_mapping(
    value: dict[Any, Any], depth: int, state: _JsonCoercionState
) -> dict[str, Any]:
    with _ActiveValue(value, state):
        return {
            str(key): _coerce_json_value(item, depth + 1, state)
            for key, item in value.items()
        }


def _coerce_sequence(
    value: list[Any] | tuple[Any, ...], depth: int, state: _JsonCoercionState
) -> list[Any]:
    with _ActiveValue(value, state):
        return [_coerce_json_value(item, depth + 1, state) for item in value]


def _functions_dict(toolkit: Any) -> dict[str, Any]:
    """Merged sync + async functions for a runtime toolkit / MCPTools.

    Subprocess MCPs populate ``functions``; in-process Toolkits with
    async tools populate ``async_functions``. We treat both as
    callable handles for ``call_tool``.
    """
    out = dict(getattr(toolkit, "functions", {}) or {})
    out.update(getattr(toolkit, "async_functions", {}) or {})
    return out


def _safe_prefix(name: str) -> str:
    """Mirror of ``MCPPool._safe_prefix`` / ``workflow.validate._safe_prefix``:
    the runtime keys subprocess tools as ``<safe_prefix>_<tool>`` with every
    non-alphanumeric char in the server name mapped to ``_``. The bare↔prefixed
    repair below MUST use this, not the raw server name — otherwise a
    hyphenated server (``vault-gate`` → key prefix ``vault_gate_``,
    ``web-search`` → ``web_search_``) never resolves.
    """
    return "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in name)


def _candidate_names(server: str, tool: str) -> list[str]:
    """Deterministic variants of the ``tool`` argument, in priority order.

    Registered tool keys are inconsistent: subprocess MCPs are prefixed
    ``<safe_prefix>_<name>`` (``vault_write_note``, ``web_search_fetch``)
    while in-process ones keep the bare function name (``shell_exec``,
    ``delegate_task``). The model, generalising from the prefixed case,
    makes three mechanical mistakes when it guesses the key. We normalise
    each one to the real key WITHOUT fuzzy matching, so we only ever
    resolve to a name the model literally typed a variant of — never a
    *different* tool:

      * correct already          — ``vault_write_note``
      * server prefix omitted     — ``write_note``            → ``vault_write_note``
      * server prefix doubled     — ``shell_shell_exec``      → ``shell_exec``
                                    ``vault_gate_vault_gate`` → ``vault_gate``

    Exact match is tried first so a redundant-prefix strip can never
    shadow a genuinely-distinct tool that happens to share the leaf.
    """
    out: list[str] = []

    def add(name: str) -> None:
        if name and name not in out:
            out.append(name)

    add(tool)
    if server:
        # Keys use the SAFE-prefixed server name, so ``vault-gate`` →
        # ``vault_gate_``. Mirror that here (see _safe_prefix).
        pfx = f"{_safe_prefix(server)}_"
        add(f"{pfx}{tool}")          # bare leaf → add the server prefix
        if tool.startswith(pfx):
            add(tool[len(pfx):])     # doubled prefix → drop one copy
    # Explicit, read-only compatibility aliases.  These are deliberately not
    # fuzzy matches: both names mean the same keyword search, but the lean
    # support profile exposes the ordinary ``vault`` server (whose registered
    # key is ``vault_search_notes``) while older prompts and the vault-gate
    # surface taught models to call ``vault_search``.  Letting that harmless
    # vocabulary drift fail costs a complete model turn and can leave support
    # without its policy lookup.  Keep this list tiny and never put mutations
    # here: an alias may only select a known equivalent read operation.
    safe_aliases = {
        ("vault", "vault_search"): ("vault_search_notes",),
    }
    for alias in safe_aliases.get((server, tool), ()):
        add(alias)
    return out


_MCP_TOOL_DENYLIST_ENV = "OPENAGENT_MCP_TOOL_DENYLIST"


def _denied_tool_rules() -> tuple[tuple[str, str], ...]:
    """Return the deployment-scoped MCP tool denylist.

    Rules use ``server:tool`` syntax and are comma-separated. Either side may
    be ``*``. Tool leaves and runtime-prefixed keys are treated as aliases, so
    ``external service:thread_create_task`` also blocks
    ``external service_thread_create_task``. Invalid entries are ignored rather than
    making every tool unavailable because of one malformed environment value.
    """
    raw = (runtime_environment().get(_MCP_TOOL_DENYLIST_ENV) or "").strip()
    if not raw:
        return ()
    rules: list[tuple[str, str]] = []
    for item in raw.split(","):
        server, sep, tool = item.strip().partition(":")
        server, tool = server.strip(), tool.strip()
        if sep and server and tool:
            rules.append((server, tool))
    return tuple(rules)


def _tool_is_denied(server: str, tool: str) -> bool:
    """Whether ``tool`` is forbidden on ``server`` by deployment policy."""
    server_aliases = {server, _safe_prefix(server)}
    tool_aliases = set(_candidate_names(server, tool))
    for denied_server, denied_tool in _denied_tool_rules():
        if denied_server != "*" and denied_server not in server_aliases:
            continue
        if denied_tool == "*":
            return True
        if tool_aliases.intersection(_candidate_names(server, denied_tool)):
            return True
    return False


def _deny_tool(server: str, tool: str) -> None:
    raise PermissionError(
        f"MCP tool {server}:{tool} is disabled by deployment policy "
        f"({_MCP_TOOL_DENYLIST_ENV}). Use an allowed capability instead."
    )


def _did_you_mean(name: str, available: list[str]) -> str:
    """A ``" Did you mean: [...]?"`` suffix for a failed lookup, or ``""``.

    Used only to enrich the *error* — never to auto-invoke — so a
    hallucinated leaf (``vault_list_notes`` when the real tool is
    ``vault_list_directory``) is corrected on the model's next turn
    instead of silently dispatching to the wrong tool.
    """
    close = difflib.get_close_matches(name, available, n=3, cutoff=0.5)
    return f" Did you mean: {close}?" if close else ""


# ── repeated-miss guard ──────────────────────────────────────────────────────
#
# A miss means the model invented a name, and the error above already lists the
# real ones. What it never did was get LOUDER when the invention repeated, so a
# model that keeps guessing turns one trivial prompt into a pile of upstream
# calls — measured on a live agent: 22 subscription calls for "reply with the
# word OK", spent alternating between ``file``, ``run_command`` and
# ``shell_run_command``, none of which exist.
#
# The guard escalates the wording; it never refuses. A refusal that tripped on
# a legitimate call would cost far more than the tokens it saves, and this
# counter is deliberately process-wide (there is no turn identity down here),
# so it must not be able to deny anyone a working tool. Any successful call
# clears it, which is what keeps a busy agent from drifting into the loud
# wording on unrelated work.
_MISS_COUNTS = InstanceMapping('mcp/servers/tool_search/adapters.py:_MISS_COUNTS')
_MISS_COUNTS_MAX = 64
_LOUD_AFTER = 2


def _note_miss(server: str, tool: str) -> int:
    """Record a failed lookup; return how many times this exact pair has now
    missed in a row (a successful call resets the whole table)."""
    key = (str(server or ""), str(tool or ""))
    count = _MISS_COUNTS.get(key, 0) + 1
    if len(_MISS_COUNTS) >= _MISS_COUNTS_MAX and key not in _MISS_COUNTS:
        _MISS_COUNTS.clear()
    _MISS_COUNTS[key] = count
    return count


def _clear_misses() -> None:
    _MISS_COUNTS.clear()


def _repeat_warning(server: str, tool: str, count: int) -> str:
    """The escalation suffix, empty until the same call has failed enough
    times that repeating it is clearly not a strategy."""
    if count <= _LOUD_AFTER:
        return ""
    return (
        f" STOP: {server}.{tool} has now failed {count} times — this exact call"
        " cannot succeed, and guessing another name will not help either."
        " List what exists (tool_search_list_servers / tool_search_list_tools)"
        " or answer with the tools you already have."
    )


# Lazy-recovery timeout for ``call_tool``. Lower than the connect-time
# recovery budget — by the time the model invokes a trimmed tool we want
# to fail fast rather than make the user wait. One short attempt is enough
# to cover the "first call after persona startup, while the busy host has
# settled" case that's the whole reason this hook exists.
_LAZY_RECOVERY_TIMEOUT = 6


async def _ensure_functions_loaded(toolkit: Any, server: str) -> dict[str, Any]:
    """Return the toolkit's tool dict, retrying ``initialize()`` once if empty.

    Mirrors ``MCPPool._recover_dormant_toolkit`` but scoped to a single
    just-in-time attempt: if the upfront connect path swallowed a
    BaseException and left ``functions == {}``, the model would otherwise
    see a confusing ``"Available: []"`` error on a healthy MCP. Re-running
    ``initialize()`` here costs at most one cold-start handshake.
    """
    fns = _functions_dict(toolkit)
    if fns:
        return fns
    initialize = getattr(toolkit, "initialize", None)
    if not callable(initialize):
        return fns
    try:
        toolkit._initialized = False  # type: ignore[attr-defined]
    except Exception:  # noqa: BLE001
        pass
    try:
        async with asyncio.timeout(_LAZY_RECOVERY_TIMEOUT):
            result = initialize()
            if inspect.isawaitable(result):
                await result
    except (asyncio.TimeoutError, Exception):  # noqa: BLE001
        # Caller will surface a "no tool 'X'. Available: []" error which
        # at least tells the user *which* MCP failed; we don't need to
        # double-log here.
        pass
    return _functions_dict(toolkit)


def _require_server_allowed(server: str) -> None:
    """Fail closed when a broker call targets a family outside this run."""
    from openagent_core.core.tool_scope import current_tool_allowlist, normalize_family

    allow = current_tool_allowlist()
    if allow is not None and normalize_family(server) not in allow:
        raise PermissionError(
            f"MCP server {server!r} is outside this run's allowed tool families"
        )


def _list_servers_impl(pool: Any) -> list[dict[str, Any]]:
    from openagent_core.core.tool_scope import current_tool_allowlist, normalize_family

    allow = current_tool_allowlist()
    out: list[dict[str, Any]] = []
    for name, toolkit in pool._toolkit_by_name.items():
        if name == "tool-search":
            continue  # never list ourselves — would be infinite-mirror noise
        if allow is not None and normalize_family(name) not in allow:
            continue
        tool_count = sum(
            1 for tool_name in _functions_dict(toolkit)
            if not _tool_is_denied(name, tool_name)
        )
        out.append({"name": name, "tool_count": tool_count})
    out.sort(key=lambda x: x["name"])
    return out


def _authorized_catalog(pool):
    from openagent_core.runtime import current_runtime, current_execution_context
    runtime, context = current_runtime(), current_execution_context()
    if runtime is None or context is None:
        raise PermissionError("Tool discovery and calls require an authenticated runtime execution")
    binding = getattr(pool, "_capability_binding", None)
    if binding is None or binding.catalog is not runtime.capabilities:
        raise PermissionError("MCP pool belongs to another runtime")
    return runtime.capabilities, context


_RUNS_REMEMBERED = 64


async def hot_tools_for_run(pool):
    """The frequent tools of the host that this run may call.

    One discovery serves the whole run: a source that does not answer would delay every
    request, and the function list that the model reads must not change without a reason.
    The policy is asked each time, so a tool refused during the run leaves the list at once.
    """
    from openagent_core.contracts import ResourceRef
    from openagent_core.runtime import current_run_id, current_runtime
    wanted = set(pool.discovery_presentation.hot_tools)
    if not wanted:
        return []
    catalog, context = _authorized_catalog(pool)
    known, key = pool.__dict__.setdefault("_hot_tools_by_run", {}), (current_run_id(), context)
    if key[0] is None or key not in known:
        sources = dict.fromkeys(source_id for source_id, _ in pool.discovery_presentation.hot_tools)
        found = await catalog.discover(context, source_id=next(iter(sources)) if len(sources) == 1 else None)
        found = [descriptor for descriptor in found if (descriptor.source_id, descriptor.name) in wanted]
        if key[0] is None:
            known = {key: found}
        else:
            known[key] = found
            while len(known) > _RUNS_REMEMBERED:
                del known[next(iter(known))]
    runtime, available = current_runtime(), []
    for descriptor in known[key]:
        try:
            _require_server_allowed(descriptor.source_id)
            resource = ResourceRef("tool", context.tenant_id, descriptor.source_id + "/" + descriptor.name)
            await runtime.authorize(context, "tool.call", resource, audience=context.audience)
        except PermissionError:
            continue
        available.append(descriptor)
    return available


async def _list_scoped_servers_impl(pool: Any) -> list[dict[str, Any]]:
    catalog, context = _authorized_catalog(pool)
    presentation = pool.discovery_presentation
    groups = {}
    for tool in await catalog.discover(context):
        key = (tool.source_id, tool.target_label)
        entry = groups.setdefault(key, {"name": tool.source_id, "source_ref": tool.source_id,
                                        "target_label": tool.target_label, "tool_count": 0})
        if target := descriptor_target(tool):
            entry["target"] = target
        entry["tool_count"] += 1
        if tool.source_id in presentation.capability_sources:
            entry.setdefault("capabilities", []).append({
                "name": tool.name,
                "description": " ".join(str(tool.description or "").split())[:160],
            })
    for name, label in await catalog.temporarily_unavailable_sources(context):
        groups.setdefault((name, label), {"name": name, "source_ref": name, "target_label": label,
                                          "tool_count": 0, "status": "temporarily_unavailable"})
    hidden = hide_aliases(source_id for source_id, _ in groups)
    for (source_id, _), entry in groups.items():
        summary = source_summary(source_id, presentation.source_summaries)
        if not summary and "target" in entry:
            summary = source_summary(entry["target"]["source"])
        if summary:
            entry["description"] = summary
        if "capabilities" in entry:
            capabilities = sorted(entry["capabilities"], key=lambda item: (item["name"].casefold(), item["name"]))
            entry["capabilities"] = capabilities[:presentation.capability_limit]
            entry["capabilities_total"] = entry["tool_count"]
            entry["capabilities_has_more"] = len(capabilities) > presentation.capability_limit
    return sorted((entry for entry in groups.values() if entry["source_ref"] not in hidden),
                  key=lambda value: (value["target_label"], value["name"]))


def _descriptor_wire(tool):
    return {**_compact_descriptor_wire(tool), "description": tool.description, "input_schema": dict(tool.input_schema)}


_DEFAULT_DISCOVERY_PAGE_SIZE = 20
_MAX_DISCOVERY_PAGE_SIZE = 50
_COMPACT_DESCRIPTION_CHARS = 240


def _compact_descriptor_wire(tool) -> dict[str, Any]:
    """Return enough metadata to select a tool without returning its schema.

    Large MCP servers commonly expose dozens of tools. Returning every full
    JSON schema from discovery can overflow a provider's tool-result budget and
    truncate the opaque reference the model actually needs. The exact schema
    remains available from ``describe_tool`` after a compact result is chosen.
    """
    description = " ".join(str(tool.description or "").split())
    if len(description) > _COMPACT_DESCRIPTION_CHARS:
        description = description[: _COMPACT_DESCRIPTION_CHARS - 1].rstrip() + "…"
    target = descriptor_target(tool)
    return {
        "tool_ref": tool.tool_ref,
        "name": tool.name,
        "description": description,
        "source_ref": tool.source_id,
        "target_label": tool.target_label,
        **({"target": target} if target else {}),
    }


def _named_miss_hint(discovered, source_ref: str, tool_name: str) -> str:
    """Say where a mistyped named call can go, from the authorized catalog only."""
    message = "No such tool on this source or target."
    elsewhere = sorted({tool.source_id for tool in discovered
                        if tool.name == tool_name and tool.source_id != source_ref})
    if elsewhere:
        return message + f" `{tool_name}` is on source_ref " + ", ".join(repr(s) for s in elsewhere[:5]) + "."
    names = sorted({tool.name for tool in discovered if tool.source_id == source_ref})
    close = difflib.get_close_matches(tool_name, names, n=3, cutoff=0.5)
    if close:
        return message + " Close names on this source: " + ", ".join(close) + "."
    return message + " list_tools shows the current names."


# Inline small schemas for a short page or a single exact name on a longer
# page. describe_tool remains available for full guidance and larger schemas.
_INLINE_SCHEMA_PAGE = 3
_INLINE_SCHEMA_CHARS = 4000


_ARGUMENT_NAMES = 12


def _argument_names(schema) -> dict[str, list[str]]:
    """The exact names alone. Without them a model invents names such as ``user_id`` for ``user``.

    A marker inside a name is copied into the call, so the two kinds are separate.
    """
    properties = schema.get("properties")
    if not isinstance(properties, dict) or not properties:
        return {}
    required = schema.get("required")
    required = [name for name in required if name in properties] if isinstance(required, (list, tuple)) else []
    optional = [str(name) for name in properties if name not in required]
    return {key: names[:_ARGUMENT_NAMES] for key, names in
            (("required_arguments", required), ("optional_arguments", optional)) if names}


def _listed_descriptor_wire(tool, *, include_schema: bool) -> dict[str, Any]:
    schema = dict(tool.input_schema)
    compact = {**_compact_descriptor_wire(tool), **_argument_names(schema)}
    if not include_schema:
        return compact
    try:
        size = len(json.dumps(schema, default=str))
    except (TypeError, ValueError):
        return compact
    if size > _INLINE_SCHEMA_CHARS:
        return compact
    return {**_compact_descriptor_wire(tool), "input_schema": schema}


async def _list_scoped_tools_impl(
    pool: Any,
    source_ref: str | None = None,
    query: str | None = None,
    limit: int = _DEFAULT_DISCOVERY_PAGE_SIZE,
    offset: int = 0,
) -> dict[str, Any]:
    catalog, context = _authorized_catalog(pool)
    if source_ref is not None and (not isinstance(source_ref, str) or not source_ref.strip()):
        raise ValueError("source_ref must be an exact nonempty source reference")
    if query is not None and (not isinstance(query, str) or len(query) > 512):
        raise ValueError("query must be a string of at most 512 characters")
    if source_ref is None and not (query or "").strip():
        raise ValueError("A query is required to search across capability sources")
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise TypeError("limit must be an integer")
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise TypeError("offset must be an integer")
    if limit < 1 or limit > _MAX_DISCOVERY_PAGE_SIZE:
        raise ValueError(f"limit must be between 1 and {_MAX_DISCOVERY_PAGE_SIZE}")
    if offset < 0:
        raise ValueError("offset must be non-negative")

    from .ranking import rank_tools, rank_sources
    # Family names search all authorized computers. Each returned reference
    # still names one exact registration; a qualified ID stays exact.
    family = source_ref if source_ref in COMPUTER_SOURCES else None
    discovered = (await catalog.discover(context, source_family=family) if family
                  else await catalog.discover(context, source_id=source_ref))
    resolved_from = None
    if source_ref is not None and not discovered:
        canonical = canonical_source(source_ref)
        if canonical in COMPUTER_SOURCES and canonical != source_ref:
            discovered = await catalog.discover(context, source_family=canonical)
            if discovered:
                family = canonical
                resolved_from, source_ref = source_ref, canonical
        if not discovered:
            discovered = await catalog.discover(context)
    if source_ref is not None and not family and not any(tool.source_id == source_ref for tool in discovered):
        canonical = canonical_source(source_ref)
        if canonical != source_ref and any(tool.source_id == canonical for tool in discovered):
            resolved_from, source_ref = source_ref, canonical
    if source_ref is None:
        hidden = hide_aliases(tool.source_id for tool in discovered)
        candidates = [tool for tool in discovered if tool.source_id not in hidden]
    else:
        candidates = [tool for tool in discovered if tool.source_id == source_ref or
                      (family and (descriptor_target(tool) or {}).get("source") == family)]
        if not candidates:
            for candidate in dict.fromkeys((source_ref, canonical_source(source_ref))):
                if await catalog.temporarily_unavailable_sources(context, source_id=candidate):
                    return _discovery_status("temporarily_unavailable", source_ref=candidate,
                                             query=query or "", total=0, offset=offset,
                                             limit=limit, has_more=False, tools=[])
            known = sorted({tool.source_id for tool in discovered})
            raise LookupError(f"No authorized source {source_ref!r}. Current sources: {', '.join(known)}")
    ranked = rank_tools(candidates, query or "")
    page = ranked[offset : offset + limit]
    short_page = len(page) <= _INLINE_SCHEMA_PAGE
    name = (query or "").strip()
    # A name may refer to another target outside this page. Count all authorized
    # matches before singling out a tool, without changing rank or pagination.
    unique = not short_page and bool(name) and sum(tool.name == name for tool in ranked) == 1
    result = {
        "source_ref": source_ref,
        "query": query or "",
        "total": len(ranked),
        "offset": offset,
        "limit": limit,
        "has_more": offset + len(page) < len(ranked),
        "tools": [
            _listed_descriptor_wire(tool, include_schema=short_page or (unique and tool.name == name))
            for tool in page
        ],
    }
    if family and any(tool.source_id != family for tool in candidates):
        result["target_hint"] = ("Choose the exact computer. Copy its tool_ref, or its full source_ref, "
                                 "target_label and tool name. Identifiers are local to that computer.")
    if resolved_from is not None:
        result["resolved_from"] = resolved_from
    if result["has_more"]:
        result["next_offset"] = offset + len(page)
    if any("input_schema" not in tool for tool in result["tools"]):
        result["schema_hint"] = ("For a missing schema call tool_search_describe_tool with source_ref "
                                 "and tool_name. Include target_label when multiple targets match.")
    from openagent_core.read_convergence import repeated_search
    exact = [tool for tool in page if tool.name == name]
    if len(exact) == 1 and repeated_search(context.coalescing_key, name):
        # Some models search for a tool again and again instead of calling it.
        result["hint"] = (f"You already found {name}. A search does not run it. Call tool_search_call_tool with "
                          f"{json.dumps({'tool_ref': exact[0].tool_ref})} and its args.")
    if not ranked and (query or "").strip():
        if source_ref is None:
            unavailable = await catalog.temporarily_unavailable_sources(context)
            if unavailable:
                result["unavailable_sources"] = [source for source, _ in unavailable[:limit]]
                result["unavailable_sources_total"] = len(unavailable)
        presentation = getattr(pool, "discovery_presentation", None)
        overrides = getattr(presentation, "source_summaries", None)
        suggestions = rank_sources(discovered, query or "", overrides)[:3]
        result["suggestions"] = suggestions
        result["hint"] = ("No tool matched these words. Try other words for the same action, or list a "
                          "likely source with tool_search_list_tools(source_ref=...) and no query.")
    return result


def _discovery_status(status, **fields):
    """Keep the original lookup contract, but flag a failed provider call as an error."""
    from openagent_core.runtime import current_provider_tool_call_id
    result = {"status": status, **fields}
    if current_provider_tool_call_id() is None:
        return result
    from openagent_core.mcp._runtime.function import ToolResult
    recovery = ("Refresh list_tools and verify the same target before calling it."
                if status == "stale_reference" else
                "The source is temporarily unavailable. Do not retry immediately or switch targets.")
    return ToolResult(content=_json_dump({**result, "dispatched": False, "recovery": recovery}),
                      mcp_result={"isError": True})


def _incomplete_call(tool, arguments, missing):
    """Say what to correct. The tool did not run, so the same call is safe to repeat."""
    from openagent_core.mcp._runtime.function import ToolResult
    properties = tool.input_schema.get("properties")
    unknown = [name for name in arguments if isinstance(properties, dict) and name not in properties]
    return ToolResult(content=_json_dump({
        "status": "invalid_arguments", "dispatched": False, "tool": tool.name, "missing": missing,
        **({"unknown": unknown[:_ARGUMENT_NAMES]} if unknown else {}),
        **_listed_schema(tool),
        "recovery": "The tool did not run. Correct the arguments and call it again. "
                    "Get a value you do not know from another tool or from the user.",
    }), mcp_result={"isError": True})


async def _name_as_reference(catalog, context, tool_ref):
    """A model can pass the name of a tool as its reference. Show the right one and run nothing."""
    if not isinstance(tool_ref, str) or catalog.reference_source(tool_ref) is not None:
        return None
    named = [tool for tool in await catalog.discover(context) if tool.name == tool_ref]
    if not named:
        return None
    from openagent_core.mcp._runtime.function import ToolResult
    return ToolResult(content=_json_dump({
        "status": "invalid_reference", "dispatched": False,
        "tools": [_compact_descriptor_wire(tool) for tool in named[:_INLINE_SCHEMA_PAGE]], "total": len(named),
        "recovery": f"The tool did not run. {tool_ref} is a name, not a tool_ref. " + (
            f"Call it with {json.dumps({'tool_ref': named[0].tool_ref})} and the same args." if len(named) == 1 else
            "Several targets have this tool. Copy the tool_ref of the right one."),
    }), mcp_result={"isError": True})


def _listed_schema(tool):
    listed = _listed_descriptor_wire(tool, include_schema=True)
    return {key: listed[key] for key in ("input_schema", "required_arguments", "optional_arguments") if key in listed}


async def _named_descriptor(catalog, context, source_ref, tool_name, target_label):
    _require_server_allowed(source_ref)

    def named(tools):
        return [tool for tool in tools if tool.source_id == source_ref and tool.name == tool_name]

    if source_ref in COMPUTER_SOURCES:
        discovered = await catalog.discover(context, source_family=source_ref)
        choices = sorted({(t.target_label, t.source_id) for t in discovered})
        ambiguous = len(choices) > 1 or bool(getattr(discovered, "failed_sources", ()))
        if choices and ((ambiguous and not target_label)
                        or (target_label and (target_label, source_ref) not in choices)):
            hint = ", ".join(f"{label!r} ({ref})" for label, ref in choices[:5])
            raise LookupError("Select the exact computer. Use the full source_ref and target_label "
                              f"or a tool_ref from list_tools. Available targets: {hint}")
    else:
        discovered = await catalog.discover(context, source_id=source_ref)
    matches = named(discovered)
    if not matches and source_ref not in COMPUTER_SOURCES:
        # A host may present its sources under another name.
        discovered = await catalog.discover(context)
        matches = named(discovered)
    if target_label is not None:
        matches = [tool for tool in matches if tool.target_label == target_label]
    if not matches:
        unavailable = await catalog.temporarily_unavailable_sources(context, source_id=source_ref)
        if any(target_label is None or target_label == label for _, label in unavailable):
            return None
        raise LookupError(_named_miss_hint(discovered, source_ref, tool_name))
    if len(matches) > 1:
        targets = sorted({str(tool.target_label) for tool in matches})
        raise LookupError("This tool runs on several targets; pass target_label, one of: " + ", ".join(targets))
    return matches[0]


async def _describe_scoped_tool_impl(pool: Any, tool_ref: str) -> dict[str, Any]:
    catalog, context = _authorized_catalog(pool)
    tool = await catalog.discover_reference(tool_ref, context)
    if tool is None:
        error = await catalog.reference_failure(tool_ref, context)
        if getattr(error, "status", None):
            return _discovery_status(error.status)
        raise error
    return _descriptor_wire(tool)


def _list_tools_impl(pool: Any, server: str) -> list[dict[str, Any]]:
    _require_server_allowed(server)
    toolkit = pool.toolkit_by_name(server)
    if toolkit is None:
        raise ValueError(
            f"MCP {server!r} is not loaded. Known MCPs: "
            f"{sorted(pool._toolkit_by_name)}"
        )
    out: list[dict[str, Any]] = []
    for tool_name, fn in _functions_dict(toolkit).items():
        if _tool_is_denied(server, tool_name):
            continue
        # Compact 1-line description so list_tools fits a reasonable
        # token budget even on MCPs with 40+ tools (see firebase: 44).
        desc = (getattr(fn, "description", "") or "").strip()
        first_line = desc.split("\n", 1)[0][:200] if desc else ""
        entry: dict[str, Any] = {
            "name": tool_name,
            "description": first_line,
            "classification": getattr(fn, "classification", "mutating"),
        }
        # Under the lean local profile, carry each tool's signature in the
        # listing. Measured on Qwen3-30B: without it the model reached the
        # right server and then invented argument names, and a mutation that
        # fails validation is indistinguishable from one that never ran. One
        # short line here removes a describe_tool round-trip AND the guess.
        try:
            from openagent_core.core.execution_profile import lean_local_event_active

            if lean_local_event_active():
                params = getattr(fn, "parameters", None) or {}
                properties = params.get("properties") or {}
                required = [str(name) for name in (params.get("required") or [])]
                optional = [
                    str(name) for name in properties if str(name) not in required
                ]
                if required or optional:
                    entry["required_args"] = required
                    entry["optional_args"] = optional[:8]
        except Exception:  # noqa: BLE001 - a listing must never fail on metadata
            pass
        out.append(entry)
    out.sort(key=lambda x: x["name"])
    return out


def _describe_tool_impl(pool: Any, server: str, tool: str) -> dict[str, Any]:
    _require_server_allowed(server)
    toolkit = pool.toolkit_by_name(server)
    if toolkit is None:
        raise ValueError(f"MCP {server!r} is not loaded.")
    fns = _functions_dict(toolkit)
    fn = None
    for cand in _candidate_names(server or "", tool):
        if cand in fns:
            if _tool_is_denied(server, cand):
                _deny_tool(server, cand)
            fn, tool = fns[cand], cand  # report the resolved key back
            break
    if fn is None:
        avail = sorted(fns)
        raise ValueError(
            f"MCP {server!r} has no tool {tool!r}. Available: {avail}."
            + _did_you_mean(tool, avail)
        )
    return {
        "name": tool,
        "description": getattr(fn, "description", "") or "",
        "input_schema": getattr(fn, "parameters", None) or {},
        "classification": getattr(fn, "classification", "mutating"),
    }


async def _resolve_tool(
    pool: Any, server: str, tool: str,
) -> tuple[Any, str | None]:
    """Locate the callable for ``(server, tool)``, tolerating the model's
    mechanical naming slips. Returns ``(fn, resolved_server)`` or
    ``(None, None)``.

    Only the NAMED server is searched. A missing/doubled prefix inside that
    server is still repaired, but a tool is never looked up on another MCP:
    automatic cross-server fallback is unsafe once server and client machines
    can expose identical tool leaves.
    """
    cands = _candidate_names(server or "", tool)

    toolkit = pool.toolkit_by_name(server) if server else None
    if toolkit is not None:
        # Recover from connect-time stealth-fail before reporting "no such
        # tool". See ``_ensure_functions_loaded`` for the rationale.
        fns = await _ensure_functions_loaded(toolkit, server)
        for cand in cands:
            if cand in fns:
                if _tool_is_denied(server, cand):
                    _deny_tool(server, cand)
                return fns[cand], server

    return None, None


async def _invoke_registered_tool(
    pool: Any, server: str, tool: str, args: dict | str | None,
) -> Any:
    _require_server_allowed(server)

    # ``workflow-manager`` normally lives in a subprocess and hands durable
    # work to the scheduler through SQLite. A synchronous wait=True invocation
    # inside an authenticated interactive turn is different: its workflow and
    # synchronous children belong to that same turn and must retain the exact
    # client host. Route only that case to the process-local runner installed
    # by Scheduler. wait=False, automatic turns and API/queue calls keep the
    # durable server-only path below.
    if server == "workflow-manager":
        candidates = set(_candidate_names(server, tool))
        if {"run_workflow", "workflow_manager_run_workflow"} & candidates:
            if _tool_is_denied(server, tool):
                _deny_tool(server, tool)
            from openagent_core.capabilities import DENIED_TOOL_ERROR, _tool_denied
            if _tool_denied(server, "run_workflow"):
                # Work that may call only some tools (``capabilities.only_tools``).
                raise PermissionError(DENIED_TOOL_ERROR)
            from openagent_core.core.execution_origin import current_execution_origin

            call_args = _decode_tool_args(args)
            runner = getattr(pool, "_interactive_workflow_runner", None)
            if (
                current_execution_origin() is not None
                and call_args.get("wait", True) is not False
                and callable(runner)
            ):
                unknown = set(call_args) - {
                    "id_or_name", "inputs", "wait", "timeout_s",
                }
                if unknown:
                    raise ValueError(
                        f"unexpected run_workflow arguments: {sorted(unknown)}",
                    )
                id_or_name = str(call_args.get("id_or_name") or "").strip()
                if not id_or_name:
                    raise ValueError("run_workflow requires id_or_name")
                result = await runner(
                    id_or_name,
                    inputs=call_args.get("inputs"),
                    timeout_s=int(call_args.get("timeout_s", 300)),
                )
                _clear_misses()
                return result

    fn, _resolved_server = await _resolve_tool(pool, server, tool)

    if _resolved_server is not None:
        _require_server_allowed(_resolved_server)

    if fn is not None:
        # Work that may call only some tools (``capabilities.only_tools``) is
        # refused every other one here too, also a plain callable that no
        # ``FunctionCall`` wraps.
        from openagent_core.capabilities import DENIED_TOOL_ERROR, _tool_denied
        if _tool_denied(_resolved_server or server, str(getattr(fn, "name", None) or tool)):
            raise PermissionError(DENIED_TOOL_ERROR)

    if fn is None:
        misses = _note_miss(server, tool)
        toolkit = pool.toolkit_by_name(server) if server else None
        if toolkit is None:
            raise ValueError(
                f"MCP {server!r} is not loaded. "
                f"Known MCPs: {sorted(pool._toolkit_by_name)}"
                + _repeat_warning(server, tool, misses)
            )
        avail = sorted(await _ensure_functions_loaded(toolkit, server))
        raise ValueError(
            f"MCP {server!r} has no tool named {tool!r}. "
            f"It exposes: {avail}." + _did_you_mean(tool, avail)
            + _repeat_warning(server, tool, misses)
        )
    # A call that resolves means the model is back on solid ground.
    _clear_misses()
    args = _decode_tool_args(args)
    # The runtime's ``Function`` exposes ``entrypoint``; raw callables don't.
    # Prefer ``entrypoint`` when present (matches the test fixtures in
    # ``scripts/tests/test_mcp.py``) and fall back to direct call for
    # plain functions.
    callable_to_call = getattr(fn, "entrypoint", None) or fn
    # The caller used the exact discovered reference and schema. Never silently
    # drop unknown arguments, including confirmations or idempotency keys.

    # Runtime Functions must pass through FunctionCall so their pre/post/tool
    # hooks, run context, media context and error semantics remain identical to
    # a directly model-invoked tool. Lightweight adapter/test callables keep
    # the compatibility path below.
    from openagent_core.mcp._runtime.function import Function, FunctionCall

    if isinstance(fn, Function):
        from openagent_core.runtime import current_provider_tool_call_id
        # This is an internal hop of the same provider call. A fresh FunctionCall
        # with no ID would clear its scope and detach a live run.child link from
        # the catalog invocation/card until the delegated tool finally returns.
        execution = await FunctionCall(function=fn, arguments=args,
            call_id=current_provider_tool_call_id()).aexecute()
        if execution.status != "success":
            raise RuntimeError(execution.error or f"MCP tool {tool!r} failed")
        result = execution.result
    else:
        result = callable_to_call(**args)
        if inspect.isawaitable(result):
            result = await result
    result = _coerce_to_jsonable(result)
    return _with_signature_hint(fn, tool, result)


_ARG_ERROR_MARKERS = (
    "validation error", "field required", "unexpected keyword",
    "missing 1 required", "got an unexpected",
)


def _with_signature_hint(fn: Any, tool: str, result: Any) -> Any:
    """Append the real signature when a call failed on its arguments.

    A raw pydantic dump tells a model that something is wrong, not what to send
    instead. Observed on Qwen3-30B: it called ``threads_respond`` with
    ``message`` rather than ``body_text``, read the dump, and gave up — leaving
    an approved reply unsent while the task reported success. Naming the
    accepted arguments turns a dead end into a retry that can work.
    """
    # Only a real protocol-error envelope qualifies. A vault note that happens
    # to contain the words "validation error" is DATA: enriching it would turn
    # a successful structured read into a string and break every caller that
    # reads fields off it.
    if not isinstance(result, str):
        return result
    low = result.lower()
    if not low.lstrip().startswith(("error from mcp tool", "error executing tool")):
        return result
    if not any(marker in low for marker in _ARG_ERROR_MARKERS):
        return result
    rendered = result
    params = getattr(fn, "parameters", None) or {}
    properties = params.get("properties") or {}
    if not properties:
        return result
    required = [str(name) for name in (params.get("required") or [])]
    optional = [str(name) for name in properties if str(name) not in required]
    hint = (
        f"\n\n[signature] {tool} accepts: required={required or 'none'}, "
        f"optional={optional[:8] or 'none'}. Retry with exactly these argument "
        f"names."
    )
    return rendered + hint


def _decode_tool_args(args: dict | str | None) -> dict[str, Any]:
    """Normalise provider-compatible tool arguments before any dispatch.

    Some OpenAI-compatible models encode the nested free-form ``args`` object
    as a JSON string. Decoding at the scoped boundary keeps server and client
    routing behaviour identical, while still rejecting arrays and scalars.
    """

    if isinstance(args, str):
        try:
            args = json.loads(args)
        except (TypeError, json.JSONDecodeError) as exc:
            raise ValueError(
                "args must be a JSON object or encoded JSON object"
            ) from exc
    if args is None:
        return {}
    if not isinstance(args, dict):
        raise ValueError(
            f"args must decode to an object, got {type(args).__name__}"
        )
    return args


def _stamp_execution_host(value: Any, host: dict[str, Any]) -> dict[str, Any]:
    """Attach an explicit host without dropping any MCP result fields."""

    coerced = _coerce_to_jsonable(value)
    if isinstance(coerced, dict):
        meta = coerced.get("_meta")
        meta = dict(meta) if isinstance(meta, dict) else {}
        meta["executionHost"] = host
        return {**coerced, "_meta": meta, "execution_host": host}
    return {
        "content": coerced,
        "_meta": {"executionHost": host},
        "execution_host": host,
    }


async def _call_scoped_tool_impl(pool: Any, tool_ref: str, args: dict | str | None = None) -> Any:
    catalog, context = _authorized_catalog(pool)
    result = await catalog.call_tool(tool_ref, _decode_tool_args(args), context)
    return coerce_mcp_result_to_jsonable(result)


def _embedded_video(block: dict) -> tuple[str, Any] | None:
    resource = block.get("resource")
    if block.get("type") != "resource" or not isinstance(resource, dict):
        return None
    mime = resource.get("mimeType")
    if not isinstance(mime, str):
        return None
    mime = mime.split(";", 1)[0].strip().lower()
    return (mime, resource.get("blob")) if mime.startswith("video/") else None


def _attribute_result(envelope: Any, target: dict[str, str] | None) -> Any:
    """Add the destination to the provider view only, including compact observations."""
    if not target:
        return envelope
    result = {"openagent_target": target}
    if isinstance(envelope, dict) and "openagent_target" not in envelope:
        result.update(envelope)
    else:
        result["result"] = envelope
    return result


def _without_echo(envelope: dict[str, Any]) -> Any:
    """What a result without media says, once.

    MCP servers repeat structured content as JSON text for older clients. The model
    would read and pay for both, in every later request of the run. Text and structured
    content that differ both stay.
    """
    from openagent_core.mcp.result_pages import _structured_payload

    plain = {key: value for key, value in envelope.items() if value is not None and key != "isError"}
    plain["content"] = [{key: value for key, value in block.items() if value is not None}
                        if isinstance(block, dict) else block for block in envelope["content"]]
    if set(plain) == {"content"} and len(plain["content"]) == 1:
        block = plain["content"][0]
        if isinstance(block, dict) and set(block) == {"type", "text"} and block["type"] == "text" and block["text"]:
            return block["text"]
    if set(plain) == {"content", "structuredContent"}:
        structured = _structured_payload(plain)
        if structured is not None and structured is not plain:
            return structured
    return plain if plain.keys() | {"isError"} != envelope.keys() | {"isError"} else envelope


def _command_issue(name: str | None, envelope: Any) -> str | None:
    """Inspect only a foreground shell receipt, never text within stdout."""
    if name not in ("shell_exec", "shell_shell_exec") or not isinstance(envelope, dict):
        return None
    if envelope.get("isError"):
        return None
    receipt = envelope.get("structuredContent", envelope)
    if not isinstance(receipt, dict) or not {"stdout", "stderr", "exit_code"} <= receipt.keys():
        return None
    code = receipt["exit_code"]
    if receipt.get("timed_out") is True:
        return "Command timed out."
    if receipt.get("signal"):
        return "Command stopped by signal."
    if type(code) is int and code != 0:
        return f"Nonzero exit ({code}). Check whether this was expected."
    if receipt.get("truncated_stdout") is True or receipt.get("truncated_stderr") is True:
        return "Command output incomplete. Check missing evidence with a bounded read."
    return None


async def _model_visible_result(envelope: Any, *, video_frame_extractor=None, target=None) -> Any:
    """Give the model MCP images and opt-in video frames without altering the wire envelope.

    Tool-search is an in-process tool. Returning its JSON envelope directly
    turns an MCP screenshot into a long base64 *text* tool result. The provider
    cannot see the pixels and may invent a description. Other callers still
    receive the exact envelope from ``_call_scoped_tool_impl``.
    """
    if not isinstance(envelope, dict) or not isinstance(envelope.get("content"), list):
        return _attribute_result(envelope, target)
    from openagent_core.mcp._runtime.function import ToolResult

    blocks = envelope["content"]
    failed = envelope.get("isError") is True
    if not any(isinstance(block, dict) and (
        block.get("type") == "image" or _embedded_video(block) is not None
    ) for block in blocks):
        visible = _attribute_result(_without_echo(envelope), target)
        if failed:
            shown = visible if isinstance(visible, str) else _json_dump(visible)
            return ToolResult(content=f"Error from MCP tool: {shown}", mcp_result=envelope)
        return visible

    from openagent_core.stream.media import Image
    from openagent_core.core._runner.utils.mcp import (
        _MCP_CONTENT_MAX_ITEMS,
        _MCP_MEDIA_MAX_TOTAL_BYTES,
        _bounded_mcp_text,
        _decode_mcp_base64,
    )
    from openagent_core.models.video_frames import MAX_VIDEO_PREVIEW_BYTES

    text_parts: list[str] = []
    images: list[Image] = []
    media_bytes = 0
    video_count = 0
    for index, block in enumerate(blocks[:_MCP_CONTENT_MAX_ITEMS]):
        if not isinstance(block, dict):
            continue
        if block.get("type") == "text":
            bounded, _ = _bounded_mcp_text(block.get("text"), label="MCP text content")
            if bounded:
                text_parts.append(bounded)
        elif block.get("type") == "image":
            try:
                data = _decode_mcp_base64(
                    block.get("data"),
                    label="MCP image",
                    remaining_bytes=_MCP_MEDIA_MAX_TOTAL_BYTES - media_bytes,
                )
            except ValueError as exc:
                text_parts.append(f"[Rejected MCP image: {exc}]")
                continue
            media_bytes += len(data)
            mime = block.get("mimeType") or "image/png"
            images.append(Image(content=data, mime_type=mime))
            if not failed:
                marker = await _tool_image_delivery_marker(data, mime, index)
                if marker:
                    text_parts.append("To deliver this image to the user, include this exact marker "
                        "in the final reply: " + marker)
        elif (video := _embedded_video(block)) is not None:
            video_count += 1
            mime, blob = video
            if envelope.get("isError") is True or video_frame_extractor is None or mime != "video/mp4":
                text_parts.append("[Embedded video retained without a visual preview.]")
                continue
            if video_count > _MCP_VIDEO_MAX_PREVIEWS:
                text_parts.append("[Embedded video preview limit reached for this tool result.]")
                continue
            try:
                data = _decode_mcp_base64(
                    blob,
                    label="MCP embedded video",
                    remaining_bytes=min(MAX_VIDEO_PREVIEW_BYTES, _MCP_MEDIA_MAX_TOTAL_BYTES - media_bytes),
                )
            except ValueError as exc:
                text_parts.append(f"[Rejected MCP embedded video: {exc}]")
                continue
            media_bytes += len(data)
            frames = await video_frame_extractor.extract(data, mime)
            if not frames:
                text_parts.append("[Embedded video could not be sampled.]")
                continue
            stamps = []
            for frame in frames:
                images.append(Image(content=frame.content, mime_type="image/jpeg"))
                stamps.append(f"image {len(images)} at {frame.timestamp_seconds:.3f}s")
            text_parts.append("[Embedded video visual samples, without audio: " + ", ".join(stamps) + ".]")
    if len(blocks) > _MCP_CONTENT_MAX_ITEMS:
        text_parts.append(f"[Omitted {len(blocks) - _MCP_CONTENT_MAX_ITEMS} additional MCP content items]")
    if images:
        text_parts.append(f"[{len(images)} image(s) returned by the tool. Only inspect the pixels if a preview is provided.]")
    if target:
        # Keep the provenance with the preview, ahead of any untrusted text.
        text_parts.insert(0, "openagent_target " + json.dumps(target, ensure_ascii=False))
    if failed:
        text_parts.insert(0, "Error from MCP tool.")
    summary, _ = _bounded_mcp_text(
        "\n".join(text_parts), label="MCP combined tool output",
        max_chars=200_000, max_bytes=512 * 1024,
    )
    return ToolResult(content=summary, images=images or None, mcp_result=envelope)


async def _tool_image_delivery_marker(content: bytes, mime: str, index: int) -> str | None:
    """Give admitted pixels an optional current-session delivery reference."""
    import mimetypes

    extension = mimetypes.guess_extension(mime) or ".bin"
    from openagent_core.artifacts import tool_delivery_marker

    return await tool_delivery_marker(content, mime, f"tool-image-{index + 1}{extension}")




async def _call_tool_impl(pool: Any, source_ref: str, tool: str, args: dict | str | None = None) -> Any:
    """Compatibility logical binding; all authorization uses the public catalog."""
    from openagent_core.engine import call_tool
    return await call_tool(pool, source_ref, tool, _decode_tool_args(args))


def _json_dump(value: Any) -> str:
    return json.dumps(value, indent=2, default=str)


# ── Native runtime adapter ──────────────────────────────────────────


def build_runtime_toolkit(*, pool: Any | None = None) -> Any:
    """Return a runtime ``Toolkit`` with discovery and opt-in named calls.

    The runtime function names mirror the convention used by subprocess
    MCPs: ``<sanitised-server-name>_<tool>``. The pool's
    ``_safe_prefix`` would normally do this for subprocess specs;
    in-process Toolkits skip that step (no ``tool_name_prefix``
    constructor arg), so we apply the prefix manually.
    """
    from openagent_core.mcp._runtime import Toolkit
    from openagent_core.mcp.pagination import collection_page, page_character_budget
    from openagent_core.mcp.result_pages import ModelResultPages

    if pool is None:
        raise RuntimeError("tool-search runtime adapter requires a pool kwarg")

    pages = ModelResultPages()

    async def present_result(envelope: Any, target: dict[str, str] | None) -> Any:
        from openagent_core.runtime import current_runtime
        service = getattr(current_runtime(), "service", None)
        extractor = service("media.tool_video_frame_extractor") if callable(service) else None
        return await _model_visible_result(envelope, video_frame_extractor=extractor, target=target)

    async def invoke_for_model(catalog, context, tool_ref, args):
        invocation = secrets.token_urlsafe(24)
        from openagent_core.capabilities import CapabilityUnavailable, PreDispatchReferenceError
        from openagent_core.read_convergence import in_request_order, model_tool_request
        try:
            with model_tool_request(invocation):
                # Resolve only the destination already bound to this reference.
                # Reveal it only after successful admission and publication.
                target = None
                if binding := catalog.reference_target(tool_ref):
                    source, label, details = binding
                    target = {**details, "target_label": label, "source_ref": source}
                if (named := await _name_as_reference(catalog, context, tool_ref)) is not None:
                    return named
                arguments = _decode_tool_args(args)
                if missing := catalog.missing_arguments(tool_ref, arguments):
                    descriptor = await catalog.discover_reference(tool_ref, context)
                    if descriptor is not None:
                        return _incomplete_call(descriptor, arguments, missing)
                async with in_request_order(catalog.ordered_source(tool_ref)):
                    value = await catalog.call_tool(tool_ref, arguments, context, call_id=invocation)
                envelope = coerce_mcp_result_to_jsonable(value)
                issue = _command_issue(catalog.reference_name(tool_ref), envelope)
                result = pages.first(envelope, context=context, tool_ref=tool_ref, invocation=invocation)
                visible = await present_result(result, target)
                if issue and isinstance(visible, (dict, str)):
                    from openagent_core.mcp._runtime.function import ToolResult
                    # Keep pagination and destination. This status is for the model
                    # and its execution trace only. Never replay a command.
                    shown = visible if isinstance(visible, str) else _json_dump(visible)
                    return ToolResult(
                        content=issue + " Verify the outcome before reporting success. "
                                "Do not blindly repeat writes.\n" + shown,
                        mcp_result={"isError": True},
                    )
                return visible
        except PreDispatchReferenceError as error:
            # An observer may make another lookup after the requested tool
            # already executed. Only this invocation's admission is actionable.
            if error.call_id != invocation:
                raise CapabilityUnavailable("Tool outcome is unconfirmed; do not repeat the action") from error
            return _discovery_status(error.status)

    async def tool_search_list_servers(
        offset: int = 0, limit: int = _DEFAULT_DISCOVERY_PAGE_SIZE,
        query: str | None = None,
    ) -> list[dict[str, Any]] | dict[str, Any]:
        """List the capability sources you can use this turn: what each is
        for, the computer or account it acts on (target_label) and how many
        tools it has.

        Use it when the <capabilities> map in your prompt is truncated, when
        you need to page through many sources, or to find the source for a
        named device. Do not use it to find a tool: call list_tools with
        words for the action instead. The query matches source names,
        descriptions, older source names and target labels; every word must
        match. Follow every next_offset before declaring a source or device
        absent, and never substitute another computer for one the user named.

        Args:
            offset: Zero-based position; pass the previous next_offset to continue.
            limit: Page size from 1 to 50.
            query: Optional words from a source's name, purpose or target.
        """
        if type(offset) is not int or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        if type(limit) is not int or not 1 <= limit <= _MAX_DISCOVERY_PAGE_SIZE:
            raise ValueError(f"limit must be between 1 and {_MAX_DISCOVERY_PAGE_SIZE}")
        sources = await _list_scoped_servers_impl(pool)
        if query is not None:
            if not isinstance(query, str) or len(query) > 512:
                raise ValueError("query must be a string of at most 512 characters")
            from .ranking import filter_sources
            found = filter_sources(sources, query)
            if sources and not found:
                # Models often search here for a tool. Do not leave them with an empty list.
                return {"sources": [], "next_offset": None, "hint": (
                    "No source matched every word. Call tool_search_list_tools with the same query to find a "
                    "tool, or call this tool without a query to list the sources.")}
            sources = found
        page = collection_page(sources, offset, limit, page_character_budget())
        end = offset + len(page)
        if offset == 0 and end == len(sources):
            return page
        return {"sources": page, "next_offset": end if end < len(sources) else None}

    async def tool_search_list_tools(
        source_ref: str | None = None,
        query: str | None = None,
        limit: int = _DEFAULT_DISCOVERY_PAGE_SIZE,
        offset: int = 0,
    ) -> dict[str, Any]:
        """Find the tool for a job and return its exact tool_ref.

        Pass the source_ref from <capabilities> and an exact tool name or a
        few words for the action. Omit source_ref to search every source.
        For computer-control or agent-in-chrome the bare source lists all
        authorized destinations. The full source_ref fixes one destination.
        With no query it lists the source's tools. Check the target and use
        input_schema to build call_tool arguments. Use describe_tool for
        missing schemas or fuller guidance. If nothing matches, retry with
        other words or list a suggested source.

        Args:
            source_ref: Source from <capabilities> or list_servers (an older
                name such as ``scheduler`` also resolves). Omit to search
                every source; a query is then required.
            query: An exact tool name or words such as ``create adset``. Use a
                narrow query and limit=5 to find an unknown capability.
            limit: Page size from 1 to 50. Defaults to 20.
            offset: Zero-based page offset. Increase it while ``has_more`` is true.
        """
        return await _list_scoped_tools_impl(pool, source_ref, query, limit, offset)

    async def tool_search_describe_tool(
        tool_ref: str | None = None, source_ref: str | None = None,
        tool_name: str | None = None, target_label: str | None = None,
    ) -> dict[str, Any]:
        """Return a tool's full description and JSON input schema.

        Use it when list_tools omitted input_schema or you need the full
        instructions. Pass source_ref and tool_name together or copy tool_ref
        exactly. Run list_tools again if the reference is stale or revoked.

        Args:
            tool_ref: Exact reference returned by list_tools.
            source_ref: Exact source ID for a named lookup.
            tool_name: Exact tool name on that source.
            target_label: Exact computer or account for an ambiguous named lookup.
        """
        if tool_ref is None:
            if not source_ref or not tool_name:
                raise ValueError("Pass tool_ref or both source_ref and tool_name")
            catalog, context = _authorized_catalog(pool)
            descriptor = await _named_descriptor(catalog, context, source_ref, tool_name, target_label)
            if descriptor is None:
                return _discovery_status("temporarily_unavailable", source_ref=source_ref)
            return _descriptor_wire(descriptor)
        if any(value is not None for value in (source_ref, tool_name, target_label)):
            raise ValueError("Pass tool_ref alone or use a named lookup")
        return await _describe_scoped_tool_impl(pool, tool_ref)

    async def tool_search_call_tool(
        tool_ref: str | None = None, args: dict | str | None = None,
        result_cursor: str | None = None, result_query: str | None = None,
    ) -> Any:
        """Call a discovered tool and return its result.

        Every tool except discovery itself is called this way, with the exact
        tool_ref from list_tools and the arguments its input_schema
        requires. The reference fixes the tool and the computer it runs on: on
        failure, read the error and fix the arguments (describe_tool shows
        the schema) rather than calling a similar tool on another target. A
        long result arrives in pages under openagent_pages; read further
        pages with result_cursor alone instead of calling the tool again.

        Args:
            tool_ref: Exact opaque reference returned by discovery. It fixes the target and tool.
            args: Target tool arguments as a nested object. Copy required
                properties from the tool's input_schema into this object.
                A JSON-encoded object string is also accepted for provider
                compatibility.
            result_cursor: To read a further page from openagent_pages, pass
                its exact result_cursor alone. This reads the existing result
                in the same run and does not invoke the tool again.
            result_query: With a cursor, search all saved rows including earlier
                pages for a case-insensitive substring. Continue with the new cursor.
        """
        catalog, context = _authorized_catalog(pool)
        from openagent_core.read_convergence import result_cursors
        if tool_ref and result_cursors() == {}:
            # No page exists in this run, so an invented cursor can only mean a new call.
            result_cursor = result_query = None
        if result_cursor is not None:
            # Without a tool_ref this cannot be a new invocation, so arguments
            # repeated from the original call are ignored. With a tool_ref the
            # intent is ambiguous: say so instead of guessing.
            if tool_ref is not None:
                raise ValueError("Pass only result_cursor to read another result page. "
                                 "To call the tool again, leave result_cursor out.")
            return await pages.next(result_cursor, catalog=catalog, context=context, query=result_query)
        if result_query is not None:
            raise ValueError("result_query requires a result_cursor, not a new invocation")
        if not tool_ref:
            raise ValueError("tool_ref is required for a new invocation")
        return await invoke_for_model(catalog, context, tool_ref, args)

    async def tool_search_call_named_tool(
        source_ref: str, tool_name: str, args: dict | str | None = None,
        target_label: str | None = None,
    ) -> Any:
        """Call a tool by its source and exact name, without a tool_ref.

        Use the source_ref and tool name shown in the <capabilities> map or
        returned by list_tools. The name stays valid across turns and
        restarts, unlike a tool_ref. Same tool, same target, same
        authorization as tool_search_call_tool; read describe_tool's schema
        first when unsure of the arguments.

        Args:
            source_ref: Exact capability source ID, as in the map or list_tools.
            tool_name: Exact tool name, as returned by list_tools.
            args: Target tool arguments as an object, or as a JSON-encoded object string.
            target_label: The computer or account to act on, as after @ in the
                map. Required only when the source runs on several targets.
        """
        catalog, context = _authorized_catalog(pool)
        presentation = pool.discovery_presentation
        if (presentation.named_calls != "authorized"
                and (source_ref, tool_name) not in presentation.named_tools):
            raise PermissionError("Named calls are not enabled for this destination")
        descriptor = await _named_descriptor(catalog, context, source_ref, tool_name, target_label)
        if descriptor is None:
            return _discovery_status("temporarily_unavailable", source_ref=source_ref)
        return await invoke_for_model(catalog, context, descriptor.tool_ref, args)

    tools = [tool_search_list_servers, tool_search_list_tools,
             tool_search_describe_tool, tool_search_call_tool]
    if (pool.discovery_presentation.named_tools
            or pool.discovery_presentation.named_calls == "authorized"):
        tools.append(tool_search_call_named_tool)
    toolkit = Toolkit(name="tool-search", tools=tools)
    toolkit._openagent_catalog_broker = True
    if pool.discovery_presentation.hot_tools:
        async def authorized_hot_tools():
            return await hot_tools_for_run(pool)
        toolkit.authorized_hot_tools = authorized_hot_tools
    for function in _functions_dict(toolkit).values():
        function.process_entrypoint()
        description = pool.discovery_presentation.tool_descriptions.get(function.name)
        if description is not None:
            function.description = description
    return toolkit
