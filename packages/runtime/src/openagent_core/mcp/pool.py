"""Process-level pool of MCP toolkits, owned by the Agent.

This replaces the previous in-house ``MCPRegistry`` + ``MCPTools`` pair. The
native runtime ships its own production-grade MCP integration, so OpenAgent owns
only the *product* layer:

  - which servers are configured (``DEFAULT_MCPS``, ``BUILTIN_MCP_SPECS``)
  - how to resolve a server name into a runnable command + env
  - per-server token wiring (messaging MCP credentials, scheduler DB path)

Concretely:

  - ``NativeProvider`` consumes ``pool.runtime_toolkits`` — a list of runtime
    ``MCPTools`` instances that the pool owns and connects once. Multiple
    ``NativeProvider`` instances (the team members under
    ``ModelDispatcher``) share the same toolkit list, so we don't spawn N
    copies of each MCP server process.

The pool also exposes ``server_summary()`` and ``dormant_servers()`` so the
Agent can inject runtime MCP state into the system prompt (e.g. "messaging
is configured but has no tools — set TELEGRAM_BOT_TOKEN to enable").
"""

from __future__ import annotations

from openagent_core.configuration import runtime_environment
import asyncio
import contextvars
import importlib
import inspect
import logging
import math
import os
import shutil
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from openagent_core.core.logging import elog
from openagent_core.discovery import DiscoveryPresentation
from openagent_core.mcp.builtins import (
    BUILTIN_MCP_SPECS,
    DEFAULT_MCPS,
    resolve_builtin_entry,
    resolve_default_entry,
)

logger = logging.getLogger(__name__)


# Priority order used by ``*_under_budget`` to decide which subprocess MCPs
# appear in the upfront tool list when the total tool count exceeds the
# budget. MCPs listed here win their slot before alphabetical order kicks
# in; trimmed MCPs remain *connected* and reachable via ``tool-search`` —
# the model just has to discover them lazily. Override at runtime by
# setting ``OPENAGENT_MCP_PRIORITY`` to a comma-separated list of MCP
# names (e.g. ``vault,messaging,shell``); names not in the list fall back
# to alphabetical position.
_DEFAULT_MCP_PRIORITY: tuple[str, ...] = (
    "vault",        # long-term memory — keep hot, the user relies on it
    "messaging",    # platform-native Telegram primitives
    "shell",        # run commands / scripts
    "editor",       # file edits
    "filesystem",   # read/list paths
    "web-search",   # quick lookup
    "scheduler",    # cron / reminders
    "agent-federation", # consult federated peer agents — keep discoverable
)


def _mcp_priority_order() -> tuple[str, ...]:
    raw = (runtime_environment().get("OPENAGENT_MCP_PRIORITY") or "").strip()
    if not raw:
        return _DEFAULT_MCP_PRIORITY
    parsed = tuple(seg.strip() for seg in raw.split(",") if seg.strip())
    return parsed or _DEFAULT_MCP_PRIORITY


def _mcp_priority_key(name: str) -> tuple[int, str]:
    """Sort key: (priority-rank, name). Lower rank wins. Unknown MCPs get
    a rank past every priority slot so the priority list always sorts
    first; ties (and unknowns) fall back to alphabetical name order.
    """
    order = _mcp_priority_order()
    try:
        rank = order.index(name)
    except ValueError:
        rank = len(order)
    return (rank, name)


# Tokens that must be forwarded from os.environ into the messaging MCP
# subprocess env. The runtime's MCPTools filters env to a safe subset by
# default, so we have to copy these explicitly.
_MESSAGING_TOKEN_ENV_VARS = (
    "TELEGRAM_BOT_TOKEN",
    "DISCORD_BOT_TOKEN",
    "GREEN_API_ID",
    "GREEN_API_TOKEN",
)

# Per-MCP-call timeout. The runtime's MCPTools defaults to 10s, which was too
# tight for cold-start tool calls against npx-launched servers; we bumped to
# 30s and then hit the opposite problem — 30s is *catastrophically* tight for
# tools that legitimately run for minutes, like ``shell_exec`` driving a
# macOS Electron build. A 30-min ceiling matches the shell MCP's own
# MAX_TIMEOUT so the runtime wrapper doesn't cut the call off before the tool
# itself would. Individual MCP tools still enforce their own shorter bounds
# (web-search: 6-10s per fetch, search-engine: 10s per query), so this cap
# only kicks in when a tool is genuinely stuck past its own limit.
_MCP_TIMEOUT_SECONDS = 1800

# Per-MCP *handshake* timeout, distinct from the per-call timeout above.
# This bounds how long a single MCP's ``__aenter__`` can block before the
# pool moves on. Without it, a dead stdio binary (e.g. a symlink in
# ``~/.local/share/uv/`` that no longer points anywhere after a disk
# resize) can pin the whole agent on startup: the subprocess spawn hangs
# inside anyio, the pool never completes, systemd can't tell anything is
# wrong, and telegram becomes unresponsive. 30s is generous for healthy
# handshakes (npx/uv cold-starts usually finish in <5s) and short enough
# that a single broken server is a recoverable blip, not a total outage.
_MCP_CONNECT_TIMEOUT = 30

# Per-MCP *shutdown* timeout — bounds how long we wait for one toolkit's
# supervisor task to exit after we signal it. Matches the handshake
# timeout philosophy: most stdio MCPs drain in milliseconds, but a stuck
# subprocess that ignores SIGTERM could otherwise pin the whole shutdown.
_MCP_CLOSE_TIMEOUT = 5

# Dormant-MCP recovery, for the "stealth-fail" handshake mode.
#
# The runtime's ``MCPTools.initialize()`` (≤ v2.6.4) wraps the actual init in
# ``except (RuntimeError, BaseException): log_error(...)``. When the wrapped
# ``session.initialize()`` / ``build_tools()`` calls raise — typically
# because anyio's TaskGroup surfaces a ``BaseExceptionGroup`` from a
# concurrently-cancelled subprocess scope on a busy host — the runtime
# swallows the error, leaves ``_initialized = False``, returns from
# ``__aenter__`` normally, and reports zero tools. The pool sees a "successful"
# enter with ``functions == {}`` and marks the MCP dormant for the rest of the
# session even though the subprocess is healthy and a second handshake
# would succeed.
#
# Field evidence (example-agent, 2026-05-05): on a freshly-restarted
# persona with 20 MCPs configured, 16 came up with 0 tools — every
# subprocess MCP except the four cheapest cold-starts. A manual restart
# of the affected agent recovered them in <2s each. Pattern is "TaskGroup
# under load", not "MCP fundamentally broken".
#
# Mitigation: when the count comes back zero on a successfully-entered
# toolkit, retry ``toolkit.initialize()`` directly a few times with light
# backoff before giving up. The retry is idempotent on the runtime side
# (``if self._initialized: return``), and bounded so a permanently-broken
# MCP still dormants out within a handful of seconds.
_DORMANT_RECOVERY_ATTEMPTS = 3
# Bumped from 15s → 30s after v0.12.51 production data showed the bypass
# bottoming out on TimeoutError for slow Python-builtin MCPs (workflow-
# manager, scheduler, mcp-manager, model-manager). These spawn the
# frozen openagent binary recursively, which extracts the ~220 MB
# PyInstaller archive to /tmp/_MEIxxxxx/ per process; under cold-start
# clustering the disk + import cost can push session.initialize past
# 15s. 30s leaves headroom for a worst-case host without making a
# permanently-broken MCP block startup unreasonably long (3 attempts
# × 30s = 90s upper bound, still well below systemd's 1-minute
# Restart= window).
_DORMANT_RECOVERY_TIMEOUT = 30
_DORMANT_RECOVERY_BACKOFF = 0.5

# Cold-start stagger between subprocess MCP spawns.
#
# Field evidence (example-agent-agent post-v0.12.51 deploy, 2026-05-05):
# 12/20 MCPs came up cleanly via the dormant-recovery loop, but 8 — all
# slow Python builtins or first-spawn npm packages — still hit
# ``TimeoutError`` in ``session.initialize`` with
# ``bypassed_agno_swallow=True``. Trace pattern:
#   anyio/streams/memory.py:receive_nowait → WouldBlock
#   → CancelledError on memory_stream.receive
#   → wrapped by asyncio.timeouts.__aexit__ in TimeoutError
# Translation: the subprocess is still bootstrapping (PyInstaller
# extract / npm cache miss / Python import graph) when we start
# polling for its initialize() response. The pipe is empty; we time
# out; the runtime swallows; pool flags dormant.
#
# Sleeping a fixed amount between subprocess spawns spreads the
# disk-I/O and CPU cost over wallclock instead of stacking it inside
# one cold-start window. The sequential ``for`` loop already serialises
# spawns at the runtime-pool level; the stagger adds kernel-level
# breathing room that lets the previous spawn at least finish its
# PyInstaller extract before the next one starts thrashing the same
# /tmp filesystem.
#
# 250 ms is the sweet spot from the production trace: long enough
# that workflow-manager finishes its archive extract before we move
# on (~150 ms observed), short enough that 20 MCPs add only ~5 s to
# total startup time — negligible against systemd's 30 s post-boot
# bridge polling delay.
#
# The pause is applied only after a spawn that did not settle (no
# handshake, or no catalog). After a completed handshake and tool
# listing the previous subprocess has nothing left to extract, and
# the pause was pure waiting: 0.75 s of every start with four servers.
_STARTUP_STAGGER_SECONDS = 0.25

# Errors that indicate the MCP session's underlying transport is
# closed and no amount of re-calling ``session.initialize()`` will
# recover it. When recovery exhausts its attempts AND every attempt
# raised one of these, the in-place retry loop is structurally pointless
# — we need a fresh subprocess + fresh stdio streams. ``connect_all``
# acts on this by re-running ``_build_and_enter_toolkit`` for the spec
# (see the re-spawn branch around line 685).
#
# Discovered 2026-05-23 on example-product-b-music/example-orchestrator v0.13.29: workflow-manager
# specifically (not its sibling Python MCPs) repeatedly came up
# dormant with the recovery loop emitting three identical
# ``ClosedResourceError`` failures from ``send_nowait`` on the
# stdio_client's write stream. The runtime's blanket-except inside
# ``MCPTools.initialize()`` swallows the original cause (a separate
# Instrument task to surface that), but the *symptom* — dead session
# inherited by recovery — is universal and worth handling without
# waiting on the upstream root cause.
# Use the same recursive classifier as call-time recovery. The MCP SDK wraps
# a closed stream as McpError("Connection closed"), including in exception
# groups; testing only the outer exception's class misses that signal.

# anyio delivers a cancel-scope cancellation on asyncio as
# ``task.cancel("Cancelled via cancel scope <id>")`` (anyio's own
# ``is_anyio_cancellation`` checks the same prefix). The supervisor task is the
# host of every task group its toolkit's transport and session open, so a
# crashed transport worker (one failed HTTP request is enough: the SDK runs
# each POST as a child of the transport task group) cancels the supervisor with
# that reason. A shutdown never does: ``_shutdown_supervisor`` and
# ``_run_replacement`` set ``closing`` before they wake or cancel it.
_ANYIO_SCOPE_CANCEL_PREFIX = "Cancelled via cancel scope "


def _is_anyio_scope_cancel(exc: BaseException) -> bool:
    args = getattr(exc, "args", ()) or ()
    return bool(args) and isinstance(args[0], str) and args[0].startswith(_ANYIO_SCOPE_CANCEL_PREFIX)


# Streamable-HTTP connect bound. The read timeout below is per server; how
# long a TCP/TLS connect may take is not a property of the tool being called.
_MCP_HTTP_CONNECT_TIMEOUT = 30.0


def _env_float(name: str) -> float | None:
    raw = (runtime_environment().get(name) or "").strip()
    if not raw:
        return None
    try:
        value = float(raw)
    except ValueError:
        logger.warning("Ignoring %s=%r: not a number", name, raw)
        return None
    return value if math.isfinite(value) and value > 0 else None


def _mcp_read_timeout_seconds(name: str) -> int | None:
    """Per-server MCP read timeout override, in seconds (None = default).

    ``OPENAGENT_MCP_READ_TIMEOUT_<NAME>`` (name upper-cased, every other
    character as ``_``; e.g. ``OPENAGENT_MCP_READ_TIMEOUT_REMOTE``) wins over
    ``OPENAGENT_MCP_READ_TIMEOUT_SECONDS``. Without either, a URL server keeps
    the SDK parameters' 30 s (``MCPTools`` takes the smaller of its own
    ``timeout_seconds`` and the transport's ``timeout``) and a stdio server
    keeps ``_MCP_TIMEOUT_SECONDS``.
    """
    suffix = "".join(ch if ch.isalnum() else "_" for ch in str(name or "").upper())
    value = _env_float(f"OPENAGENT_MCP_READ_TIMEOUT_{suffix}") if suffix else None
    if value is None:
        value = _env_float("OPENAGENT_MCP_READ_TIMEOUT_SECONDS")
    # Whole seconds: MCPTools truncates the transport timeout with int().
    return max(1, math.ceil(value)) if value is not None else None


def _bounded_connect_http_client(headers=None, timeout=None, auth=None):
    """``isolated_http_client`` with the connect phase kept at 30 s even when
    a server's read timeout is raised, so an unreachable endpoint still fails
    fast."""
    import httpx
    from openagent_core.mcp._runtime.mcp.params import isolated_http_client

    if isinstance(timeout, httpx.Timeout) and timeout.connect is not None:
        timeout = httpx.Timeout(
            connect=min(timeout.connect, _MCP_HTTP_CONNECT_TIMEOUT),
            read=timeout.read, write=timeout.write, pool=timeout.pool,
        )
    return isolated_http_client(headers=headers, timeout=timeout, auth=auth)


def _install_runtime_log_passthrough() -> None:
    """Re-emit the runtime's ``log_error()`` messages through ``elog``.

    The runtime's ``MCPTools.initialize()`` catches every exception and calls
    ``log_error("Failed to initialize MCP toolkit")`` — *without*
    ``exc_info``, so even at DEBUG you only see the string, not the
    underlying cause. The bypass path in ``_recover_dormant_toolkit``
    surfaces the real exception on retry; this handler closes the
    gap for the *first* attempt by routing the swallowed log line
    through our event stream, where ops can grep ``runtime.log_capture``
    to confirm the stealth-fail is happening (vs. some other zero-
    tools cause).

    Idempotent: only attaches one passthrough handler per process.
    """
    runtime_logger = logging.getLogger("openagent")

    class _RuntimePassthrough(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            try:
                msg = record.getMessage()
                # Filter to MCP-related ERROR/WARNING noise; we don't
                # want to mirror every runtime log line into events.jsonl.
                if record.levelno < logging.WARNING:
                    return
                if "mcp" not in msg.lower() and "MCP" not in record.name:
                    return
                elog(
                    "runtime.log_capture",
                    level="warning",
                    logger=record.name,
                    levelname=record.levelname,
                    message=msg[:500],
                )
            except Exception:  # noqa: BLE001 — handler must never raise
                pass

    if not any(isinstance(h, _RuntimePassthrough) for h in runtime_logger.handlers):
        runtime_logger.addHandler(_RuntimePassthrough())
        # Don't block propagation — just observe.
        runtime_logger.setLevel(min(runtime_logger.level or logging.WARNING, logging.WARNING))


# Install the passthrough at module import so it's active before any
# pool is built. Cheap (one handler registration), safe (idempotent),
# and the only way to see the runtime's first-attempt log line without
# modifying the runtime itself.
_install_runtime_log_passthrough()


def _safe_prefix(name: str) -> str:
    """Coerce a server name into a valid Python identifier prefix.

    The runtime emits tool names as ``<prefix>_<tool>``; ``computer-control`` →
    ``computer_control``. The hyphen would break OpenAI's function-name
    regex if not normalised.
    """
    return "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in name)


@dataclass
class _ServerSpec:
    """Resolved spec for a single MCP server.

    ``command`` is a fully resolved argv list; ``url`` is set for HTTP/SSE
    servers; ``env`` and ``cwd`` are forwarded to the subprocess.
    ``in_process`` is True for servers whose tools run in the same Python
    process (no subprocess) — the pool loads the adapter module and calls
    the named factory functions directly.
    """
    name: str
    command: list[str] | None = None
    args: list[str] = field(default_factory=list)
    url: str | None = None
    env: dict[str, str] | None = None
    cwd: str | None = None
    headers: dict[str, str] | None = None
    oauth: bool = False
    in_process: bool = False
    adapter_module: str | None = None
    runtime_toolkit_factory: str = "build_runtime_toolkit"
    trusted_module: str | None = None
    public_https_only: bool = False

    @property
    def is_stdio(self) -> bool:
        return bool(self.command)


def _normalise_spec(spec: _ServerSpec) -> None:
    """Resolve commands using only the environment supplied for this source."""
    if spec.is_stdio and spec.command:
        head = spec.command[0]
        if not os.path.isabs(head):
            resolved = shutil.which(head,path=(spec.env or {}).get('PATH',os.defpath))
            if resolved:
                spec.command = [resolved] + spec.command[1:]
            else:
                logger.warning("MCP '%s': command %r is absent from its configured PATH",spec.name,head)


def _resolve_specs(
    mcp_config: list[dict] | None,
    include_defaults: bool,
    disable: list[str] | None,
    db_path: str | None,
) -> list[_ServerSpec]:
    """Apply the same resolution rules as the old ``MCPRegistry.from_config``.

    Defaults are loaded first (skipping disabled and user-overridden ones),
    then user MCPs are merged on top. Cross-cutting host secrets (channel
    tokens for the messaging MCP) are injected here so providers see fully
    wired specs. Returns a flat list of ``_ServerSpec``.
    """
    specs: list[_ServerSpec] = []
    disabled = set(disable or [])
    user_names = {
        (entry.get("name") or entry.get("builtin", "")).strip()
        for entry in (mcp_config or [])
        if entry.get("name") or entry.get("builtin")
    }

    # 1. Defaults
    if include_defaults:
        for default_entry in DEFAULT_MCPS:
            name = default_entry.get("name") or default_entry.get("builtin", "")
            if name in disabled:
                logger.info("Default MCP '%s' disabled by config", name)
                continue
            if name in user_names:
                logger.info("Default MCP '%s' overridden by user config", name)
                continue
            kwargs = resolve_default_entry(default_entry, db_path=db_path)
            if kwargs:
                specs.append(_spec_from_kwargs(kwargs))

    # 2. User-configured
    for entry in (mcp_config or []):
        if "builtin" in entry:
            try:
                kwargs = resolve_builtin_entry(entry["builtin"], env=entry.get("env"),
                                               in_process=entry.get("in_process", False))
                specs.append(_spec_from_kwargs(kwargs))
            except Exception as exc:
                raise ValueError(f"Cannot configure selected module {entry['builtin']!r}: {exc}") from exc
        else:
            specs.append(_ServerSpec(
                name=entry.get("name", ""),
                command=entry.get("command"),
                args=entry.get("args") or [],
                url=entry.get("url"),
                env=entry.get("env"),
                headers=entry.get("headers"),
                oauth=bool(entry.get("oauth")),
            ))

    # 3. Resolve relative commands and inject host-process secrets.
    for spec in specs:
        _normalise_spec(spec)

    return specs


async def _specs_from_db(db: Any, db_path: str | None, host_spec_resolver=None) -> list[_ServerSpec]:
    """Translate ``mcps`` table rows into resolved specs.

    Each row keeps the same kwargs shape that ``DEFAULT_MCPS`` entries or
    raw user ``mcp:`` entries use; we then run it through
    ``resolve_default_entry`` / ``resolve_builtin_entry`` so absolute path
    resolution, Python-entrypoint substitution for frozen builds, and the
    scheduler-DB env injection all reuse the existing code path instead
    of being duplicated.
    """
    list_mcps = db.list_mcps
    parameters = inspect.signature(list_mcps).parameters
    rows = await (list_mcps(enabled_only=True) if "enabled_only" in parameters else list_mcps())
    if "enabled_only" not in parameters:
        rows = [row for row in rows if row.get("enabled", True)]
    specs: list[_ServerSpec] = []
    for row in rows:
        kind = row.get("kind")
        name = row.get("name") or ""
        try:
            if host_spec_resolver is not None:
                resolved = host_spec_resolver(dict(row), db_path)
                if inspect.isawaitable(resolved):
                    resolved = await resolved
                if resolved is False:
                    continue
                if resolved is not None:
                    if resolved.get("name") != name:
                        raise ValueError("Host module resolver must preserve the exact source identity")
                    specs.append(_spec_from_kwargs(dict(resolved)))
                    continue
            if kind == "default":
                # Reconstruct the minimal dict shape ``resolve_default_entry``
                # expects. ``source='yaml-default'`` rows use the builtin
                # indirection when ``builtin_name`` is set; others are raw
                # command/args (e.g. vault, filesystem).
                if row.get("builtin_name"):
                    entry = {
                        "builtin": row["builtin_name"],
                        "env": dict(row.get("env") or {}),
                        "args": row.get("args") or [],
                    }
                else:
                    entry = {
                        "name": name,
                        "command": row.get("command"),
                        "args": row.get("args") or [],
                        "url": row.get("url"),
                        "env": row.get("env") or None,
                    }
                kwargs = resolve_default_entry(entry, db_path=db_path)
                if kwargs:
                    specs.append(_spec_from_kwargs(kwargs))
            elif kind == "builtin":
                extra_env = dict(row.get("env") or {})
                if row.get("builtin_name") in ("scheduler", "mcp-manager", "model-manager"):
                    # Mirror the db-path injection that resolve_default_entry
                    # does for the scheduler so runtime-created builtin rows
                    # still see the DB.
                    if db_path and "OPENAGENT_DB_PATH" not in extra_env:
                        extra_env["OPENAGENT_DB_PATH"] = os.path.abspath(db_path)
                kwargs = resolve_builtin_entry(
                    row["builtin_name"],
                    env=extra_env or None,
                )
                specs.append(_spec_from_kwargs(kwargs))
            else:  # custom
                specs.append(_ServerSpec(
                    name=name,
                    command=row.get("command"),
                    args=list(row.get("args") or []),
                    url=row.get("url"),
                    env=row.get("env") or None,
                    headers=row.get("headers") or None,
                    oauth=bool(row.get("oauth")),
                ))
        except Exception as exc:  # noqa: BLE001 — one bad row must not pin the pool
            elog("mcp.db_row_error", level="warning", name=name, kind=kind, error=str(exc))

    for spec in specs:
        _normalise_spec(spec)
    return specs


def _spec_from_kwargs(kwargs: dict[str, Any]) -> _ServerSpec:
    """Convert ``resolve_*_entry``'s loose dict into a typed ``_ServerSpec``."""
    return _ServerSpec(
        name=kwargs.get("name", ""),
        trusted_module=kwargs.get("_trusted_module"),
        public_https_only=kwargs.get("_public_https_only") is True,
        command=kwargs.get("command"),
        args=kwargs.get("args") or [],
        url=kwargs.get("url"),
        env=kwargs.get("env"),
        cwd=kwargs.get("_cwd"),
        headers=kwargs.get("headers"),
        oauth=bool(kwargs.get("oauth")),
        in_process=bool(kwargs.get("in_process", False)),
        adapter_module=kwargs.get("adapter_module"),
        runtime_toolkit_factory=kwargs.get("runtime_toolkit_factory", "build_runtime_toolkit"),
    )


@dataclass
class _ToolkitSupervisor:
    """Handle to the per-toolkit supervisor task.

    Each supervised task holds ``async with stack: enter_async_context(toolkit);
    await stop_event.wait()`` for the toolkit's entire lifetime. That means
    ``__aenter__`` AND ``__aexit__`` both run on ``task`` — never on a
    different task.

    Why this matters: the MCP stdio client (``mcp/client/stdio/__init__.py``)
    uses an anyio cancel scope. anyio enforces that a cancel scope opened in
    task A can only be exited by task A; otherwise it raises ``RuntimeError:
    Attempted to exit cancel scope in a different task than it was entered
    in``. Before this refactor, ``__aenter__`` ran on the ``connect_all``
    caller task but ``stack.aclose()`` in ``close_all`` ran on whatever task
    called stop — usually a different task — which tripped that invariant
    during every shutdown and also during reload.
    """

    name: str
    task: asyncio.Task
    stop_event: asyncio.Event
    # The exact toolkit this task owns, and the mailbox shared with the task:
    # ``closing`` (shutdown requested), ``pending`` (the in-flight reconnect)
    # and ``ready``. See ``MCPPool.reconnect_toolkit``.
    toolkit: Any = None
    control: dict[str, Any] | None = None
    spec: Any = None


def _forget_session(toolkit: Any) -> None:
    """Reset a closed toolkit so the next ``__aenter__`` opens a new session.

    ``MCPTools.__aexit__`` leaves ``session``/``_context`` set when closing a
    dead session raises, and ``_connect`` would then try to re-initialize the
    dead session instead of opening a new transport.
    """
    for attr, value in (("session", None), ("_session_context", None),
                        ("_context", None), ("_initialized", False)):
        if hasattr(toolkit, attr):
            try:
                setattr(toolkit, attr, value)
            except Exception:  # noqa: BLE001
                pass


def _toolkit_ready(toolkit: Any) -> bool:
    """``MCPTools.initialize`` swallows its own failures: check the outcome."""
    if getattr(toolkit, "_initialized", True) is False:
        return False
    return not hasattr(toolkit, "session") or toolkit.session is not None


def _discovery_complete(toolkit: Any, tool_count: int) -> bool:
    """A current catalog can be empty. Older subprocess toolkits report only a count."""
    if toolkit is None or not _toolkit_ready(toolkit):
        return False
    generation = getattr(toolkit, "capability_generation", NotImplemented)
    return tool_count > 0 if generation is NotImplemented else generation is not None


# Bounds one in-task session reconnect (close the dead session, reopen it,
# re-run the MCP handshake) as seen by the caller that asked for it.
_MCP_RECONNECT_WAIT = 30 + 5 + 5 + 5 + 5


def _normalized_mcp_name(name: object) -> str:
    """Lowercase, separator-insensitive form of an MCP server name."""
    return "".join(
        ch for ch in str(name or "").lower() if ch.isalnum()
    )


class MCPPool:
    """Owns the lifecycle of MCP toolkits for the current process.

    Connect once at agent startup; close at shutdown. Both providers read
    from the same pool so we don't spawn duplicate MCP server processes
    across the dispatcher's team members (the old ``MCPRegistry`` did the
    same; this keeps that property).
    """

    def __init__(self, specs: list[_ServerSpec]):
        names = [spec.name for spec in specs]
        if any(not name for name in names) or len(set(names)) != len(names):
            raise ValueError("MCP source names must be nonempty and unique")
        self.specs: list[_ServerSpec] = specs
        self._discovery_presentation = DiscoveryPresentation()
        self._capability_binding = None
        self._media_executors: dict[str, Any] = {}
        # Bumped by reload()/close_all(): a wedged-toolkit replacement built
        # across one of them must not publish into the new (or closed) pool.
        self._lifecycle_generation = 0
        # Lazily populated on connect_all. Each toolkit gets its *own*
        # supervisor task (parallel arrays, ``_runtime_toolkits[i]`` is owned
        # by ``_toolkit_supervisors[i]``). The supervisor holds the
        # toolkit's ``AsyncExitStack`` for the toolkit's entire lifetime,
        # which guarantees ``__aenter__`` and ``__aexit__`` run on the
        # SAME task — the only way to satisfy the anyio cancel-scope
        # invariant that the MCP stdio client relies on. The previous
        # per-toolkit ``AsyncExitStack`` design stored the stack itself
        # and called ``aclose()`` from ``close_all``'s caller task, which
        # was fine most of the time but blew up with "Attempted to exit
        # cancel scope in a different task than it was entered in" every
        # time shutdown happened on a different task than connect (every
        # /restart, essentially).
        self._runtime_toolkits: list[Any] = []
        self._toolkit_supervisors: list[_ToolkitSupervisor] = []
        # Name-indexed view of every connected toolkit (subprocess + in-process).
        # Lets callers resolve ``toolkit_by_name("shell")`` without walking the
        # parallel arrays — used by the workflow executor to dispatch
        # ``mcp-tool`` blocks to the right toolkit.
        self._toolkit_by_name: dict[str, Any] = {}
        self._tool_counts: dict[str, int] = {name: 0 for name in (s.name for s in specs)}
        self._last_recovery_error_type = {}
        self._dead_recovery_sessions: set[str] = set()
        self._connection_failures: dict[str, dict[str, str]] = {}
        # Per-MCP last connect/handshake error, keyed by spec name. Set when
        # an MCP ends up dormant (0 tools) so callers — the workflow
        # validator, the UI — can surface the real cause (e.g. a 401 the
        # runtime's blanket-except swallowed) instead of a bare empty tool
        # list. Cleared the moment the MCP connects with tools.
        self._last_connect_error: dict[str, str] = {}
        self._startup_pending: dict[str, _ServerSpec] = {}
        self._startup_retries: dict[str, asyncio.Task] = {}
        self._startup_retry_after: dict[str, float] = {}
        self._startup_retry_slot = asyncio.Semaphore(1)
        self._startup_runtime = None
        self._connected = False
        self._lock = asyncio.Lock()
        # In-process MCP state — populated by connect_all for specs with
        # in_process=True. These are kept separate from subprocess toolkits
        # so close_all can handle them independently (no AsyncExitStack needed).
        self._in_process_runtime_toolkits: list[Any] = []
        # DB reference for ``reload()``. Set by ``from_db``; ``None`` for
        # ``from_config`` callers (tests) — reload is a no-op in that mode.
        self._db: Any = None
        self._db_path: str | None = None
        self._host_spec_resolver = None
        # Live process objects for principal-bound management MCPs. They are
        # never serialized into subprocess MCPs; in-process adapters resolve
        # them lazily at call time so pool construction can still precede the
        # Gateway lifecycle.
        self.agent_runtime: Any | None = None
        self.gateway_runtime: Any | None = None
        # Installed by the live Scheduler.  It is deliberately an in-process
        # callback rather than durable state: only a synchronous
        # ``workflow-manager.run_workflow(wait=True)`` call made inside a
        # trusted interactive turn may use it. Queue/API/schedule/event paths
        # continue through the DB hand-off and therefore have no client host.
        self._interactive_workflow_runner: Any | None = None
        # Cached rendered catalog summary (~16KB string injected into
        # every chat-turn's system prompt). Computed lazily on first use,
        # invalidated by ``reload()`` and ``connect_all`` because both
        # may change ``self._tool_counts``. The render is a 1-2ms walk
        # that adds up across every prompt construction.
        self._catalog_summary_cache: str | None = None

    def register_media_executor(self, server_name: str, executor: Any) -> None:
        """Attach optional media to one named source before catalog binding.

        The host owns encoder choice and authorization. Replacing an executor
        revokes existing tool references; it never redirects a running stream.
        Executors expose ``metadata(tool_name)`` and ``stream_tool``.
        """
        if not server_name or not callable(getattr(executor, "stream_tool", None)) or not callable(getattr(executor, "metadata", None)):
            raise ValueError("An explicit media executor contract is required")
        self._media_executors[server_name] = executor
        if self._capability_binding is not None:
            self._capability_binding.sync()


    def media_executor(self, server_name: str):
        return self._media_executors.get(server_name)


    def bind_capability_catalog(self, catalog, *, trusted_modules=(), target_label="Agent workspace",
                                user_sources=frozenset(), graph_generation=None, source_wrapper=None):
        """Bind this pool to one public catalog; only host code establishes trust."""
        from .catalog import PoolCatalogBinding
        if self._capability_binding is not None:
            if self._capability_binding.catalog is not catalog:
                raise ValueError("An MCP pool cannot belong to multiple runtime catalogs")
            self._capability_binding.set_user_sources(user_sources)
            self._capability_binding.sync()
            return
        self._capability_binding = PoolCatalogBinding(self, catalog, trusted_modules=tuple(trusted_modules),
            target_label=target_label, user_sources=frozenset(user_sources), graph_generation=graph_generation,
            source_wrapper=source_wrapper)
        self._capability_binding.sync()

    def set_catalog_user_sources(self, names) -> None:
        """Refresh ownership from the host registry; never infer it from MCP rows."""
        if self._capability_binding is None:
            raise RuntimeError("Bind a runtime catalog before updating ownership")
        self._capability_binding.set_user_sources(names)
        self._capability_binding.sync()

    def unbind_capability_catalog(self) -> None:
        """Revoke this pool's exact registrations before its graph is closed."""
        binding = self._capability_binding
        if binding is None:
            return
        binding.close()
        self._capability_binding = None

    def bind_agent_runtime(self, agent: Any | None) -> None:
        """Attach the one live Agent to in-process management toolkits."""

        self.agent_runtime = agent

    def bind_gateway_runtime(self, gateway: Any | None) -> None:
        """Attach the live Gateway once it exists (after MCP pool startup)."""

        self.gateway_runtime = gateway

    def bind_interactive_workflow_runner(self, runner: Any | None) -> None:
        """Bind the live, non-durable workflow executor entry point.

        The tool dispatcher still gates use on a trusted ambient
        ``TurnExecutionOrigin`` and ``wait=True``.  Keeping the callback on
        the process-owned pool makes it unavailable to the workflow-manager
        subprocess and impossible to serialize into a queued request.
        """

        self._interactive_workflow_runner = runner

    @classmethod
    def from_config(
        cls,
        mcp_config: list[dict] | None = None,
        include_defaults: bool = True,
        disable: list[str] | None = None,
        db_path: str | None = None,
    ) -> "MCPPool":
        """Build a pool from the same shape ``MCPRegistry.from_config`` accepted."""
        specs = _resolve_specs(mcp_config, include_defaults, disable, db_path)
        return cls(specs)

    @classmethod
    async def from_db(
        cls,
        db: Any,
        *,
        db_path: str | None = None,
        host_spec_resolver=None,
    ) -> "MCPPool":
        """Build a pool from the ``mcps`` table in the DB.

        Only ``enabled = 1`` rows are loaded — a disabled row stays in the
        table so the UI can re-enable it without losing its configuration.
        Each row is translated back into the loose-dict shape that the
        existing ``resolve_*_entry`` helpers emit, then flows through the
        same ``_resolve_specs``-style normalization that ``from_config``
        uses (absolute-path resolution, messaging-token injection).
        """
        specs = await _specs_from_db(db, db_path, host_spec_resolver)
        pool = cls(specs)
        pool._db = db
        pool._db_path = db_path
        pool._host_spec_resolver = host_spec_resolver
        return pool

    async def rebuild_specs(self) -> list[_ServerSpec]:
        """Re-query the DB and return a fresh spec list.

        Called by ``reload()``. Returns the current ``specs`` unchanged
        when no DB was wired (``from_config`` path) so tests that manually
        construct a pool don't silently get an empty list on reload.
        """
        if self._db is None:
            return list(self.specs)
        return await _specs_from_db(self._db, self._db_path, self._host_spec_resolver)

    async def reload(self) -> None:
        """Rebuild the pool in-place without a process restart.

        Order: build new specs → swap lists → connect new → close old.
        We swap the backing lists in place (``self._runtime_toolkits[:] = ...``)
        so providers that already captured ``pool.runtime_toolkits`` by
        reference see the new tools on their next turn. Old supervisors are
        torn down AFTER the new pool is live, so there is no window where
        a concurrent turn sees zero tools.

        No-op when the pool was built via ``from_config`` (no DB).
        """
        if self._db is None:
            logger.debug("MCPPool.reload(): no DB wired, skipping")
            return
        new_specs = await self.rebuild_specs()

        async with self._lock:
            await self._stop_startup_retries()
            self._lifecycle_generation = getattr(self, "_lifecycle_generation", 0) + 1
            # Only sources whose spec changed, appeared or disappeared are
            # restarted. A source whose resolved spec is identical keeps its
            # live connection and toolkit object, so the catalog binding keeps
            # its registration: runs already in progress do not lose tools
            # because some other source was added or edited.
            old_specs = {spec.name: spec for spec in self.specs}
            # Dormant sources get a fresh handshake on reload.
            kept = {
                spec.name for spec in new_specs
                if old_specs.get(spec.name) == spec and spec.name not in self._connection_failures
                and _discovery_complete(self._toolkit_by_name.get(spec.name), self._tool_counts.get(spec.name, 0))
            }
            self.specs = new_specs
            old_supervisors, old_in_process, removed = self._detach_sources_except(kept)

        # connect_all has its own lock; it connects only what is not kept.
        try:
            await self.connect_all()
        finally:
            # The replaced set is no longer reachable, even if replacement
            # failed or was cancelled. Its owned DB connections must not leak.
            await self._close_toolkits(old_supervisors, old_in_process)
        elog(
            "mcp.pool.reload",
            new_servers=len(new_specs),
            kept=len(kept),
            old_toolkits=removed,
        )

    def _detach_sources_except(self, kept: set[str]) -> tuple[list[_ToolkitSupervisor], list[Any], int]:
        """Remove retired registrations under the lifecycle lock and return their owners."""
        old_supervisors = [sup for sup in self._toolkit_supervisors if sup.name not in kept]
        kept_toolkits = {id(self._toolkit_by_name[name]) for name in kept}
        old_toolkits = [tk for tk in self._runtime_toolkits if id(tk) not in kept_toolkits]
        old_in_process = [tk for tk in self._in_process_runtime_toolkits if id(tk) not in kept_toolkits]
        self._toolkit_supervisors[:] = [sup for sup in self._toolkit_supervisors if sup.name in kept]
        self._runtime_toolkits[:] = [tk for tk in self._runtime_toolkits if id(tk) in kept_toolkits]
        self._in_process_runtime_toolkits[:] = [
            tk for tk in self._in_process_runtime_toolkits if id(tk) in kept_toolkits
        ]
        for name in [name for name in self._toolkit_by_name if name not in kept]:
            del self._toolkit_by_name[name]
        previous_counts = self._tool_counts
        self._tool_counts = {
            s.name: previous_counts.get(s.name, 0) if s.name in kept else 0 for s in self.specs
        }
        for state in (self._last_recovery_error_type, self._connection_failures,
                      self._last_connect_error):
            for name in [name for name in state if name not in kept]:
                del state[name]
        for name in [name for name in self._dead_recovery_sessions if name not in kept]:
            self._dead_recovery_sessions.discard(name)
        self._connected = False
        # Server set + tool counts changed → drop the cached catalog
        # summary; the next prompt render will rebuild it from the
        # fresh self._tool_counts / self.specs.
        self._catalog_summary_cache = None
        return old_supervisors, old_in_process, len(old_toolkits) + len(old_in_process)

    async def _rollback_startup(self, kept: set[str]) -> None:
        await self._stop_startup_retries()
        supervisors, in_process, _ = self._detach_sources_except(kept)
        await self._close_toolkits(supervisors, in_process)
        if self._capability_binding is not None:
            self._capability_binding.sync()

    # ── Lifecycle ────────────────────────────────────────────────────────

    async def connect_all(self) -> None:
        """Connect every toolkit. Safe to call multiple times — re-entry is a no-op.

        Per-MCP failures are isolated: if ``bad-mcp`` can't handshake, it's
        logged as dormant and the rest still come online. This is a
        *deliberate* weakening of the old all-or-nothing semantics — in
        production, one crashed MCP must not take the whole agent down
        with it. See the v0.5.29 tests in
        ``scripts/tests/test_mcp_pool_resilience.py`` for the failure
        modes this guards against.
        """
        async with self._lock, AsyncExitStack() as rollback:
            if self._connected:
                return
            # A reload may retain live sources. Cancel only what this attempt acquires.
            rollback.push_async_callback(self._rollback_startup, set(self._toolkit_by_name))
            # 1. Subprocess-based MCPs (stdio / HTTP).
            # Stagger spawns to avoid the cold-start clustering that produces
            # the dormant-recovery TimeoutError — see _STARTUP_STAGGER_SECONDS.
            # The pause follows a spawn that may still be bootstrapping: one
            # that failed, timed out or came up without its catalog. A server
            # that answered the handshake and listed its tools has finished,
            # so the next one starts at once.
            previous_settled = True
            for spec in self.specs:
                if spec.in_process or spec.name in self._toolkit_by_name:
                    continue
                if not previous_settled and _STARTUP_STAGGER_SECONDS > 0:
                    await asyncio.sleep(_STARTUP_STAGGER_SECONDS)
                previous_settled = False
                toolkit = await self._build_and_enter_toolkit(spec)
                if toolkit is not None:
                    self._runtime_toolkits.append(toolkit)
                    self._toolkit_by_name[spec.name] = toolkit
                    # MCPTools.functions is the dict of registered tools
                    # (populated during MCPTools.initialize()).
                    count = len(getattr(toolkit, "functions", {}) or {})
                    if not _discovery_complete(toolkit, count):
                        # Stealth-fail recovery — see _DORMANT_RECOVERY_ATTEMPTS
                        # docstring above. The subprocess is alive (we entered
                        # the stack); the runtime just lost the init result.
                        # Retrying ``initialize()`` directly is cheap and
                        # usually wins.
                        count = await self._recover_dormant_toolkit(toolkit, spec)
                        # Re-spawn escalation: when recovery's bypass loop
                        # exhausts itself entirely on a "session dead"
                        # signature (ClosedResourceError / BrokenResourceError
                        # / EndOfStream / SDK Connection closed), the
                        # underlying anyio memory stream is gone and no
                        # amount of re-calling initialize on this toolkit
                        # will recover it. Throw the corpse away, build a
                        # fresh subprocess + session pair, and try again.
                        # Empirically the second spawn lands healthy because
                        # PyInstaller's _MEI extract is already warm by
                        # then, so the cold-start race that killed the
                        # first attempt has resolved.
                        if (
                            count == 0
                            and spec.name in self._dead_recovery_sessions
                        ):
                            count = await self._respawn_after_dead_session(spec, toolkit)
                            toolkit = self._toolkit_by_name.get(spec.name)
                    self._tool_counts[spec.name] = count
                    elog("mcp.connect", name=spec.name, tools=count)
                    if _discovery_complete(toolkit, count):
                        previous_settled = True
                        self._last_connect_error.pop(spec.name, None)
                        self._connection_failures.pop(spec.name, None)
                    else:
                        # Ensure a dormant MCP carries *some* cause for the
                        # validator/UI even when recovery saw no explicit
                        # exception (the runtime's blanket-except swallowed
                        # it). A specific cause set in _recover_dormant_toolkit
                        # (e.g. "401 Unauthorized") takes precedence.
                        self._last_connect_error.setdefault(
                            spec.name,
                            "connected but exposed 0 tools — the handshake or "
                            "tools/list likely failed (check the MCP's URL, "
                            "Authorization header, and transport)",
                        )
                        elog("mcp.dormant", level="warning", name=spec.name)
                self._update_pending_handshake(spec, self._toolkit_by_name.get(spec.name))

            # 2. In-process MCPs — loaded by importing the adapter module and
            #    calling the named factory functions. No subprocess is spawned.
            for spec in self.specs:
                if not spec.in_process or spec.name in self._toolkit_by_name:
                    continue
                try:
                    mod = importlib.import_module(spec.adapter_module)  # type: ignore[arg-type]
                    runtime_factory = getattr(mod, spec.runtime_toolkit_factory, None)
                except Exception as e:  # noqa: BLE001
                    self._record_connection_failure(spec.name, e, "import")
                    elog("mcp.error", level="warning", name=spec.name, error=str(e), phase="import")
                    continue
                if runtime_factory is None:
                    logger.warning(
                        "in-process MCP '%s' missing factory (%s) — skipping",
                        spec.name, spec.runtime_toolkit_factory,
                    )
                    continue
                # Inject ``pool=self`` only for factories that accept it.
                # Existing in-process adapters (e.g. shell) take no kwargs;
                # tool-search needs the pool to navigate other MCPs. We
                # detect this via signature so neither side has to know
                # about the other.
                def _factory_kwargs(factory: Any) -> dict[str, Any]:
                    try:
                        params = inspect.signature(factory).parameters
                    except (TypeError, ValueError):
                        return {}
                    values: dict[str, Any] = {}
                    if "pool" in params:
                        values["pool"] = self
                    if "args" in params:
                        values["args"] = list(spec.args)
                    if "env" in params:
                        values["env"] = dict(spec.env or {})
                    return values

                try:
                    runtime_tk = runtime_factory(**_factory_kwargs(runtime_factory))
                    if inspect.isawaitable(runtime_tk):
                        runtime_tk = await runtime_tk
                except Exception as e:  # noqa: BLE001
                    self._record_connection_failure(spec.name, e, "factory")
                    elog("mcp.error", level="warning", name=spec.name, error=str(e), phase="factory")
                    continue
                self._in_process_runtime_toolkits.append(runtime_tk)
                self._toolkit_by_name[spec.name] = runtime_tk
                # Count both sync and async tool dicts — Toolkits with
                # async-only callables register them in ``async_functions``
                # and leave ``functions`` empty, so the prior hardcoded
                # ``count = 6`` (a leftover from when shell was the only
                # in-process MCP) under-counted in general.
                count = (
                    len(getattr(runtime_tk, "functions", {}) or {})
                    + len(getattr(runtime_tk, "async_functions", {}) or {})
                )
                self._tool_counts[spec.name] = count
                elog("mcp.connect", name=spec.name, tools=count, kind="in_process")

            self._connected = True
            from openagent_core.runtime import current_runtime
            self._startup_runtime = current_runtime()
            for name in self._startup_pending:
                self.schedule_startup_retry(name)
            # Tool counts may have shifted during connect_all (dormant
            # recoveries, fresh in-process tool registrations) — drop
            # the cached catalog summary so the next prompt render
            # rebuilds it.
            self._catalog_summary_cache = None
            if self._capability_binding is not None:
                self._capability_binding.sync()
            rollback.pop_all()

    def _handshake_retryable(self, spec: _ServerSpec) -> bool:
        failure = self._connection_failures.get(spec.name, {})
        return (not spec.in_process and bool(spec.is_stdio or spec.url)
                and failure.get("phase") in {"connect", "reconnect", "session.initialize", "build_tools"}
                and failure.get("code") in {"timeout", "transport_unreachable", "service_unavailable", "transport_closed"})

    def _update_pending_handshake(self, spec: _ServerSpec, toolkit: Any | None) -> None:
        if (toolkit is None or not _toolkit_ready(toolkit)) and self._handshake_retryable(spec):
            self._startup_pending[spec.name] = spec
            if self._connected:
                self.schedule_startup_retry(spec.name)
        else:
            self._startup_pending.pop(spec.name, None)

    def _reconnect_failed(self, spec: _ServerSpec, toolkit: Any, error: BaseException) -> None:
        if not self._connected or self._toolkit_by_name.get(spec.name) is not toolkit:
            return
        self._record_connection_failure(spec.name, error, "reconnect")
        self._update_pending_handshake(spec, None)

    def schedule_startup_retry(self, name: str) -> None:
        """Coalesce recovery demand without waiting on a subprocess in a turn."""
        spec = self._startup_pending.get(name)
        now = asyncio.get_running_loop().time()
        if (spec is None or not self._connected or name in self._startup_retries
                or now < self._startup_retry_after.get(name, 0)):
            return
        task = asyncio.create_task(
            self._retry_initial_handshake(spec), name=f"mcp-startup-retry:{name}",
            context=contextvars.Context(),
        )
        self._startup_retries[name] = task

    async def _retry_initial_handshake(self, spec: _ServerSpec) -> None:
        from openagent_core.runtime import runtime_scope
        name = spec.name
        try:
            # A supervised startup owns configured secrets. Never inherit the
            # identity, execution origin or leases of a turn requesting a retry.
            with runtime_scope(self._startup_runtime):
                try:
                    delay = float(runtime_environment().get("OPENAGENT_MCP_STARTUP_RETRY_SECONDS", "5"))
                except (TypeError, ValueError):
                    delay = 5
                delay = min(300, max(0.05, delay)) if math.isfinite(delay) else 5
                for attempt in range(3):
                    await asyncio.sleep(delay * (2 ** attempt))
                    async with self._startup_retry_slot:
                        if self._startup_pending.get(name) is not spec:
                            return
                        timeout = _MCP_CONNECT_TIMEOUT
                        if self._pending_stdio_timeout(name):
                            # Each new subprocess must finish its own cold start.
                            timeout *= 2 ** (attempt + 1)
                        elog("mcp.startup_retry", name=name, attempt=attempt + 1, seconds=timeout)
                        existing = self._toolkit_by_name.get(name)
                        if existing is not None:
                            # An established transport keeps its registration and
                            # supervisor. Reconnect only the handshake, never a call.
                            await self._reconnect_toolkit(existing, None, reason="catalog_recovery",
                                                          handshake_timeout=timeout)
                            if name not in self._startup_pending:
                                return
                            continue
                        toolkit = await self._build_and_enter_toolkit(spec, initial_timeout=timeout)
                        if toolkit is not None:
                            if not _toolkit_ready(toolkit):
                                # Some SDKs swallow initialize errors on entry.
                                # Use the normal bounded diagnostic before exposing a replacement.
                                await self._recover_dormant_toolkit(toolkit, spec)
                            if _toolkit_ready(toolkit):
                                self._connection_failures.pop(name, None)
                                self._last_connect_error.pop(name, None)
                            self._runtime_toolkits.append(toolkit)
                            self._toolkit_by_name[name] = toolkit
                            self._tool_counts[name] = self._toolkit_tool_count(toolkit)
                        self._update_pending_handshake(spec, toolkit)
                        self._catalog_summary_cache = None
                        if self._capability_binding is not None:
                            self._capability_binding.sync()
                        if name not in self._startup_pending:
                            return
                # Demand from an authorized principal may open one new burst
                # after cooldown. Idle, permanently broken services stop here.
                self._startup_retry_after[name] = asyncio.get_running_loop().time() + max(60, delay * 8)
        except Exception as error:
            elog("mcp.startup_retry_failed", level="warning", name=name, error_type=type(error).__name__)
            self._startup_retry_after[name] = asyncio.get_running_loop().time() + 60
        finally:
            self._startup_retries.pop(name, None)

    async def _stop_startup_retries(self) -> None:
        pending = tuple(self._startup_retries.values())
        for job in pending:
            job.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._startup_retries.clear()
        self._startup_retry_after.clear()
        self._startup_pending.clear()
        self._startup_runtime = None

    @staticmethod
    async def _close_in_process(toolkits: list[Any]) -> None:
        for toolkit in reversed(toolkits):
            close = getattr(toolkit, "aclose", None)
            if close is not None:
                try:
                    await close()
                except Exception:
                    logger.exception("Failed to close owned in-process toolkit")

    async def _close_toolkits(self, supervisors: list[_ToolkitSupervisor], in_process: list[Any]) -> None:
        for supervisor in reversed(supervisors):
            await self._shutdown_supervisor(supervisor)
        await self._close_in_process(in_process)

    async def close_all(self) -> None:
        """Close every connected toolkit. Per-toolkit supervisors are closed
        independently so one failing teardown doesn't skip the rest.

        Each toolkit is owned by a supervisor task that ran
        ``async with stack: await stack.enter_async_context(toolkit); await
        stop_event.wait()`` from the start. We signal its ``stop_event`` and
        await the task — the ``AsyncExitStack.__aexit__`` runs inside the
        supervisor, which is the same task that called ``__aenter__``. That
        satisfies the anyio cancel-scope invariant that the MCP stdio
        client relies on (see the v0.6.x fix commit message).
        """
        async with self._lock:
            if not self._connected and not self._toolkit_supervisors and not self._in_process_runtime_toolkits:
                return
            await self._stop_startup_retries()
            self._lifecycle_generation = getattr(self, "_lifecycle_generation", 0) + 1
            supervisors = list(self._toolkit_supervisors)
            in_process = list(self._in_process_runtime_toolkits)
            self._toolkit_supervisors.clear()
            self._runtime_toolkits.clear()
            self._in_process_runtime_toolkits.clear()
            self._toolkit_by_name.clear()
            if self._capability_binding is not None:
                self._capability_binding.close()
            self._connected = False
        # Close in reverse registration order so toolkits that share
        # resources tear down the way AsyncExitStack would have.
        await self._close_toolkits(supervisors, in_process)

    async def _respawn_after_dead_session(
        self, spec: _ServerSpec, dead_toolkit: Any,
    ) -> int:
        """Drop a dormant toolkit whose session is structurally dead and
        bring up a fresh one for the same spec. Returns the new tool count
        (0 if the re-spawn also failed).

        Called from ``connect_all`` ONLY when ``_recover_dormant_toolkit``
        exhausted its retry budget against a session-dead error
        (``ClosedResourceError`` and the SDK's equivalent closed-stream signal).
        Re-spawn handles the cold-start race where the first subprocess
        managed to spawn but lost its stdio streams during the runtime's
        swallowed init — by the second spawn PyInstaller's _MEI tree is
        warm and the handshake lands cleanly.

        The dead toolkit is removed from every pool registry (``_runtime_toolkits``,
        ``_toolkit_by_name``) BEFORE we attempt the re-spawn so that even
        if the re-spawn fails the pool's view of the spec stays consistent
        with "no toolkit loaded" rather than "dormant toolkit pinned".
        The dead supervisor is shut down asynchronously so a stuck
        SIGTERM cleanup cannot pin connect_all.
        """
        # Find and detach the dead supervisor; shut it down in the
        # background so we don't pay its _MCP_CLOSE_TIMEOUT inline.
        dead_sup: _ToolkitSupervisor | None = None
        for sup in self._toolkit_supervisors:
            if sup.name == spec.name:
                dead_sup = sup
                break
        if dead_sup is not None:
            self._toolkit_supervisors.remove(dead_sup)
            asyncio.create_task(
                self._shutdown_supervisor(dead_sup),
                name=f"mcp-dead-shutdown:{spec.name}",
            )
        try:
            self._runtime_toolkits.remove(dead_toolkit)
        except ValueError:
            pass
        # Don't pop from _toolkit_by_name yet — we'll overwrite it below
        # if the re-spawn succeeds. Popping then re-inserting would leave
        # a transient window where toolkit_by_name(spec.name) returns None
        # for any caller racing with us.

        elog(
            "mcp.respawn_attempt",
            level="warning",
            name=spec.name,
            reason="dead_session",
            prior_error=self._last_recovery_error_type.get(spec.name, ""),
        )
        new_toolkit = await self._build_and_enter_toolkit(spec)
        if new_toolkit is None:
            # Re-spawn itself failed (subprocess never came up). Pop the
            # by-name entry so the pool reports the spec as not-loaded
            # consistently with the cleared _runtime_toolkits.
            self._toolkit_by_name.pop(spec.name, None)
            elog("mcp.respawn_failed", level="warning", name=spec.name)
            return 0
        self._runtime_toolkits.append(new_toolkit)
        self._toolkit_by_name[spec.name] = new_toolkit
        if self._capability_binding is not None:
            self._capability_binding.sync()
        count = len(getattr(new_toolkit, "functions", {}) or {})
        # If the FRESH toolkit also stealth-fails, run recovery one more
        # time — but do NOT recurse into another re-spawn. A second-spawn
        # session-dead is a real "this MCP is broken" signal and the
        # caller (connect_all) will mark it dormant via the standard
        # path. Capping at one re-spawn keeps the worst-case wallclock
        # bounded for a permanently-broken MCP.
        if not _discovery_complete(new_toolkit, count):
            count = await self._recover_dormant_toolkit(new_toolkit, spec)
        if _discovery_complete(new_toolkit, count):
            elog("mcp.respawn_succeeded", name=spec.name, tools=count)
        return count

    async def _shutdown_supervisor(self, sup: _ToolkitSupervisor) -> None:
        """Tell one supervisor to exit its ``async with`` block and wait.

        Bounded by ``_MCP_CLOSE_TIMEOUT`` — a stuck subprocess that ignores
        SIGTERM cannot pin the overall shutdown. On timeout we cancel the
        task and swallow any BaseException that follows (anyio cleanup on a
        cancelled task can still raise during shutdown).
        """
        if sup.control is not None:
            sup.control["closing"] = True
        sup.stop_event.set()
        try:
            await asyncio.wait_for(sup.task, timeout=_MCP_CLOSE_TIMEOUT)
        except asyncio.TimeoutError:
            elog(
                "mcp.close_timeout",
                level="warning",
                name=sup.name,
                seconds=_MCP_CLOSE_TIMEOUT,
            )
            sup.task.cancel()
            try:
                await sup.task
            except BaseException:  # noqa: BLE001 — best-effort cleanup
                pass
        except BaseException as e:  # noqa: BLE001 — best-effort cleanup
            logger.debug("Best-effort MCP supervisor close (%s): %s", sup.name, e)

    async def _safe_enter(self, toolkit: Any, spec: _ServerSpec, *, initial_timeout: float | None = None) -> Any | None:
        """Spawn a supervisor task that owns this toolkit end-to-end, then
        wait for its first handshake within the caller's deadline.

        Success path: supervisor enters ``stack`` and ``stack.enter_async_context(
        toolkit)``, sets ``ready_event``, and blocks on ``stop_event`` until
        shutdown. We register the supervisor in ``_toolkit_supervisors`` and
        return the toolkit.

        Failure path: exception / timeout inside the handshake exits the
        supervisor with ``ready_event`` still carrying the error info. We
        log, await the supervisor to let the stack unwind cleanly, and
        return ``None``.

        Three distinct failure modes are handled:

        1. ``asyncio.TimeoutError`` — handshake exceeded its deadline.
           Signal the supervisor to stop, await
           it, return ``None``.
        2. ``asyncio.CancelledError`` / ``BaseExceptionGroup`` from
           inside the runtime's init — observed after a host disk-resize on a
           production agent. Caught inside the supervisor and reported
           via ``ready_event``.
        3. Regular ``Exception`` — logged + return ``None``.

        Why the supervisor task at all: the MCP stdio client in
        ``mcp/client/stdio/__init__.py`` opens an anyio cancel scope in
        ``__aenter__`` and closes it in ``__aexit__``. anyio enforces that
        both ends happen on the same task; otherwise it raises "Attempted
        to exit cancel scope in a different task than it was entered in".
        Before this refactor, ``__aenter__`` ran on the ``connect_all``
        caller task but ``__aexit__`` ran on the shutdown caller task,
        which reliably tripped that invariant every restart.
        """
        task_out = asyncio.current_task()
        cancelling = (
            getattr(task_out, "cancelling", None) if task_out is not None else None
        )
        cancel_before = cancelling() if callable(cancelling) else 0

        if initial_timeout is None:
            initial_timeout = _MCP_CONNECT_TIMEOUT
        ready_event = asyncio.Event()
        stop_event = asyncio.Event()
        # Holds the exception raised during handshake, if any.
        handshake_error: dict[str, BaseException | None] = {"err": None}
        # Mailbox shared with ``reconnect_toolkit`` / ``_shutdown_supervisor``.
        # ``stop_event`` is the single wake-up signal; ``closing`` says whether
        # the wake-up means "exit" or "replace the session".
        control: dict[str, Any] = {"closing": False, "pending": None, "ready": False}

        def _resolve_pending(ok: bool) -> None:
            if not ok:
                control.pop("auto_reconnect", None)
            waiter, control["pending"] = control.get("pending"), None
            if waiter is not None and not waiter.done():
                waiter.set_result(ok)

        async def _wait_for_request() -> bool:
            """Block until shutdown, a reconnect request, or a dead transport.
            True = reconnect."""
            try:
                await stop_event.wait()
            except asyncio.CancelledError as exc:
                if control["closing"] or not _is_anyio_scope_cancel(exc):
                    # close_all upgrades to cancel when the graceful wait_for
                    # times out; anything else cancelling this task is a
                    # shutdown too. Let the stack unwind on this same task.
                    control["closing"] = True
                    return False
                # Not a shutdown: the toolkit's transport (an anyio task group
                # entered on THIS task) lost a worker and cancelled its host.
                # Reading this as a shutdown leaves a dead session bound and
                # silently refuses later reconnects. Replace the session now,
                # before a caller finds it.
                control["transport_lost"] = True
                stop_event.clear()
                if control.get("pending") is None:
                    # Publish the reconnect like a caller would, so callers
                    # that arrive meanwhile wait for the new handshake and
                    # join it instead of requesting (and tearing down) another.
                    loop = asyncio.get_running_loop()
                    control["pending"] = loop.create_future()
                    control["pending_deadline"] = loop.time() + _MCP_RECONNECT_WAIT
                    control["handshake_timeout"] = _MCP_CONNECT_TIMEOUT
                    control["auto_reconnect"] = True
                elog("mcp.session_transport_lost", level="warning", name=spec.name,
                     error=str(exc.args[0]) if exc.args else "")
                return True
            if control["closing"]:
                return False
            stop_event.clear()
            return True

        async def _enter(timeout: float) -> AsyncExitStack:
            stack = AsyncExitStack()
            try:
                async with asyncio.timeout(timeout):
                    await stack.enter_async_context(toolkit)
            except BaseException:
                # MCPTools.__aenter__ owns rollback of a failed partial entry.
                # The stack owns only a successfully entered toolkit.
                try:
                    await stack.aclose()
                except BaseException:  # noqa: BLE001
                    pass
                raise
            return stack

        def _own_transport_cancel(exc: BaseException) -> bool:
            # The only anyio cancel scopes that can reach this task's own code
            # are the task groups its toolkit's transport and session opened
            # here (a scope absorbs the cancellations it causes itself). While
            # the supervisor is still inside a dead transport's scope, anyio
            # re-delivers that cancellation at every await, including during a
            # handshake whose transport died. Those must not abort the
            # teardown (it is what leaves the scope) nor kill the supervisor.
            # A shutdown's cancellation still propagates.
            return not control["closing"] and _is_anyio_scope_cancel(exc)

        async def _close(stack: AsyncExitStack | None) -> None:
            # Bounded: a transport that hangs while closing must not wedge the
            # supervisor (and with it every later reconnect) forever.
            if stack is not None:
                try:
                    async with asyncio.timeout(_MCP_CLOSE_TIMEOUT):
                        await stack.aclose()
                except asyncio.CancelledError as exc:
                    if not _own_transport_cancel(exc):
                        raise
                    # The dead transport's scope re-delivered its cancellation
                    # while the session closed. ``MCPTools.__aexit__`` still
                    # released the transport; a toolkit that stops at the
                    # session leaves that context (the cancelled scope) open.
                    await _close_transport_context()
                except BaseException:  # noqa: BLE001 — a dead transport may fail to close
                    # ``MCPTools.__aexit__`` skips its transport context when
                    # closing the session raised; close that one too, on this
                    # task, so the old transport's workers do not outlive it.
                    await _close_transport_context()
            control["transport_lost"] = False
            _forget_session(toolkit)

        async def _close_transport_context() -> None:
            context = getattr(toolkit, "_context", None)
            if context is not None:
                try:
                    async with asyncio.timeout(_MCP_CLOSE_TIMEOUT):
                        await context.__aexit__(None, None, None)
                except asyncio.CancelledError as exc:
                    if not _own_transport_cancel(exc):
                        raise
                except BaseException:  # noqa: BLE001
                    pass

        async def _supervisor() -> None:
            # Open the stack INSIDE this task so __aenter__ and __aexit__
            # are both on the same task — anyio's cancel-scope invariant.
            # On request the loop re-enters the SAME toolkit instance: a
            # streamable-HTTP/stdio session whose streams closed (one timed
            # out POST is enough) never recovers in place, and the capability
            # catalog is bound to this exact toolkit object, so the session
            # is replaced here rather than the toolkit.
            stack: AsyncExitStack | None = None
            try:
                try:
                    stack = await _enter(initial_timeout)
                except BaseException as e:
                    handshake_error["err"] = e
                    ready_event.set()
                    return
                # Handshake succeeded. Signal the pool and hold the stack open
                # until shutdown or a reconnect request.
                control["ready"] = True
                ready_event.set()
                while await _wait_for_request():
                    control["ready"] = False
                    lost = bool(control.get("transport_lost"))
                    # Close the dead session on this task. A dead transport may
                    # raise while closing; it is gone either way.
                    await _close(stack)
                    stack = None
                    if control["closing"]:
                        return
                    try:
                        stack = await _enter(control["handshake_timeout"])
                        if not _toolkit_ready(toolkit):
                            raise RuntimeError("MCP session did not initialize")
                    except asyncio.CancelledError as e:
                        if not _own_transport_cancel(e):
                            raise
                        # The new transport died during its handshake (one
                        # failed initialize POST is enough now that
                        # ``MCPTools.initialize`` re-raises cancellation).
                        # ``MCPTools.__aenter__`` already unwound both contexts
                        # on this task, so the supervisor has left the
                        # cancelled scope and will not be woken again by it.
                        elog("mcp.session_reconnect_failed", level="warning",
                             name=spec.name, error="transport lost during the handshake",
                             reason="transport_lost" if lost else "requested")
                        await _close(stack)
                        stack = None
                        self._reconnect_failed(spec, toolkit, e)
                        _resolve_pending(False)
                        continue
                    except BaseException as e:  # noqa: BLE001
                        elog("mcp.session_reconnect_failed", level="warning",
                             name=spec.name, error=f"{type(e).__name__}: {e}",
                             reason="transport_lost" if lost else "requested")
                        await _close(stack)
                        stack = None
                        self._reconnect_failed(spec, toolkit, e)
                        _resolve_pending(False)
                        continue
                    if control["closing"]:
                        return
                    control["ready"] = True
                    if self._toolkit_by_name.get(spec.name) is toolkit:
                        self._startup_pending.pop(spec.name, None)
                        self._connection_failures.pop(spec.name, None)
                    if control.pop("auto_reconnect", False):
                        # Nobody asked: no initiator will log the outcome.
                        elog("mcp.session_reconnected", name=spec.name,
                             tools=len(getattr(toolkit, "functions", {}) or {}),
                             reason="transport_lost")
                    _resolve_pending(True)
            except BaseException:  # noqa: BLE001 — best-effort cleanup
                # Any cleanup exception is logged by the caller; keep the
                # task complete so close_all's await returns.
                pass
            finally:
                control["ready"] = False
                # Resolve first: a cancellation while closing must not leave
                # callers waiting on a reconnect that will never finish.
                _resolve_pending(False)
                if stack is not None:
                    await _close(stack)

        sup_task = asyncio.create_task(
            _supervisor(), name=f"mcp-supervisor:{spec.name}"
        )

        async def _wait_handshake() -> None:
            await ready_event.wait()

        try:
            # +1 grace second so ``asyncio.timeout`` inside the supervisor
            # fires FIRST and records the error, rather than this outer
            # wait_for tripping on the same boundary and synthesising a
            # TimeoutError of its own.
            await asyncio.wait_for(
                _wait_handshake(), timeout=initial_timeout + 1
            )
        except asyncio.TimeoutError:
            # Supervisor didn't report ready within our outer bound — stop
            # it, drain it, and report as a timeout. This path is defensive:
            # the inner handshake deadline should
            # already have fired and set ready_event with an error.
            elog("mcp.timeout", level="warning", name=spec.name, seconds=initial_timeout)
            self._record_connection_failure(spec.name, TimeoutError(), "connect")
            control["closing"] = True
            stop_event.set()
            try:
                await asyncio.wait_for(sup_task, timeout=_MCP_CLOSE_TIMEOUT)
            except asyncio.TimeoutError:
                sup_task.cancel()
                try:
                    await sup_task
                except BaseException:  # noqa: BLE001
                    pass
            return None
        except BaseException as e:
            # The outer task itself was cancelled while we were waiting.
            # Tell the supervisor to exit, then re-raise so shutdown
            # propagates like it used to.
            control["closing"] = True
            stop_event.set()
            try:
                await asyncio.wait_for(sup_task, timeout=_MCP_CLOSE_TIMEOUT)
            except BaseException:  # noqa: BLE001
                sup_task.cancel()
                try:
                    await sup_task
                except BaseException:
                    pass
            if callable(cancelling) and cancelling() > cancel_before:
                raise
            elog("mcp.error", level="warning", name=spec.name, error=str(e), phase="connect")
            self._record_connection_failure(spec.name, e, "connect")
            return None

        err = handshake_error["err"]
        if err is not None:
            # Handshake failed inside the supervisor. The supervisor has
            # already returned (its async-with block exited on the same
            # task it entered); we just need to await the task to
            # completion and surface the error.
            try:
                await sup_task
            except BaseException:  # noqa: BLE001
                pass
            self._record_connection_failure(spec.name, err, "connect")
            if isinstance(err, asyncio.TimeoutError):
                elog("mcp.timeout", level="warning", name=spec.name, seconds=initial_timeout)
            else:
                # If the outer task was externally cancelled (not us —
                # something above us asked for shutdown), propagate.
                if callable(cancelling) and cancelling() > cancel_before:
                    raise err
                elog("mcp.error", level="warning", name=spec.name, error=str(err), phase="connect")
            return None

        # Success — register the supervisor so close_all can unwind it.
        self._toolkit_supervisors.append(
            _ToolkitSupervisor(name=spec.name, task=sup_task, stop_event=stop_event,
                               toolkit=toolkit, control=control, spec=spec)
        )
        # The tool entrypoints (``_runner/utils/mcp.py``) call this when the
        # session they were handed is structurally dead. Fakes and toolkits
        # that refuse new attributes simply keep the old behaviour.
        try:
            toolkit._openagent_reconnect = self._reconnect_hook(toolkit)
            toolkit._openagent_await_ready = self._ready_hook(toolkit)
        except Exception:  # noqa: BLE001
            pass
        return toolkit

    def _ready_hook(self, toolkit: Any):
        async def _await_ready() -> bool:
            return await self.await_toolkit_ready(toolkit)
        return _await_ready

    async def _replace_wedged_toolkit(self, sup: _ToolkitSupervisor, *, reason: str = "") -> bool:
        """Swap a toolkit whose supervisor is stuck for a freshly built one.

        The stuck task keeps the old toolkit (its contexts can only be exited
        on that task); it is told to close and is cancelled best-effort. The
        replacement runs as a pool-owned task, so cancelling the caller cannot
        strand the registry half-way, and at most one runs per supervisor. It
        publishes only if no reload/close_all happened meanwhile. Returns
        False: the caller's toolkit is the old one, and its next lookup finds
        the replacement.
        """
        control = sup.control if sup.control is not None else {}
        task = control.get("replacement")
        if task is None:
            # Captured now, not when the task starts: a reload() that runs in
            # between must invalidate this replacement.
            generation = getattr(self, "_lifecycle_generation", 0)
            task = asyncio.create_task(self._run_replacement(sup, reason, generation),
                                       name=f"mcp-replace:{sup.name}")
            control["replacement"] = task
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 — the replacement logs its own failure
            logger.debug("MCP toolkit replacement for %s failed: %s", sup.name, e)
        return False

    def _replacement_is_current(self, name: str, generation: int, old: Any) -> bool:
        return (
            self._connected
            and getattr(self, "_lifecycle_generation", 0) == generation
            and any(spec.name == name for spec in self.specs)
            and self._toolkit_by_name.get(name) in (None, old)
        )

    async def _run_replacement(self, sup: _ToolkitSupervisor, reason: str, generation: int) -> None:
        control = sup.control if sup.control is not None else {}
        control["closing"] = True
        sup.stop_event.set()
        if sup not in self._toolkit_supervisors or not self._replacement_is_current(
                sup.name, generation, sup.toolkit):
            # Retired by close_all()/reload() before this task started.
            return
        self._toolkit_supervisors.remove(sup)
        if not sup.task.done():
            sup.task.cancel()
        elog("mcp.session_reconnect_wedged", level="warning", name=sup.name, reason=reason)
        old = sup.toolkit
        spec = sup.spec
        if spec is None:
            return
        new_toolkit = await self._build_and_enter_toolkit(spec)
        if not self._replacement_is_current(sup.name, generation, old):
            # The pool was closed or reloaded while we built: the new pool
            # owns this name now. Retire our build instead of publishing it.
            if new_toolkit is not None:
                mine = next((s for s in self._toolkit_supervisors if s.toolkit is new_toolkit), None)
                if mine is not None:
                    self._toolkit_supervisors.remove(mine)
                    await self._shutdown_supervisor(mine)
            elog("mcp.session_replacement_discarded", level="warning", name=sup.name)
            return
        try:
            self._runtime_toolkits.remove(old)
        except ValueError:
            pass
        if new_toolkit is None:
            self._toolkit_by_name.pop(sup.name, None)
            self._tool_counts[sup.name] = 0
            elog("mcp.respawn_failed", level="warning", name=sup.name)
        else:
            count = len(getattr(new_toolkit, "functions", {}) or {})
            if not _discovery_complete(new_toolkit, count):
                # MCPTools.initialize() swallows handshake failures: give the
                # build the same stealth-fail recovery connect_all() gives it.
                count = await self._recover_dormant_toolkit(new_toolkit, spec)
                if not self._replacement_is_current(sup.name, generation, old):
                    mine = next((s for s in self._toolkit_supervisors if s.toolkit is new_toolkit), None)
                    if mine is not None:
                        self._toolkit_supervisors.remove(mine)
                        await self._shutdown_supervisor(mine)
                    elog("mcp.session_replacement_discarded", level="warning", name=sup.name)
                    return
            self._runtime_toolkits.append(new_toolkit)
            self._toolkit_by_name[sup.name] = new_toolkit
            self._tool_counts[sup.name] = count
            if _discovery_complete(new_toolkit, count):
                self._last_connect_error.pop(sup.name, None)
                self._connection_failures.pop(sup.name, None)
                elog("mcp.respawn_succeeded", name=sup.name, tools=count)
            else:
                # Same state connect_all() leaves a server in when it cannot
                # handshake: visible as dormant (monitored), recovered by reload.
                self._last_connect_error.setdefault(
                    sup.name, "replacement connected but exposed 0 tools",
                )
                elog("mcp.dormant", level="warning", name=sup.name)
        self._update_pending_handshake(spec, new_toolkit)
        self._catalog_summary_cache = None
        if self._capability_binding is not None:
            self._capability_binding.sync()

    def _pending_stdio_timeout(self, name: str) -> bool:
        spec = self._startup_pending.get(name)
        return bool(spec and spec.is_stdio and self._connection_failures.get(name, {}).get("code") == "timeout")

    async def _await_startup_recovery(self, sup: _ToolkitSupervisor) -> bool:
        """Reserve a slow stdio restart for the pool throughout backoff and cooldown."""
        recovery = self._startup_retries.get(sup.name)
        if recovery is None:
            return False
        # Waiting for the job covers backoff as well as the handshake. A
        # foreground timeout or cancellation must leave the pool-owned job alive.
        done, _ = await asyncio.wait((recovery,), timeout=_MCP_RECONNECT_WAIT)
        if not done or recovery.cancelled() or sup.name in self._startup_pending:
            return False
        control = sup.control
        return bool(self._toolkit_by_name.get(sup.name) is sup.toolkit and control
                    and control["ready"] and not control["closing"] and control["pending"] is None)

    async def await_toolkit_ready(self, toolkit: Any) -> bool:
        """Join an in-flight reconnect before a call resolves the session.

        ``MCPTools._connect`` publishes the new ``session`` before its
        handshake finishes, so a caller arriving mid-reconnect must wait for
        the handshake instead of sending ``tools/call`` on a session that is
        not initialized. No-op (True) when nothing is pending.
        """
        sup = next((s for s in self._toolkit_supervisors if s.toolkit is toolkit), None)
        if sup is None or sup.control is None:
            return True
        if self._pending_stdio_timeout(sup.name):
            return await self._await_startup_recovery(sup)
        waiter = sup.control.get("pending")
        if waiter is None:
            return True
        loop = asyncio.get_running_loop()
        remaining = sup.control["pending_deadline"] - loop.time()
        if not waiter.done() and remaining <= 0:
            return await self._replace_wedged_toolkit(sup, reason="reconnect_stuck")
        try:
            return bool(await asyncio.wait_for(asyncio.shield(waiter), timeout=min(_MCP_RECONNECT_WAIT, remaining)))
        except asyncio.TimeoutError:
            return False

    @staticmethod
    def _reconnect_skipped(name: str, why: str, reason: str = "", *,
                           level: str = "warning", replace: bool = False) -> None:
        elog("mcp.session_reconnect_skipped", level=level, name=name or "?",
             why=why, reason=reason, replace=replace)

    def _reconnect_hook(self, toolkit: Any):
        async def _reconnect(dead_session: Any = None, *, reason: str = "") -> bool:
            return await self.reconnect_toolkit(toolkit, dead_session, reason=reason)
        return _reconnect

    async def reconnect_toolkit(
        self, toolkit: Any, dead_session: Any = None, *, reason: str = "",
    ) -> bool:
        """Replace a structurally dead MCP session on its own supervisor task.

        A closed stream (``ClosedResourceError`` & friends) never recovers in
        place: before this, every later call on that toolkit failed until the
        process restarted, while callers treated the ``Error:`` results as
        completed work (2026-10-28, example-agent → external service for two hours).

        The supervisor task that entered the toolkit exits its context (closing
        the dead session on the task that opened it, as anyio requires) and
        re-enters the same toolkit object, so the capability catalog binding
        and the tool names stay valid. Concurrent callers share one reconnect;
        a caller whose ``dead_session`` was already replaced returns at once.
        Returns True when the toolkit has a live, re-initialized session.
        """
        return await self._reconnect_toolkit(toolkit, dead_session, reason=reason)

    async def _reconnect_toolkit(self, toolkit: Any, dead_session: Any, *,
                                 reason: str, handshake_timeout: float | None = None) -> bool:
        sup = next((s for s in self._toolkit_supervisors if s.toolkit is toolkit), None)
        name = sup.name if sup is not None else self._toolkit_name(toolkit)
        if sup is None or sup.control is None:
            # Every refusal leaves an event: on 6-Nov-2026 this method
            # returned False for 35 minutes and nothing said why.
            self._reconnect_skipped(name, "no_supervisor" if sup is None else "no_control", reason)
            return False
        control = sup.control
        if handshake_timeout is None:
            if self._pending_stdio_timeout(name):
                return await self._await_startup_recovery(sup)
            handshake_timeout = _MCP_CONNECT_TIMEOUT
        if control.get("closing") or sup.task.done():
            if (sup in self._toolkit_supervisors and self._connected
                    and sup.spec is not None and control.get("replacement") is None):
                # close_all()/reload()/a replacement unregister a supervisor
                # before they stop it, so a registered one that is closing or
                # gone stopped by itself and can never service a reconnect.
                # Rebuild the toolkit (pool-owned, generation-checked): the
                # caller's call fails, the next lookup finds the replacement.
                self._reconnect_skipped(name, "supervisor_exited", reason, replace=True)
                return await self._replace_wedged_toolkit(sup, reason=reason or "supervisor_exited")
            self._reconnect_skipped(name, "closing", reason)
            return False
        waiter = control.get("pending")
        loop = asyncio.get_running_loop()
        if waiter is not None and not waiter.done() and loop.time() >= control["pending_deadline"]:
            # The supervisor is stuck closing the dead transport (e.g. an
            # anyio task group draining a shielded child ignores the bounded
            # close). It can never service another reconnect: replace it.
            return await self._replace_wedged_toolkit(sup, reason=reason)
        # Allow the supervisor's normal teardown margin. A foreground caller
        # can stop waiting before a longer background handshake finishes.
        wait_budget = _MCP_RECONNECT_WAIT + (handshake_timeout - _MCP_CONNECT_TIMEOUT)
        initiator = waiter is None
        if initiator:
            current = getattr(toolkit, "session", None)
            if (dead_session is not None and current is not None
                    and current is not dead_session and control.get("ready")):
                # Another caller (or the supervisor itself, after a lost
                # transport) already replaced that session, and the new one
                # finished its handshake.
                self._reconnect_skipped(sup.name, "already_replaced", reason, level="info")
                return True
            waiter = loop.create_future()
            control["pending"] = waiter
            control["pending_deadline"] = loop.time() + wait_budget
            control["handshake_timeout"] = handshake_timeout
            elog("mcp.session_reconnect_attempt", level="warning", name=sup.name, reason=reason)
            # Only the caller that opens a reconnect wakes the supervisor;
            # later callers join it, so a fresh session is never torn down
            # by a request that arrived while it was being opened.
            sup.stop_event.set()
        try:
            remaining = control["pending_deadline"] - loop.time()
            ok = bool(await asyncio.wait_for(asyncio.shield(waiter), timeout=min(wait_budget, remaining)))
        except asyncio.TimeoutError:
            ok = False
        if initiator:
            if ok:
                count = len(getattr(toolkit, "functions", {}) or {})
                self._tool_counts[sup.name] = count
                self._catalog_summary_cache = None
                elog("mcp.session_reconnected", name=sup.name, tools=count)
            else:
                elog("mcp.session_reconnect_failed", level="warning", name=sup.name,
                     reason=reason)
        return ok

    # Last error from the most recent _recover_dormant_toolkit call,
    # keyed by spec.name. Lets connect_all decide whether a dead session
    # Diagnostic class name; dead-session recovery separately uses the shared
    # recursive classifier, including SDK wrappers and exception groups.
    # Populated even on success — empty string means "no error captured".
    _last_recovery_error_type: dict[str, str]

    async def _recover_dormant_toolkit(
        self, toolkit: Any, spec: _ServerSpec,
    ) -> int:
        """Re-run init against a stealth-failed handshake AND surface the
        real exception that the runtime's blanket ``except (RuntimeError,
        BaseException): log_error(...)`` would otherwise eat.

        Two paths, picked by introspection so this still works across
        runtime rewrites and on in-process Toolkits:

        1. **Bypass path (preferred)** — when the toolkit looks like
           the runtime's ``MCPTools`` (has ``session`` + ``build_tools``),
           we skip ``initialize()`` and call its two underlying coroutines
           directly: ``session.initialize()`` then ``build_tools()``.
           Identical work to what the runtime's init does, but WITHOUT the
           blanket-except, so the real exception propagates and we can
           log type, message, and traceback. The ``phase`` field tells
           ops which step blew up — ``session.initialize`` (handshake
           with the subprocess) vs ``build_tools`` (parsing the tool
           catalogue) — which is the diagnostic we don't currently have.
        2. **Fallback path** — for toolkits we don't recognise, just
           call ``initialize()``. Same behaviour as before; we still
           catch and log so a permanently-broken MCP eventually dormants.

        ``initialize()`` and the two underlying coroutines do NOT touch
        the anyio cancel scope opened by ``stdio_client.__aenter__``
        (only ``__aexit__`` does). So calling them from this task —
        which is NOT the supervisor task — is safe; the scope stays
        owned end-to-end by the supervisor.

        Returns the tool count after recovery (zero if all retries
        failed). Recovery telemetry is emitted as ``mcp.recovery_failed``
        / ``mcp.recovery_succeeded`` with enough fields to root-cause
        the next incident — see the PR description for the bug history.
        """
        # Reset the per-attempt error trace BEFORE the loop. We populate
        # ``_last_recovery_error_type[spec.name]`` from each attempt's
        # exception class so ``connect_all`` can decide whether to escalate
        # to a full re-spawn, including SDK wrappers and exception groups.
        self._last_recovery_error_type[spec.name] = ""
        self._dead_recovery_sessions.discard(spec.name)

        # Detect the bypass path. We test for callable methods, not for
        # the MCPTools class, so a future runtime rewrite that keeps the
        # same shape still works.
        session = getattr(toolkit, "session", None)
        build_tools = getattr(toolkit, "build_tools", None)
        bypass_available = (
            session is not None
            and callable(getattr(session, "initialize", None))
            and callable(build_tools)
        )
        initialize = getattr(toolkit, "initialize", None)
        if not bypass_available and not callable(initialize):
            # Nothing we can do — toolkit doesn't expose a re-init path.
            return len(getattr(toolkit, "functions", {}) or {})

        for attempt in range(1, _DORMANT_RECOVERY_ATTEMPTS + 1):
            # Reset the idempotency flag: ``initialize()`` short-circuits
            # on ``self._initialized``, even when the previous attempt
            # left ``functions`` empty. Best-effort — the attribute may
            # not exist on non-runtime toolkits.
            try:
                toolkit._initialized = False  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                pass

            phase: str | None = None
            err: BaseException | None = None
            try:
                async with asyncio.timeout(_DORMANT_RECOVERY_TIMEOUT):
                    if bypass_available:
                        # Bypass the runtime's blanket-except so the real
                        # error surfaces. ``session.initialize`` is the MCP
                        # protocol-level handshake (initialize/initialized
                        # message exchange); ``build_tools`` lists tools
                        # and constructs Function wrappers.
                        phase = "session.initialize"
                        await session.initialize()
                        phase = "build_tools"
                        await build_tools()
                        try:
                            toolkit._initialized = True  # type: ignore[attr-defined]
                        except Exception:  # noqa: BLE001
                            pass
                    else:
                        phase = "initialize"
                        result = initialize()  # type: ignore[misc]
                        if inspect.isawaitable(result):
                            await result
            except BaseException as e:  # noqa: BLE001 — we want EVERYTHING
                if isinstance(e, asyncio.CancelledError):
                    raise
                err = e

            count = len(getattr(toolkit, "functions", {}) or {})
            if err is None and _discovery_complete(toolkit, count):
                self._last_connect_error.pop(spec.name, None)
                self._connection_failures.pop(spec.name, None)
                self._dead_recovery_sessions.discard(spec.name)
                elog(
                    "mcp.recovery_succeeded",
                    name=spec.name,
                    attempt=attempt,
                    tools=count,
                    phase=phase,
                    bypassed_agno_swallow=bypass_available,
                )
                return count

            # Recovery attempt failed — log with full diagnostic context.
            # ``error_type`` is what we actually need to root-cause:
            # BaseExceptionGroup vs CancelledError vs ConnectionError
            # vs ValueError each point at a different class of bug.
            if err is not None:
                from openagent_core.core._runner.utils.mcp import _session_is_dead
                if _session_is_dead(err):
                    self._dead_recovery_sessions.add(spec.name)
                else:
                    self._dead_recovery_sessions.discard(spec.name)
                self._record_connection_failure(spec.name, err, phase or "initialize")
                self._last_recovery_error_type[spec.name] = type(err).__name__
                # Remember a human-readable cause so the workflow validator
                # and UI can explain a present-but-empty MCP (0 tools) with
                # the REAL reason — e.g. "401 Unauthorized" from a missing
                # Authorization header — instead of a bare empty tool list.
                self._last_connect_error[spec.name] = (
                    f"{type(err).__name__}: {str(err)[:200]}"
                )
                # Pull a short traceback summary — full traceback is too
                # noisy for elog but the last frame usually identifies
                # the failing call (e.g. anyio TaskGroup vs mcp.session).
                import traceback as _tb
                tb_summary = "".join(
                    _tb.format_exception(type(err), err, err.__traceback__)
                )[-1500:]
                # If it's an ExceptionGroup, also unpack inner errors —
                # those are where the real anyio cancel-scope failures
                # live, hidden under a generic group wrapper.
                inner_types: list[str] = []
                inner_msgs: list[str] = []
                exceptions = getattr(err, "exceptions", None)
                if exceptions:
                    for sub in exceptions[:5]:
                        inner_types.append(type(sub).__name__)
                        inner_msgs.append(str(sub)[:200])
                elog(
                    "mcp.recovery_failed",
                    level="warning",
                    name=spec.name,
                    attempt=attempt,
                    phase=phase,
                    error_type=type(err).__name__,
                    error=str(err)[:500],
                    traceback=tb_summary,
                    inner_types=inner_types or None,
                    inner_msgs=inner_msgs or None,
                    bypassed_agno_swallow=bypass_available,
                )
            else:
                # No exception but functions still empty — the runtime's
                # blanket-except triggered on the fallback path and
                # we genuinely have no signal. Log so ops can grep
                # for this case and bump up the runtime's logger to DEBUG.
                elog(
                    "mcp.recovery_silent_fail",
                    level="warning",
                    name=spec.name,
                    attempt=attempt,
                    phase=phase,
                    note=(
                        "the runtime swallowed the init exception; enable "
                        "logger 'openagent' at DEBUG for the underlying "
                        "log_error message"
                    ),
                )

            if attempt < _DORMANT_RECOVERY_ATTEMPTS:
                await asyncio.sleep(_DORMANT_RECOVERY_BACKOFF * attempt)

        return 0

    async def _build_and_enter_toolkit(self, spec: _ServerSpec, *, initial_timeout: float | None = None) -> Any | None:
        """Construct an ``MCPTools`` for one spec, enter it, return it.

        Returns ``None`` on any failure and logs a warning — one bad MCP
        shouldn't kill the agent.
        """
        try:
            # Import directly from the submodule (not via the package
            # ``__init__``) so test fakes installed in ``sys.modules`` at
            # ``openagent_core.mcp._runtime.mcp.mcp`` are picked up — going through
            # the package re-uses the real class cached at first
            # import-time.
            from openagent_core.mcp._runtime.mcp.mcp import MCPTools
            from openagent_core.mcp._runtime.mcp.params import StreamableHTTPClientParams
            from mcp import StdioServerParameters
        except ImportError as exc:
            self._record_connection_failure(spec.name, exc, "import")
            logger.error("Cannot build MCP toolkits — runtime or mcp SDK missing: %s", exc)
            return None

        read_timeout = _mcp_read_timeout_seconds(spec.name)
        # ``${secret:OPENAGENT_MCP_SECRET_*}`` references are resolved only
        # here, into the transport parameters: the spec, catalog, status and
        # logs keep the reference, never the value (see secret_refs).
        from .secret_refs import SecretReferenceError, resolve_mapping
        try:
            connect_env = resolve_mapping(spec.env) if spec.is_stdio else spec.env
            connect_headers = None if spec.is_stdio else resolve_mapping(spec.headers)
        except SecretReferenceError as exc:
            self._record_connection_failure(spec.name, exc, "configure")
            elog("mcp.error", level="warning", name=spec.name, error=str(exc), phase="configure")
            logger.warning("MCP '%s' not started: %s", spec.name, exc)
            return None
        try:
            if spec.is_stdio:
                params = StdioServerParameters(
                    command=spec.command[0],
                    args=spec.command[1:] + spec.args,
                    env=connect_env,
                    cwd=spec.cwd,
                )
                toolkit = MCPTools(
                    server_params=params,
                    transport="stdio",
                    tool_name_prefix=_safe_prefix(spec.name),
                    timeout_seconds=read_timeout or _MCP_TIMEOUT_SECONDS,
                )
            elif spec.url:
                # Streamable HTTP is the runtime's default for URL-based servers.
                # Headers (e.g. Authorization: Bearer …) MUST be passed via
                # server_params — MCPTools' top-level kwargs don't surface
                # them to the HTTP transport, so without this every auth-
                # gated remote MCP gets a 401 and dies with
                # anyio.ClosedResourceError on session.initialize.
                http_params = StreamableHTTPClientParams(
                    url=spec.url,
                    headers=connect_headers or None,
                )
                if read_timeout:
                    # ``MCPTools`` uses the smaller of ``timeout_seconds`` and
                    # this ``timeout`` as the session read timeout, so without
                    # an override every HTTP MCP call is cut at the params'
                    # 30 s (not _MCP_TIMEOUT_SECONDS), which may be too short
                    # for a server with long-running read operations.
                    http_params.timeout = timedelta(seconds=read_timeout)
                    sse_read = http_params.sse_read_timeout or timedelta(seconds=300)
                    if sse_read.total_seconds() < read_timeout:
                        http_params.sse_read_timeout = timedelta(seconds=read_timeout)
                    http_params.httpx_client_factory = _bounded_connect_http_client
                if spec.public_https_only:
                    from functools import partial
                    from .public_https import public_https_client
                    http_params.httpx_client_factory = partial(public_https_client, spec.url)
                toolkit = MCPTools(
                    server_params=http_params,
                    transport="streamable-http",
                    tool_name_prefix=_safe_prefix(spec.name),
                    timeout_seconds=_MCP_TIMEOUT_SECONDS,
                )
            else:
                logger.warning("MCP spec '%s' has neither command nor url — skipping", spec.name)
                return None
        except Exception as e:
            self._record_connection_failure(spec.name, e, "construct")
            elog("mcp.error", level="warning", name=spec.name, error=str(e), phase="construct")
            return None

        if initial_timeout is None:
            return await self._safe_enter(toolkit, spec)
        return await self._safe_enter(toolkit, spec, initial_timeout=initial_timeout)

    # ── Provider-facing accessors ───────────────────────────────────────

    def _record_connection_failure(self, name: str, error: BaseException, phase: str) -> None:
        # Administrative diagnostics are deliberately fixed codes. Exception
        # messages/data may contain credentials, URLs, subprocess output or PII.
        from openagent_core.core._runner.utils.mcp import _session_is_dead
        from .secret_refs import SecretReferenceError
        import ssl
        import httpx
        chain = []
        seen = set()
        remaining = [error]
        while remaining:
            item = remaining.pop()
            if item is None or id(item) in seen:
                continue
            seen.add(id(item))
            chain.append(item)
            remaining.extend(getattr(item, "exceptions", ()))
            remaining.extend((item.__cause__, item.__context__))
        statuses = {item.response.status_code for item in chain if isinstance(item, httpx.HTTPStatusError)}
        # A cancelled AnyIO supervisor can carry both "connection closed" and
        # an HTTP rejection. Explicit denials and TLS validation win.
        if any(isinstance(item, SecretReferenceError) for item in chain):
            code = "secret_unavailable"
        elif statuses.intersection({401, 403, 407}) or any(isinstance(item, PermissionError) for item in chain):
            code = "permission_denied"
        elif any(isinstance(item, FileNotFoundError) for item in chain):
            code = "process_not_found"
        elif any(isinstance(item, ssl.SSLError) for item in chain):
            code = "tls_failed"
        elif statuses:
            code = "service_unavailable" if statuses <= {408, 500, 502, 503, 504} else "http_rejected"
        elif any(isinstance(item, (TimeoutError, httpx.TimeoutException)) for item in chain):
            code = "timeout"
        elif any(isinstance(item, (httpx.NetworkError, ConnectionError)) for item in chain):
            code = "transport_unreachable"
        elif _session_is_dead(error):
            code = "transport_closed"
        else:
            code = "initialization_failed"
        self._connection_failures[name] = {"code": code, "phase": phase}

    def connection_status(self) -> list[dict[str, Any]]:
        """Credential-free snapshot of all configured sources, including failed starts.

        This never starts, pings, reconnects or calls a source. Ready describes
        the current local catalog; provider authentication still needs a real call.
        """
        rows = []
        for spec in self.specs:
            toolkit = self._toolkit_by_name.get(spec.name)
            count = self._toolkit_tool_count(toolkit)
            ready = spec.name not in self._connection_failures and _discovery_complete(toolkit, count)
            state = "ready" if ready else ("dormant" if toolkit is not None else "unavailable")
            row = {"mcp_name": spec.name, "state": state, "tool_count": count if ready else 0}
            if state != "ready" and spec.name in self._connection_failures:
                row["failure"] = dict(self._connection_failures[spec.name])
            rows.append(row)
        return rows

    @property
    def runtime_toolkits(self) -> list[Any]:
        """Authorized model surface; raw leaf toolkits never leave the pool.

        All tools are discovered and called through the same catalog dispatcher,
        including callers that still use this pre-v1 provider accessor.
        """
        return self.runtime_toolkits_tool_search_only()

    async def startup_toolkit(self, name: str) -> Any | None:
        """Resolve a required module source after its current, bounded startup recovery."""
        recovery = self._startup_retries.get(name)
        if recovery is not None:
            await asyncio.shield(recovery)
        toolkit = self.toolkit_by_name(name)
        if name in self._connection_failures or not _discovery_complete(toolkit, self._toolkit_tool_count(toolkit)):
            return None
        return toolkit

    def toolkit_by_name(self, mcp_name: str) -> Any | None:
        """Resolve a connected toolkit by MCP name, or ``None`` when
        the MCP isn't loaded. Covers both subprocess and in-process
        toolkits — used by the workflow executor to dispatch
        ``mcp-tool`` blocks.
        """
        return self._toolkit_by_name.get(mcp_name)

    def list_mcp_tools(self) -> list[dict[str, Any]]:
        """Shape-for-UI list of every loaded MCP and the tool names it
        exposes. Returns ``[{mcp_name, tools: [{name, description,
        parameters_schema}]}]`` — consumed by the workflow editor's
        tool picker and the ``GET /api/mcp-tools`` endpoint.
        """
        out: list[dict[str, Any]] = []
        for name, toolkit in self._toolkit_by_name.items():
            tools_meta: list[dict[str, Any]] = []
            # Subprocess MCPs (the runtime's MCPTools) populate ``functions``;
            # in-process Toolkits with async-only callables (tool-search,
            # potentially future ones) populate ``async_functions``
            # instead. Merge both so the UI sees every exposed tool —
            # the agent already does the merge via Toolkit's
            # ``get_async_functions()`` so this brings introspection in
            # line with what the model actually sees.
            merged = {
                **(getattr(toolkit, "functions", {}) or {}),
                **(getattr(toolkit, "async_functions", {}) or {}),
            }
            for tool_name, fn in merged.items():
                # The runtime's MCPTools wraps the remote tool; it exposes
                # ``description`` and ``parameters`` on the function
                # object after ``initialize()``. Fall back to empty
                # strings/dicts rather than the inspect machinery so
                # we don't stringify opaque pydantic models.
                tools_meta.append({
                    "name": tool_name,
                    "description": getattr(fn, "description", "") or "",
                    "parameters_schema": getattr(fn, "parameters", None) or {},
                })
            entry: dict[str, Any] = {"mcp_name": name, "tools": tools_meta}
            err = self._last_connect_error.get(name)
            if err and not tools_meta:
                # Surface the connect cause for a present-but-empty MCP so
                # the UI / API can explain 0 tools (e.g. a 401 from a missing
                # Authorization header) rather than showing a blank list.
                entry["error"] = err
            out.append(entry)
        return out

    # ── Tool-budget filtering ───────────────────────────────────────────
    #
    # LLM providers cap how many tools they accept per request (OpenAI:
    # 128). When the pool exposes more tools than the cap, the provider
    # silently drops the alphabetically-late ones — workflow-manager was
    # the canary that surfaced this bug. The method below returns a
    # trimmed view that fits the budget; the trimmed-out MCPs stay
    # reachable via the ``tool-search`` in-process MCP, which the wire
    # layer keeps in the kept set unconditionally.

    def _toolkit_tool_count(self, toolkit: Any) -> int:
        """Tool count for a toolkit, summing sync + async function dicts."""
        return (
            len(getattr(toolkit, "functions", {}) or {})
            + len(getattr(toolkit, "async_functions", {}) or {})
        )

    def _toolkit_name(self, toolkit: Any) -> str:
        """Reverse-lookup a toolkit's MCP name in ``_toolkit_by_name``."""
        for name, tk in self._toolkit_by_name.items():
            if tk is toolkit:
                return name
        return ""

    def runtime_toolkits_under_budget(self, budget: int) -> list[Any]:
        """Compatibility provider view: all leaves use the authorized catalog."""
        return self.runtime_toolkits_tool_search_only()

    # ── Defer-all view (v0.14+) ─────────────────────────────────────────
    #
    # The router now feeds the model ONLY the tool-search MCP up front;
    # every other MCP (in-process or subprocess) is reached via
    # ``tool-search.call_tool``. Uniform discovery surface — the model
    # never gets a mixed "some tools upfront, some deferred" picture
    # that confuses delegation. The view below returns just the
    # tool-search MCP for the model's upfront tool list.

    def runtime_toolkits_tool_search_only(self) -> list[Any]:
        """Return ONLY the ``tool-search`` in-process toolkit.

        Used by ``wire_model_runtime`` to keep just the 4 meta-tools
        (``list_servers`` / ``list_tools`` / ``describe_tool`` /
        ``call_tool``) in the model's upfront tool list. All other
        connected MCPs stay alive in the pool but are reached via
        ``tool-search.call_tool``.
        """
        tk = self._toolkit_by_name.get("tool-search")
        return [tk] if tk is not None else []

    # ── Introspection (used by Agent for system prompt + health endpoints) ─

    @property
    def discovery_presentation(self) -> DiscoveryPresentation:
        """The immutable presentation selected before connecting this pool."""
        return self._discovery_presentation

    def configure_discovery(self, presentation: DiscoveryPresentation) -> MCPPool:
        """Configure public discovery hints without replacing an adapter.

        Call before ``connect_all``. Closing a pool before configuring its next
        lifecycle prevents a live toolkit and its descriptions from diverging.
        """
        if not isinstance(presentation, DiscoveryPresentation):
            raise TypeError("presentation must be a DiscoveryPresentation")
        if self._connected or self._toolkit_by_name or self._toolkit_supervisors:
            raise RuntimeError("Configure discovery before connecting the pool")
        self._discovery_presentation = presentation
        return self

    def server_summary(self) -> dict[str, int]:
        """``{server_name: tool_count}`` for every configured server."""
        return dict(self._tool_counts)

    def server_descriptions(self) -> dict[str, str]:
        """``{server_name: 1-line description}`` for every configured server.

        Pulled from the canonical builtin catalog when a spec matches a
        known builtin (shell, vault, scheduler, …), then from the spec's
        own ``description`` field if it set one, else empty so the
        catalog-summary renderer falls back to a generic blurb. Used by
        :func:`render_catalog_summary` to inject prior-knowledge hints
        into the system prompt so the model doesn't burn a turn on
        ``list_servers``.
        """
        out: dict[str, str] = {}
        for spec in self.specs:
            builtin = BUILTIN_MCP_SPECS.get(spec.name, {}) if isinstance(
                BUILTIN_MCP_SPECS, dict
            ) else {}
            description = (
                getattr(spec, "description", "")
                or builtin.get("description", "")
                or ""
            )
            if description:
                out[spec.name] = description.strip()
        return out

    def server_tool_names(self) -> dict[str, list[str]]:
        """``{server_name: [registered tool keys]}`` for every connected MCP.

        Feeds the catalog summary (:func:`render_catalog_summary`) so the
        model can copy an exact key like ``vault_write_note`` instead of
        guessing — and mis-prefixing — it. The renderer inlines keys only
        for a small allowlist of high-traffic builtins; this returns them
        all and lets the renderer decide.
        """
        out: dict[str, list[str]] = {}
        for name, toolkit in self._toolkit_by_name.items():
            fns = dict(getattr(toolkit, "functions", {}) or {})
            fns.update(getattr(toolkit, "async_functions", {}) or {})
            if fns:
                out[name] = sorted(fns)
        return out

    def render_catalog_summary(self) -> str:
        """Cached markdown block listing every connected MCP server.

        The rendered string is injected into every chat-turn's system
        prompt at the ``{{MCP_CATALOG_SUMMARY}}`` placeholder. The
        server set + tool counts only change on hot-reload, so we cache
        the result and invalidate from ``reload()`` and ``connect_all``.
        """
        if self._catalog_summary_cache is None:
            self._catalog_summary_cache = self._build_catalog_summary()
        return self._catalog_summary_cache

    def _build_catalog_summary(self) -> str:
        """Render the catalog summary from live ``_tool_counts`` /
        ``server_descriptions``. Internal — callers use the cached
        :meth:`render_catalog_summary`.

        Foregrounds ``vault`` (the model's only durable memory) with
        stronger imperative wording. ``tool-search`` always lists last
        because the model already knows about it (it's how the model
        is reading this block).
        """
        summary = dict(self._tool_counts)
        if not summary:
            return "_(no MCPs connected.)_"
        # Delegate the markdown shape to the shared renderer in
        # ``openagent_core.core.prompts`` so the pool's cached output and the
        # duck-typed test fallback can't drift apart.
        from openagent_core.core.prompts import _render_catalog_summary_lines

        return _render_catalog_summary_lines(
            summary, self.server_descriptions(), self.server_tool_names()
        )

    def dormant_servers(self) -> list[str]:
        return sorted(name for name, count in self._tool_counts.items() if count == 0)

    @property
    def server_count(self) -> int:
        return len(self.specs)

    @property
    def total_tool_count(self) -> int:
        return sum(self._tool_counts.values())

    def __repr__(self) -> str:
        state = "connected" if self._connected else "idle"
        return f"MCPPool(servers={self.server_count}, tools={self.total_tool_count}, state={state})"
