"""PTC dispatch through the host's explicitly supplied code executor.

Core owns the authenticated RPC bridge and tool budget. The consumer supplies
process execution and storage; no provider credentials or ambient environment
are inherited, and a missing/unavailable sandbox never falls back to the host.
"""
from __future__ import annotations

import asyncio
import json
import os
import posixpath
import secrets
import shlex
import shutil
import tempfile
import time
from typing import Any

from openagent_core.core.dry_run import dry_run_scope
from openagent_core.core.logging import elog
from openagent_core.core.tool_output import cap_tool_output
from openagent_core.mcp.servers.tool_search.adapters import _call_scoped_tool_impl, _decode_tool_args
from openagent_core.runtime import current_runtime, current_execution_context, current_run_id, execution_scope
from openagent_core.core.execution_origin import current_execution_origin, execution_origin_scope, current_ingress_identity, ingress_identity_scope

# Guard on a single request line so a malformed/hostile child cannot make the
# handler buffer without bound. A tool call's JSON args are tiny; 4 MB is
# generous.
_MAX_REQUEST_LINE = 4 * 1024 * 1024

# Host env keys whose NAME looks like it carries a secret. Blanked in the child
# env (defense in depth): the child reaches tools only via the RPC bridge, so it
# never needs a provider key, a bot token, or a signing secret. Substring match,
# case-insensitive. Non-secret vars (PATH, HOME, LANG, …) pass through so the
# interpreter and any subprocess still work.
_SECRET_NAME_MARKERS = (
    "key", "token", "secret", "password", "passwd", "credential", "api",
    "auth", "private",
)


def _is_secret_key(name: str) -> bool:
    low = name.lower()
    return any(marker in low for marker in _SECRET_NAME_MARKERS)


def _child_env(*, environment, tmpdir: str, sock_path: str, token: str) -> dict[str, str]:
    # Only the host-provided environment can cross this seam. The process-wide
    # environment is not consulted, even for non-secret-looking variables.
    env = {name: value for name, value in environment.items() if not _is_secret_key(name)}
    env["PYTHONPATH"] = tmpdir
    env["OPENAGENT_PTC_SOCKET"] = sock_path
    env["OPENAGENT_PTC_TOKEN"] = token
    return env


async def _write_response(writer: asyncio.StreamWriter, obj: dict[str, Any]) -> None:
    writer.write((json.dumps(obj, default=str) + "\n").encode("utf-8"))
    await writer.drain()


def _make_rpc_handler(
    *,
    pool: Any,
    token: str,
    dry_run: bool,
    allowed_tools: Any,
    max_tool_calls: int,
    state: dict[str, int],
):
    """Build the per-connection coroutine served by ``start_unix_server``.

    Requests are newline-delimited JSON ``{"token","tool_ref","args"}``;
    responses are ``{"ok":true,"result":...}`` or ``{"ok":false,"error":...}``.
    One connection may carry several requests (the bridge opens a fresh one per
    call, but the loop tolerates either). All handler coroutines share ``state``
    on the single gateway loop, so ``state["calls"] += 1`` needs no lock.
    """
    dispatch = _make_dispatch(pool=pool, token=token, dry_run=dry_run,
                              allowed_tools=allowed_tools, max_tool_calls=max_tool_calls, state=state)

    async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                try:
                    line = await reader.readline()
                except (asyncio.LimitOverrunError, ValueError):
                    await _write_response(writer, {"ok": False, "error": "request too large"})
                    break
                if not line:
                    break
                if len(line) > _MAX_REQUEST_LINE:
                    await _write_response(writer, {"ok": False, "error": "request too large"})
                    break
                try:
                    req = json.loads(line)
                except Exception as exc:  # noqa: BLE001
                    await _write_response(writer, {"ok": False, "error": f"bad request: {exc}"})
                    continue
                await _write_response(writer, await dispatch(req))
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            try:
                writer.close()
            except Exception:  # noqa: BLE001
                pass

    return handler


async def start_rpc_server(
    *,
    pool: Any,
    sock_path: str,
    token: str,
    dry_run: bool = False,
    allowed_tools: Any = None,
    max_tool_calls: int = 50,
) -> tuple[asyncio.AbstractServer, dict[str, int]]:
    """Start the UDS RPC server on the running loop; return ``(server, state)``.

    ``state["calls"]`` is the live tool-call counter. Factored out of
    :func:`run_python_impl` so the RPC surface can be tested against a raw
    socket without spawning a child.
    """
    state: dict[str, int] = {"calls": 0}
    handler = _make_rpc_handler(
        pool=pool,
        token=token,
        dry_run=dry_run,
        allowed_tools=allowed_tools,
        max_tool_calls=max_tool_calls,
        state=state,
    )
    server = await asyncio.start_unix_server(handler, path=sock_path)
    try:
        os.chmod(sock_path, 0o600)
    except OSError:
        pass
    return server, state


def _refuse(reason: str, *, t0: float) -> dict[str, Any]:
    """A fail-closed result — nothing ran on the host."""
    return {
        "status": "refused",
        "output": reason,
        "tool_calls_made": 0,
        "duration_s": round(time.monotonic() - t0, 3),
    }


async def run_python_impl(
    code: str,
    *,
    pool: Any,
    settings: Any,
    dry_run: bool,
) -> dict[str, Any]:
    """Core of the ``run_python`` tool. Always returns a dict (never raises for
    an expected condition), so the model gets a clean result either way.

    ``settings`` is a :class:`openagent_core.core.config.PtcSettings`. ``pool`` is the live
    ``MCPPool``. ``dry_run`` is ``is_dry_run()`` captured at the tool entry.
    """
    t0 = time.monotonic()
    if not code or not code.strip():
        return _refuse("run_python: code must be a non-empty string", t0=t0)

    runtime, context = current_runtime(), current_execution_context()
    if runtime is None or context is None:
        return _refuse("PTC requires an authenticated runtime execution", t0=t0)
    from openagent_core.code_execution import CodeExecutor
    resolver = getattr(runtime, "service", None)
    executor = (resolver(CodeExecutor) if callable(resolver)
                else getattr(getattr(runtime, "services", None), "code_executor", None))
    if executor is None:
        return _refuse("The host has not configured a code executor", t0=t0)
    if getattr(settings, "require_sandbox", True) and executor.isolated is not True:
        return _refuse("PTC requires an isolated executor supplied by the host", t0=t0)
    if executor.bridge_transport not in {"unix", "files"}:
        return _refuse("The configured executor has no supported RPC transport", t0=t0)
    try:
        await executor.prepare(context)
    except Exception as exc:
        return _refuse(f"The configured code executor is unavailable ({type(exc).__name__}: {exc})", t0=t0)
    if executor.bridge_transport == "files":
        return await _run_files(code, pool=pool, settings=settings, dry_run=dry_run,
                                t0=t0, executor=executor, context=context)
    return await _run_local(code, pool=pool, settings=settings, dry_run=dry_run,
                            t0=t0, executor=executor, context=context)


async def _run_local(
    code: str,
    *,
    pool: Any,
    settings: Any,
    dry_run: bool,
    t0: float,
    executor: Any,
    context: Any,
) -> dict[str, Any]:
    from openagent_core.mcp.servers.ptc.prelude import write_prelude

    tmpdir = tempfile.mkdtemp(prefix="oa-ptc-")
    sock_path = os.path.join(tmpdir, "rpc.sock")
    token = secrets.token_hex(16)
    server: asyncio.AbstractServer | None = None
    try:
        server, state = await start_rpc_server(
            pool=pool,
            sock_path=sock_path,
            token=token,
            dry_run=dry_run,
            allowed_tools=getattr(settings, "allowed_tools", None),
            max_tool_calls=int(getattr(settings, "max_tool_calls", 50)),
        )
        script_path = write_prelude(tmpdir, code)
        command = f"{shlex.quote(executor.python_executable)} {shlex.quote(script_path)}"
        result = await executor.run(
            command=command, cwd=tmpdir,
            env=_child_env(environment=executor.environment, tmpdir=tmpdir, sock_path=sock_path, token=token),
            timeout_seconds=float(getattr(settings, "timeout_s", 120)), context=context,
        )
        calls = state["calls"]
        ok = (result.exit_code == 0) and not result.timed_out
        out: dict[str, Any] = {
            "status": "ok" if ok else "error",
            "output": cap_tool_output(result.stdout),
            "tool_calls_made": calls,
            "duration_s": round(time.monotonic() - t0, 3),
            "exit_code": result.exit_code,
            "timed_out": result.timed_out,
        }
        # stderr is diagnostic, not the "output" the model asked for — attach it
        # only when the run failed, so a green run stays clean.
        if not ok and result.stderr:
            out["stderr"] = cap_tool_output(result.stderr)
        elog(
            "ptc.run",
            status=out["status"],
            tool_calls=calls,
            exit_code=result.exit_code,
            timed_out=result.timed_out,
            duration_ms=result.duration_ms,
        )
        return out
    finally:
        if server is not None:
            server.close()
            try:
                await server.wait_closed()
            except Exception:  # noqa: BLE001
                pass
        shutil.rmtree(tmpdir, ignore_errors=True)


# File-based RPC for a host-provisioned isolated environment. Core owns only
# the bridge protocol; the executor owns filesystem access and process lifetime.
# Both transports dispatch through the same captured authorization context.

# How often the host poller re-scans the per-run dir for new request files.
_POLL_INTERVAL_S = 0.02


def _make_file_dispatch(
    *,
    pool: Any,
    token: str,
    dry_run: bool,
    allowed_tools: Any,
    max_tool_calls: int,
    state: dict[str, int],
):
    """Build the coroutine that services ONE file-transport request.

    Byte-for-byte the same policy as the UDS ``_dispatch`` in
    :func:`_make_rpc_handler` (token check → optional ``allowed_tools``
    intersection → ``max_tool_calls`` cap → ``_call_scoped_tool_impl`` inside a
    re-applied ``dry_run_scope``). Kept as a separate function so the LOCAL UDS
    path stays untouched.
    """
    return _make_dispatch(pool=pool, token=token, dry_run=dry_run,
                          allowed_tools=allowed_tools, max_tool_calls=max_tool_calls, state=state)


def _make_dispatch(*, pool, token, dry_run, allowed_tools, max_tool_calls, state):
    runtime, context, run_id = current_runtime(), current_execution_context(), current_run_id()
    origin, ingress = current_execution_origin(), current_ingress_identity()
    if runtime is None or context is None or run_id is None:
        raise PermissionError("PTC requires an authenticated runtime execution")
    allowed = frozenset(allowed_tools) if allowed_tools is not None else None

    async def dispatch(req):
        if not isinstance(req, dict) or req.get("token") != token:
            return {"ok": False, "error": "unauthorized"}
        state["calls"] += 1
        if state["calls"] > max_tool_calls:
            return {"ok": False, "error": f"PTC max_tool_calls ({max_tool_calls}) exceeded"}
        try:
            reference = req.get("tool_ref")
            if not isinstance(reference, str) or not reference:
                raise ValueError("PTC requires the exact opaque tool_ref returned by discovery")
            with execution_scope(runtime, context, run_id), execution_origin_scope(origin), ingress_identity_scope(ingress), dry_run_scope(dry_run):
                descriptor = await runtime.capabilities.discover_reference(reference, context)
                if descriptor is None:
                    raise LookupError("Unknown or revoked tool reference")
                if allowed is not None and not ({reference, descriptor.name, descriptor.source_id + "/" + descriptor.name} & allowed):
                    raise PermissionError("Tool is outside ptc.allowed_tools")
                arguments = _decode_tool_args(req.get("args"))
                if missing := runtime.capabilities.missing_arguments(reference, arguments):
                    raise ValueError(f"{descriptor.name} did not run. Missing: {', '.join(missing)}. "
                                     f"Its arguments: {', '.join(descriptor.input_schema.get('properties') or missing)}")
                result = await _call_scoped_tool_impl(pool, reference, arguments)
            return {"ok": True, "result": result}
        except Exception as exc:
            return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}

    return dispatch


async def _poll_rundir(executor: Any, rundir: str, dispatch: Any) -> None:
    """Host poller: turn ``req_<seq>.json`` files into ``resp_<seq>.json`` replies.

    Runs as its own task for the lifetime of the child script. Reads/writes the
    per-run dir through the executor's filesystem methods, so it never needs
    host visibility into the container. Each request name is serviced exactly
    once (``seen``); a malformed request still gets a response so the child never
    blocks forever.
    """
    seen: set[str] = set()
    while True:
        try:
            names = await executor.files_listdir(rundir)
        except Exception:  # noqa: BLE001 — a transient exec hiccup must not kill the poller
            names = []
        for name in sorted(names):
            if name in seen or not (name.startswith("req_") and name.endswith(".json")):
                continue
            seen.add(name)
            raw = await executor.files_read(posixpath.join(rundir, name))
            if raw is None:
                seen.discard(name)  # not fully published yet — retry on the next scan
                continue
            seq = name[len("req_"):-len(".json")]
            try:
                if len(raw) > _MAX_REQUEST_LINE:
                    raise ValueError("request too large")
                req = json.loads(raw)
            except Exception as exc:  # noqa: BLE001
                resp: dict[str, Any] = {"ok": False, "error": f"bad request: {exc}"}
            else:
                resp = await dispatch(req)
            payload = json.dumps(resp, default=str).encode("utf-8")
            await executor.files_write(posixpath.join(rundir, f"resp_{seq}.json"), payload)
        await asyncio.sleep(_POLL_INTERVAL_S)


async def _run_files(
    code: str,
    *,
    pool: Any,
    settings: Any,
    dry_run: bool,
    t0: float,
    executor: Any,
    context: Any,
) -> dict[str, Any]:
    from openagent_core.mcp.servers.ptc.prelude import (
        _BRIDGE_FILENAME,
        _DOCKER_BRIDGE_MODULE,
        _SCRIPT_FILENAME,
        render_script,
    )

    token = secrets.token_hex(16)
    timeout_s = float(getattr(settings, "timeout_s", 120))
    rundir = posixpath.join(executor.workdir, f"oa-ptc-{token[:12]}")
    state: dict[str, int] = {"calls": 0}
    poller: asyncio.Task | None = None
    try:
        await executor.files_mkdir(rundir)
        await executor.files_write(
            posixpath.join(rundir, _BRIDGE_FILENAME),
            _DOCKER_BRIDGE_MODULE.encode("utf-8"),
        )
        await executor.files_write(
            posixpath.join(rundir, _SCRIPT_FILENAME),
            render_script(code).encode("utf-8"),
        )

        dispatch = _make_file_dispatch(
            pool=pool,
            token=token,
            dry_run=dry_run,
            allowed_tools=getattr(settings, "allowed_tools", None),
            max_tool_calls=int(getattr(settings, "max_tool_calls", 50)),
            state=state,
        )
        poller = asyncio.create_task(_poll_rundir(executor, rundir, dispatch))

        script_in_container = posixpath.join(rundir, _SCRIPT_FILENAME)
        command = f"{shlex.quote(executor.python_executable)} {shlex.quote(script_in_container)}"
        result = await executor.run(command=command, cwd=None, env={
            "OPENAGENT_PTC_RUNDIR": rundir, "OPENAGENT_PTC_TOKEN": token,
            "OPENAGENT_PTC_CALL_TIMEOUT": str(int(timeout_s)),
        }, timeout_seconds=timeout_s, context=context)
        calls = state["calls"]
        ok = (result.exit_code == 0) and not result.timed_out
        out: dict[str, Any] = {
            "status": "ok" if ok else "error",
            "output": cap_tool_output(result.stdout),
            "tool_calls_made": calls,
            "duration_s": round(time.monotonic() - t0, 3),
            "exit_code": result.exit_code,
            "timed_out": result.timed_out,
        }
        if not ok and result.stderr:
            out["stderr"] = cap_tool_output(result.stderr)
        elog(
            "ptc.run",
            transport="files",
            status=out["status"],
            tool_calls=calls,
            exit_code=result.exit_code,
            timed_out=result.timed_out,
            duration_ms=result.duration_ms,
        )
        return out
    finally:
        if poller is not None:
            poller.cancel()
            await asyncio.gather(poller, return_exceptions=True)
        try:
            await executor.files_rmtree(rundir)
        except Exception:  # noqa: BLE001 — per-run cleanup is best-effort
            pass
