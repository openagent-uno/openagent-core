"""Presentation and availability of the built-in desktop and browser sources."""
from __future__ import annotations

import json
import sys
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Iterable

if TYPE_CHECKING:
    from .capabilities import ToolDefinition

COMPUTER_SOURCES = frozenset({"agent-in-chrome", "computer-control"})
# The cross-platform sidecar publishes one portable manifest. Its native
# macOS-only entry points must not be offered as runnable on other systems.
_MAC_ONLY = frozenset({
    "computer_observe", "computer_act", "computer_accessibility_snapshot",
    "computer_accessibility_action", "computer_list_apps", "computer_launch_app",
    "computer_app_policy", "computer_window_input", "computer_select_text",
    "computer_perform_action", "computer_paste", "computer_audio_start", "computer_audio_stop",
})


def computer_target(source: str, *, device_platform: str | None = None) -> dict[str, str] | None:
    if source not in COMPUTER_SOURCES:
        return None
    local = device_platform is None
    value = sys.platform if local else device_platform
    platform = {"darwin": "macos", "macos": "macos", "win32": "windows",
                "windows": "windows", "linux": "linux"}.get(value, "unknown")
    return {"source": source, "kind": "host" if local else "client", "platform": platform}


def computer_tool_available(target: dict[str, str] | None, name: str) -> bool:
    if not target or target["source"] != "computer-control" or target["platform"] not in {"linux", "windows"}:
        return True
    return name.removeprefix("computer_control_") not in _MAC_ONLY


def target_metadata(metadata: Any, target: dict[str, str] | None) -> dict:
    # Never infer the execution destination from a remote MCP description.
    result = dict(metadata or {})
    result.pop("openagent/target", None)
    if target:
        result["openagent/target"] = dict(target)
    return result


def computer_tool_definitions(
    target: dict[str, str] | None, definitions: Iterable[ToolDefinition],
) -> tuple[ToolDefinition, ...]:
    """Filter a trusted adapter's inventory and describe its real execution target."""
    if target is None:
        return tuple(definitions)
    return tuple(
        replace(definition, metadata=target_metadata(definition.metadata, target))
        for definition in definitions if computer_tool_available(target, definition.name)
    )


def _payload(reply: Any, *, include_errors: bool = False) -> dict:
    """Extract only the small native receipt. Never decode images or retain page text."""
    if callable(getattr(reply, "model_dump", None)):
        try:
            reply = reply.model_dump(by_alias=True)
        except Exception:
            return {}
    if not isinstance(reply, dict):
        return {}
    if not include_errors and (reply.get("isError") or reply.get("is_error")):
        return {}
    if isinstance(reply.get("structuredContent"), dict):
        return reply["structuredContent"]
    content = reply.get("content")
    for block in content if isinstance(content, (list, tuple)) else ():
        if not isinstance(block, dict) or block.get("type") != "text":
            continue
        text = block.get("text")
        if not isinstance(text, str) or len(text) > 256_000:
            continue
        try:
            value = json.loads(text)
        except (ValueError, RecursionError):
            continue
        if isinstance(value, dict):
            return value
    return reply


class DesktopEvidence:
    """Short-lived target checks for the model. Never grants permission to use a tool."""

    def __init__(self) -> None:
        self.windows: dict[int, dict[tuple, int]] = {}
        self.observed: set[tuple] = set()
        self.pending = False

    def before(self, source, name, args, *, browser=False):
        if browser:
            if self.pending and not _browser_read(name, args):
                from .capabilities import CapabilityUnavailable
                raise CapabilityUnavailable("Desktop input is pending or unconfirmed. Verify the same target. Do not retry in another browser.")
            return
        from .capabilities import CapabilityUnavailable
        window, pid = args.get("window_id"), args.get("pid")
        window = window if type(window) is int else None
        known = self.windows.get(window, {})
        if known and (source not in known or (pid is not None and pid != known[source])):
            raise CapabilityUnavailable("Window belongs to a different target or process. List windows on the intended device again. Nothing sent.")
        if name == "computer_act":
            if (source, window) not in self.observed:
                raise CapabilityUnavailable("Observe this window successfully on the same target before computer_act. Nothing sent.")
        if self.pending and is_input(name, args):
            raise CapabilityUnavailable("Desktop input is pending or unconfirmed. Verify the same target. Do not retry or switch devices.")

    def dispatch(self, source, name, args):
        if name == "computer_observe" and type(args.get("window_id")) is int:
            self.observed.discard((source, args.get("window_id")))
        if is_input(name, args):
            self.pending = True

    def published(self, source, name, args, reply):
        if is_input(name, args):
            data = _payload(reply, include_errors=True)
            steps = data.get("steps")
            self.pending = data.get("code") == "outcome_unknown" or (
                isinstance(steps, list) and any(
                    isinstance(step, dict) and step.get("code") == "outcome_unknown" for step in steps
                )
            )
            return
        if name not in {"computer_list_windows", "computer_observe"}:
            return
        data = _payload(reply)
        if data.get("ok") is False:
            return
        rows = data.get("windows")
        if isinstance(rows, list):
            for wid, owners in list(self.windows.items()):
                owners.pop(source, None)
                if not owners:
                    del self.windows[wid]
                self.observed.discard((source, wid))
        else:
            rows = [data]
        for row in rows[:1024]:
            if not isinstance(row, dict):
                continue
            wid, pid = row.get("window_id"), row.get("pid")
            if type(wid) is not int or type(pid) is not int:
                continue
            if len(self.windows) >= 4096 and wid not in self.windows:
                continue
            if name == "computer_observe" and args.get("pid") not in (None, pid):
                continue
            self.windows.setdefault(wid, {})[source] = pid
            if (name == "computer_observe" and data.get("ok") is True and args.get("window_id") == wid
                    and not isinstance(data.get("windows"), list)):
                self.observed.add((source, wid))


def is_input(name: str, args: dict) -> bool:
    if name == "computer":
        return args.get("action") not in ("screenshot", "get_screenshot", "cursor_position", "get_cursor_position")
    return name in {"computer_act", "computer_accessibility_action", "computer_window_input", "computer_paste",
                    "computer_select_text", "computer_perform_action", "computer_launch_app"}


def _browser_read(name: str, args: dict) -> bool:
    if name == "tabs_context_mcp":
        return not args.get("createIfEmpty")
    if name == "computer":
        return not is_input(name, args)
    return name in {"find", "get_page_text", "read_page", "read_console_messages", "read_network_requests",
                    "list_extensions", "browser_capabilities", "browser_frames", "browser_locate"}
