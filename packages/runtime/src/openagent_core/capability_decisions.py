"""A live capability can ask its authenticated host for one explicit decision."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
import re
import secrets
from typing import Literal, Protocol
from unicodedata import category

from .contracts import PrincipalRef, ResourceRef


_LINK = re.compile(r"//|\bwww\.|\b[a-z][a-z0-9+.-]*:\S", re.IGNORECASE)
_MAX_DECISION_OPTIONS = 6


def _check_display_text(value: str, limit: int, *, multiline: bool = False) -> None:
    if (type(value) is not str or not value.strip() or _LINK.search(value)
            or any(category(ch).startswith("C") and (not multiline or ch != "\n") for ch in value)
            or len(value.encode("utf-8")) > limit):
        raise ValueError("Invalid capability decision display text")


@dataclass(frozen=True, slots=True)
class CapabilityDecisionOption:
    label: str
    allows: bool

    def __post_init__(self) -> None:
        _check_display_text(self.label, 256)
        if type(self.allows) is not bool:
            raise ValueError("A capability decision option must declare whether it allows the operation")


@dataclass(frozen=True, slots=True)
class CapabilityDecisionPrompt:
    message: str
    question: str
    options: tuple[CapabilityDecisionOption, ...]
    expires_at: datetime

    def __post_init__(self) -> None:
        _check_display_text(self.message, 4096, multiline=True)
        _check_display_text(self.question, 512)
        if (type(self.options) is not tuple or not 1 <= len(self.options) <= _MAX_DECISION_OPTIONS
                or any(type(option) is not CapabilityDecisionOption for option in self.options)
                or len({option.label for option in self.options}) != len(self.options)):
            raise ValueError("Invalid capability decision options")
        if type(self.expires_at) is not datetime or self.expires_at.utcoffset() is None:
            raise ValueError("A capability decision prompt requires an absolute expiration")

    def validate_decision(self, decision: CapabilityDecision) -> None:
        if type(decision) is not CapabilityDecision:
            raise ValueError("Invalid capability decision")
        index = decision.option_index
        if decision.action == "accept" and (index is None or index >= len(self.options)
                                             or not self.options[index].allows):
            raise ValueError("Acceptance requires an allowing option in this prompt")


@dataclass(frozen=True, slots=True)
class CapabilityDecisionRequest:
    request_id: str
    recipient: PrincipalRef
    session_id: str
    run_id: str
    call_id: str
    source_id: str
    tool_name: str
    prompt: CapabilityDecisionPrompt

    @property
    def tool_resource(self) -> ResourceRef:
        return ResourceRef("tool", self.recipient.tenant_id, self.source_id + "/" + self.tool_name)


@dataclass(frozen=True, slots=True)
class CapabilityDecision:
    action: Literal["accept", "decline", "cancel"]
    option_index: int | None = None

    def __post_init__(self) -> None:
        if type(self.action) is not str or self.action not in ("accept", "decline", "cancel"):
            raise ValueError("Unknown capability decision action")
        if self.action == "accept":
            if type(self.option_index) is not int or self.option_index < 0:
                raise ValueError("Acceptance requires an explicit option index")
        elif self.option_index is not None:
            raise ValueError("Decline and cancel do not select an option")


@dataclass(frozen=True, slots=True)
class CapabilityDecisionResponse:
    request_id: str
    respondent: PrincipalRef
    decision: CapabilityDecision


class CapabilityDecisionHost(Protocol):
    async def wait_for_decision(self, request: CapabilityDecisionRequest) -> CapabilityDecisionResponse:
        """Privately present the prompt and authenticate its recipient's explicit response.

        Derive the respondent from the authenticated host session and withdraw
        the prompt when this await is cancelled. Treat display strings as text.
        """
        ...


class _ToolDecisionOption(Protocol):
    @property
    def label(self) -> str: ...

    @property
    def allows(self) -> bool: ...


class _ToolDecisionPrompt(Protocol):
    @property
    def message(self) -> str: ...

    @property
    def question(self) -> str: ...

    @property
    def options(self) -> tuple[_ToolDecisionOption, ...]: ...

    @property
    def expires_at(self) -> datetime: ...


class CapabilityDecisionUnavailable(PermissionError):
    def __init__(self) -> None:
        super().__init__("The capability decision is unavailable")


@dataclass(slots=True)
class _DecisionInvocation:
    recipient: PrincipalRef
    session_id: str
    run_id: str
    call_id: str
    source_id: str
    tool_name: str
    get_host: Callable[[], CapabilityDecisionHost | None]
    reauthorize: Callable[[], Awaitable[None]]
    task: asyncio.Task
    used: bool = False
    active: tuple[CapabilityDecisionHost, CapabilityDecisionRequest] | None = None


_decision_invocation: ContextVar[_DecisionInvocation | None] = ContextVar("capability_decision_invocation", default=None)


async def authorize_live_capability_decision(request: CapabilityDecisionRequest, host: CapabilityDecisionHost) -> None:
    """Recheck this request while its bound host is waiting in the invocation task."""
    invocation = _decision_invocation.get()
    if (invocation is None or invocation.task is not asyncio.current_task() or invocation.active is None
            or invocation.active[0] is not host or invocation.active[1] is not request
            or invocation.get_host() is not host):
        raise CapabilityDecisionUnavailable()
    await invocation.reauthorize()
    if (invocation.get_host() is not host or invocation.task.cancelling()
            or request.prompt.expires_at <= datetime.now(timezone.utc)):
        raise CapabilityDecisionUnavailable()


def _claim_decision_invocation() -> _DecisionInvocation:
    invocation = _decision_invocation.get()
    if invocation is None or invocation.task is not asyncio.current_task() or invocation.used:
        raise CapabilityDecisionUnavailable()
    invocation.used = True
    return invocation


async def request_capability_decision(prompt: CapabilityDecisionPrompt) -> CapabilityDecision:
    """Wait inside the already-admitted tool invocation, at most once."""
    invocation = _claim_decision_invocation()
    if type(prompt) is not CapabilityDecisionPrompt:
        raise CapabilityDecisionUnavailable()
    return await _await_capability_decision(invocation, prompt)


async def request_tool_capability_decision(_context: object, prompt: _ToolDecisionPrompt) -> CapabilityDecision:
    """Adapt a tool source's display form within Core's admitted invocation.

    The context argument satisfies the callback signature. Core derives live
    authority and the recipient from the current admitted task.
    """
    invocation = _claim_decision_invocation()
    if invocation.task.cancelling():
        raise CapabilityDecisionUnavailable()
    try:
        options = prompt.options
        if type(options) is not tuple or not 1 <= len(options) <= _MAX_DECISION_OPTIONS:
            raise ValueError("Invalid capability decision options")
        typed_prompt = CapabilityDecisionPrompt(
            prompt.message,
            prompt.question,
            tuple(CapabilityDecisionOption(option.label, option.allows) for option in options),
            prompt.expires_at,
        )
    except Exception:
        raise CapabilityDecisionUnavailable() from None
    return await _await_capability_decision(invocation, typed_prompt)


async def _await_capability_decision(invocation: _DecisionInvocation, prompt: CapabilityDecisionPrompt) -> CapabilityDecision:
    def remaining_seconds() -> float:
        return (prompt.expires_at - datetime.now(timezone.utc)).total_seconds()

    host = invocation.get_host()
    if host is None or remaining_seconds() <= 0 or invocation.task.cancelling():
        raise CapabilityDecisionUnavailable()
    request = CapabilityDecisionRequest(secrets.token_urlsafe(24), invocation.recipient, invocation.session_id,
                                        invocation.run_id, invocation.call_id, invocation.source_id,
                                        invocation.tool_name, prompt)
    await invocation.reauthorize()
    remaining = remaining_seconds()
    if invocation.get_host() is not host or remaining <= 0 or invocation.task.cancelling():
        raise CapabilityDecisionUnavailable()
    invocation.active = (host, request)
    try:
        async with asyncio.timeout(remaining) as timeout:
            response = await host.wait_for_decision(request)
    except Exception:
        # Host transport details may include credentials or private diagnostics.
        raise CapabilityDecisionUnavailable() from None
    finally:
        invocation.active = None
    if (timeout.expired() or type(response) is not CapabilityDecisionResponse or type(response.request_id) is not str
            or response.request_id != request.request_id or type(response.respondent) is not PrincipalRef
            or response.respondent != request.recipient or type(response.decision) is not CapabilityDecision):
        raise CapabilityDecisionUnavailable()
    decision = response.decision
    try:
        prompt.validate_decision(decision)
    except ValueError:
        raise CapabilityDecisionUnavailable() from None
    await invocation.reauthorize()
    if invocation.get_host() is not host or remaining_seconds() <= 0 or invocation.task.cancelling():
        raise CapabilityDecisionUnavailable()
    return decision
