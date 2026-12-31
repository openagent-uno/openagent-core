"""Explicit product extensions; importing the engine never selects a product."""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Mapping, Sequence

if TYPE_CHECKING:
    from .contracts import ExecutionContext
    from .workroom.evidence import AutomaticRead
    from .learning.preferences import Observation
    from .learning.procedure_signals import Procedure
    from .learning.procedure_feedback import ProcedureOutcome
    from .session_goal import CheckResult, SessionGoal
    from .task_monitor import TaskMonitor
    from .task_delivery import DeliveryRoute
    from .verification import CheckReceipt, Delegation


@dataclass(frozen=True, slots=True)
class EngineExtensions:
    # A handler returns None when it does not own this operation. Handlers
    # run inside the same authorized execution scope as the domain module.
    event_handler: Callable[..., Awaitable[Any | None]] | None = None
    scheduled_handler: Callable[..., Awaitable[Mapping[str, Any] | None]] | None = None
    output_retainer: Callable[[str, int], str] | None = None
    content_validator: Callable[..., Awaitable[Mapping[str, Any] | None]] | None = None
    execution_profile_selector: Callable[..., Awaitable[bool]] | None = None
    preference_extractor: Callable[[ExecutionContext, str], Awaitable[Sequence[Observation]]] | None = None
    goal_checks: Mapping[str, Callable[[SessionGoal], Awaitable[CheckResult]]] | None = None
    task_monitors: Mapping[str, TaskMonitor] | None = None
    procedure_tools: Mapping[tuple[str, str], str] | None = None
    procedure_extractor: Callable[[ExecutionContext, str], Awaitable[Procedure | None]] | None = None
    # Only independently attested method results count as evidence.
    procedure_outcome: Callable[[ExecutionContext, str, Procedure], Awaitable[ProcedureOutcome | None]] | None = None
    procedure_facts: Callable[[ExecutionContext, str], Awaitable[Mapping[str, bool]]] | None = None
    # Resolve an opaque handle only under a live read grant. Return None if revoked.
    procedure_document: Callable[[ExecutionContext, str], Awaitable[str | None]] | None = None
    delegation_receipts: Callable[[Delegation], Awaitable[tuple[CheckReceipt, ...]]] | None = None
    task_deliveries: Mapping[str, tuple[DeliveryRoute, ...]] | None = None
    # For explicit teaching and corrections, acknowledge the stored plan without executing it.
    acknowledge_procedure_edits: bool = False
    # Requires an authorized personal storage surface and private users.
    personal_workroom: bool = False
    team_reads: Mapping[str, AutomaticRead] | None = None
