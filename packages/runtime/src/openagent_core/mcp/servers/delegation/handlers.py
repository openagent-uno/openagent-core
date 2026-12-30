"""Delegation MCP — let any agent invoke another registered model.

Surfaces a single tool, ``delegate_task``, that takes a target model's
runtime id and a task and runs that model to completion, returning the
final assistant text.

This is the primitive that lets any agent delegate to another registered
model — an alternative to the inlined ``TeamRunner``'s
``delegate_task_to_member`` tool-call that works from any agent loop.
This server turns the MCP call into a real sub-agent run.

Vision §4 alignment: sub-agents share the parent's context — the same
session id, the same MCP pool, the same files attached to the turn.
The implementation defers as much as possible to the existing
``NativeProvider`` machinery so a delegated run looks identical to a
user-initiated one.

The handler runs in-process (same Python interpreter as the agent that
called it) so it has direct read access to the model catalog and the
live ``MCPPool``. There is no subprocess and no IPC.
"""

from __future__ import annotations

import contextvars
import logging
from typing import Any, Optional

from openagent_core.core.logging import elog
from openagent_core.core.tool_scope import current_tool_allowlist, normalize_family

logger = logging.getLogger(__name__)


# Set by the agent runtime before invoking the SDK loop so the in-process
# delegation handler can resolve "the current session" / "the current
# MCP pool" / "the model catalog" without those being passed as arguments
# the SDK would have to know about.
_session_id_var: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "openagent_delegation_session_id", default=None,
)
_pool_var: contextvars.ContextVar[Optional[Any]] = contextvars.ContextVar(
    "openagent_delegation_pool", default=None,
)
_db_var: contextvars.ContextVar[Optional[Any]] = contextvars.ContextVar(
    "openagent_delegation_db", default=None,
)
_dispatcher_var: contextvars.ContextVar[Optional[Any]] = contextvars.ContextVar(
    "openagent_delegation_dispatcher", default=None,
)
# The live Agent driving the parent turn. ``delegate_task`` runs the
# sub-agent through ``core.child_session.run_child_session`` (which needs the
# Agent's full system prompt + tool set + ``run``), so the parent binds
# itself here for the duration of the turn.
_agent_var: contextvars.ContextVar[Optional[Any]] = contextvars.ContextVar(
    "openagent_delegation_agent", default=None,
)
# The owner handle driving the parent turn (the authenticated human). Threaded
# so a delegation's child session is stamped with the RIGHT owner even on a
# session's very first turn — before the gateway's fire-and-forget owner stamp
# on the parent row has committed (the race that hid sub-agent rows from the
# sidebar). None for agent-self / automation runs; child_session falls back to
# parent-row inheritance then the deployment's primary owner.
_owner_handle_var: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "openagent_delegation_owner_handle", default=None,
)


def install_context(*, session_id, pool, db, dispatcher, agent=None, owner_handle=None):
    """Bind the per-run context that delegation handlers will read.

    Returns reset tokens; pass them back to :func:`reset_context`
    in the same order. The agent runtime wraps each turn in this binding
    so the in-process MCP handler sees the right session and Agent.
    """
    return (
        _session_id_var.set(session_id),
        _pool_var.set(pool),
        _db_var.set(db),
        _dispatcher_var.set(dispatcher),
        _agent_var.set(agent),
        _owner_handle_var.set(owner_handle),
    )


def reset_context(tokens) -> None:
    sid_tok, pool_tok, db_tok, disp_tok, agent_tok, owner_tok = tokens
    _session_id_var.reset(sid_tok)
    _pool_var.reset(pool_tok)
    _db_var.reset(db_tok)
    _dispatcher_var.reset(disp_tok)
    _agent_var.reset(agent_tok)
    _owner_handle_var.reset(owner_tok)


def current_parent_session_id() -> Optional[str]:
    """The chat session driving the current turn (the session whose stream a
    spawned child's card lives on). Set for the whole turn by the main agent's
    ``install_context``; ``None`` in a headless / autonomous run with no chat
    turn. Used by ``openagent_core.stream.card_link`` to target the in-flight card."""
    return _session_id_var.get()


def _resolve_parent_grant() -> Optional[frozenset[str]]:
    """The tool FAMILIES (MCP server names) the current run may use, normalised.

    This is the parent's effective grant that an ``allowed_tools`` request is
    intersected against, so a sub-agent can never be handed a family the parent
    itself lacks. It is the ambient allowlist when a restricted ancestor already
    narrowed the grant (monotonic narrowing down a chain), otherwise the live
    MCP pool's full server set. Returns ``None`` only when neither is resolvable
    (no pool bound and no ambient restriction), which the caller turns into an
    explicit error rather than silently running unrestricted.
    """
    ambient = current_tool_allowlist()
    if ambient is not None:
        return ambient
    pool = _pool_var.get()
    names = getattr(pool, "server_tool_names", None)
    if pool is None or not callable(names):
        return None
    return frozenset(normalize_family(s) for s in names().keys())


async def delegate_task(
    task: str,
    model_id: str | None = None,
    allowed_tools: list[str] | None = None,
) -> dict[str, Any]:
    """Run ``task`` as a sub-agent (its own child session) and return the answer.

    Args:
        task: the prompt to hand the sub-agent.
        model_id: OPTIONAL runtime id of a model registered in THIS agent's
            catalog, in ``"provider:model"`` form. Never invent one and never
            name a provider this agent is not configured for - an id that is
            not in the catalog is rejected. Pick a model when you want this
            part of the work handled by a specific
            one (its scope matches the task, or you want a second opinion from
            a different model). OMIT it to run the sub-agent on this session's
            default/router model — a fresh, independent child session that
            still decomposes work off your own transcript. Call
            ``list_delegatable_models`` first if you want to choose by scope.
        allowed_tools: OPTIONAL list of MCP tool-family / server names
            (e.g. ``["vault", "web"]``) to SCOPE the sub-agent to. OMIT it (the
            default) and the sub-agent gets the full toolset exactly as before.
            When provided, the sub-agent's runtime is built with only those
            families, intersected with what THIS run is allowed to use — a child
            can never be granted a tool family its parent lacks. An empty
            intersection is refused with a clear error (never a silent
            zero-tool sub-agent).

    Returns:
        A dict with ``status`` (``"ok"`` / ``"error"``), the delegated
        ``model_id`` (may be null when the default model was used), and either
        ``answer`` (final text) or ``error`` (failure message).
    """
    # Normalise an empty/whitespace model_id to None so callers that pass ""
    # get the default-model behaviour rather than a bogus-id error.
    model_id = (model_id or "").strip() or None
    parent_session_id = _session_id_var.get()
    db = _db_var.get()
    agent = _agent_var.get()
    owner_handle = _owner_handle_var.get()

    if agent is None or db is None:
        return {
            "status": "error",
            "model_id": model_id,
            "error": (
                "delegate_task called outside an agent turn. "
                "This tool can only be invoked while a parent agent is "
                "running — the runtime didn't install a delegation context."
            ),
        }

    # Opt-in tool scoping. Default (allowed_tools is None) → resolved_tools stays
    # None and NOTHING below changes: the child gets today's full toolset,
    # byte-identical. Only an explicit request resolves + intersects a grant.
    resolved_tools: Optional[list[str]] = None
    if allowed_tools is not None:
        grant = _resolve_parent_grant()
        if grant is None:
            return {
                "status": "error",
                "model_id": model_id,
                "error": (
                    "allowed_tools was requested but this run's tool grant "
                    "could not be resolved (no MCP pool is bound to the "
                    "delegation context). Retry without allowed_tools, or run "
                    "where a pool is installed."
                ),
            }
        requested = {normalize_family(t) for t in allowed_tools}
        intersected = requested & grant
        if not intersected:
            return {
                "status": "error",
                "model_id": model_id,
                "error": (
                    f"allowed_tools {sorted(requested)} does not intersect this "
                    f"run's tool grant {sorted(grant)}, so the sub-agent would "
                    f"have no tools. Choose families from the grant, or omit "
                    f"allowed_tools to give the sub-agent the full toolset."
                ),
            }
        resolved_tools = sorted(intersected)

    elog(
        "subagent.start",
        session_id=parent_session_id,
        delegated_to=model_id,
        task_preview=(task[:200] + "…") if len(task) > 200 else task,
    )

    # Run the sub-agent as a FULL child session: its own durable row, the
    # same two-layer framework+persona system prompt and full tool set as
    # the parent (vision §15 — the old ``run_delegated`` path passed
    # ``system=None`` and persisted nothing), linked back to the parent and
    # surfaced as a clickable card in the leader's transcript.
    from openagent_core.core.child_session import DelegationDepthExceeded, run_child_session

    try:
        result = await run_child_session(
            agent=agent,
            db=db,
            parent_session_id=parent_session_id,
            origin="delegation",
            origin_ref={"model_id": model_id},
            title=f"Sub-agent · {model_id}" if model_id else "Sub-agent",
            prompt=task,
            owner_client_id=owner_handle,
            model_id=model_id,
            allowed_tools=resolved_tools,
        )
    except DelegationDepthExceeded as e:
        # Structural limit, not a fault: hand the model a plain explanation it
        # can act on (do the work here) instead of an exception string that
        # reads like a crash and invites a retry. The retry is the thing we are
        # trying to stop — a runaway chain that re-delegates on every failure is
        # exactly the shape that used to saturate the pool. ``run_child_session``
        # already elog'd the lineage, so this stays quiet.
        return {
            "status": "error",
            "model_id": model_id,
            "error": str(e),
            "depth_limit_reached": True,
        }
    except Exception as e:  # noqa: BLE001
        elog(
            "subagent.error",
            session_id=parent_session_id,
            delegated_to=model_id,
            error=str(e),
            error_type=type(e).__name__,
        )
        return {
            "status": "error",
            "model_id": model_id,
            "error": f"{type(e).__name__}: {e}",
        }

    if result.failed:
        # The child ended without an answer. Saying "ok" with an empty text makes
        # the parent delegate the same work again or answer without it.
        elog(
            "subagent.failed",
            level="warning",
            session_id=parent_session_id,
            delegated_to=model_id,
            child_session_id=result.session_id,
            status=result.status,
        )
        return {
            "status": "error",
            "model_id": model_id,
            "error": result.error or "The sub-agent ended without an answer",
            **({"partial_answer": result.text} if result.text else {}),
            "child_session_id": result.session_id,
        }

    elog(
        "subagent.complete",
        session_id=parent_session_id,
        delegated_to=model_id,
        child_session_id=result.session_id,
        chars=len(result.text or ""),
    )
    from openagent_core.verification import delegated_evidence

    # ``child_session_id`` lets the app render the delegation tool call as a
    # card that deep-links into the sub-agent's full session (OpenCode-style).
    return {
        "status": "ok",
        "model_id": model_id,
        "answer": result.text,
        **await delegated_evidence(agent, result),
        "child_session_id": result.session_id,
    }


async def run_dream_mode() -> dict[str, Any]:
    """Run the full maintenance mission in a durable, authorized child session.

    This manual, awaited operation belongs to the current turn. A scheduled
    overnight firing obtains its own durable delegation from the host. The
    runtime's child/run events are authoritative for both history and status;
    invoking this tool never creates or rewrites a scheduled definition.
    """
    import uuid
    from openagent_core.runtime import current_runtime, current_execution_context, current_run_id
    from openagent_core.core.builtin_tasks import DREAM_MODE_TASK_NAME
    from openagent_core.core.child_session import mint_child_session_id, run_child_session
    from openagent_core.core.identity_context import agent_author
    from openagent_core.memory.vault.prompts import DREAM_MODE_PROMPT

    runtime, context = current_runtime(), current_execution_context()
    parent_run_id = current_run_id()
    parent_session_id = _session_id_var.get()
    db, agent = _db_var.get(), _agent_var.get()
    if (runtime is None or context is None or parent_run_id is None
            or parent_session_id != context.session_id or agent is None or db is None):
        return {"status": "error", "error": "Dream mode requires a live authorized agent turn"}

    origin_ref = {"task_id": DREAM_MODE_TASK_NAME, "run_id": uuid.uuid4().hex}
    child_sid = mint_child_session_id("scheduler", origin_ref)
    elog("dream.manual_start", session_id=parent_session_id, child_session_id=child_sid)
    try:
        result = await run_child_session(
            agent=agent, db=db, parent_session_id=parent_session_id,
            origin="scheduler", origin_ref=origin_ref, title="Dream mode",
            prompt=DREAM_MODE_PROMPT, owner_client_id=context.authority.key,
            author=agent_author("Dream mode", agent_name=getattr(agent, "name", None)),
            stream=True, session_id=child_sid, inherit_execution_origin=True,
        )
        children = await runtime.children(parent_run_id, context)
        child = next((row for row in children if row.session_id == result.session_id), None)
        if child is None or child.status != "success":
            return {"status": "error", "child_session_id": result.session_id,
                    "error": "Dream mode did not complete successfully"}
    except Exception as error:
        elog("dream.manual_error", level="error", session_id=parent_session_id,
             error=type(error).__name__)
        return {"status": "error", "error": "Dream mode could not complete"}

    elog("dream.manual_complete", session_id=parent_session_id,
         child_session_id=result.session_id, chars=len(result.text or ""))
    return {"status": "ok", "child_session_id": result.session_id,
            "child_run_id": child.run_id,
            "answer": "Dream mode completed in its own session; open its card to review the result."}


async def list_delegatable_models() -> dict[str, Any]:
    """Return the runtime ids of every model available for delegation.

    The caller (the leader agent) needs the names before it can pick
    one. Reads the catalog through the shared ``MemoryDB`` instance.
    """
    db = _db_var.get()
    if db is None:
        return {"status": "error", "models": [], "error": "no db context"}
    rows = await db.list_models_enriched(enabled_only=True, kind="llm")
    return {
        "status": "ok",
        "models": [
            {
                "runtime_id": r["runtime_id"],
                "display_name": r["display_name"],
                "framework": r["framework"],
            }
            for r in rows
        ],
    }
