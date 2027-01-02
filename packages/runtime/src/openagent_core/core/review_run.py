"""One isolated review. Never write a second bill to the normal usage ledger."""
from __future__ import annotations

import asyncio
import contextvars
import json
from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any

from openagent_core.core import review_policy as policy

current: contextvars.ContextVar[ReviewRun | None] = contextvars.ContextVar("review_run", default=None)


class ReviewStopped(RuntimeError):
    """Stop before another model request when the review is no longer eligible."""


class ReviewRun:
    def __init__(self, model, config, window=None, *, max_requests=16, max_output_tokens=None, memory_review=False):
        self.model = model
        self.memory_review = memory_review
        # No request is sent past either bound. The output bound counts what
        # earlier requests wrote: it cannot cut the response in progress.
        self.max_requests = max_requests
        self.max_output_tokens = max_output_tokens
        self.context_compressor = SimpleNamespace(context_length=window)
        self._review_input_token_budget = policy._review_input_token_budget(config, self)
        self.messages = []
        self.limited = False
        self.closed = False
        self.requests = 0
        self.session_estimated_cost_usd = None
        for key in policy._USAGE_COUNTERS:
            setattr(self, "session_" + key, 0)

    @contextmanager
    def scope(self):
        token = current.set(self)
        marks = policy._background_review_read_paths.set(policy._BackgroundReviewReadMarks())
        try:
            yield
        finally:
            self.closed = True
            policy._background_review_read_paths.reset(marks)
            current.reset(token)

    def skill_result(self, result):
        if result.get("ok") is not True:
            return
        verb = {"create": "created", "update": "updated", "remove": "deleted",
                "archive": "updated", "restore": "updated"}.get(result.get("action"))
        if not verb:
            return
        key = str(len(self.messages))
        name = result["name"]
        call = {"id": key, "function": {"name": "skill_manage", "arguments": json.dumps({"name": name})}}
        self.messages.extend([
            {"role": "assistant", "tool_calls": [call]},
            {"role": "tool", "tool_call_id": key,
             "content": json.dumps({"success": True, "message": f"Skill '{name}' {verb}."})},
        ])

    def report(self):
        actions = policy.summarize_background_review_actions(self.messages, [])
        usage = policy._snapshot_review_usage(self)
        return {"result": policy._classify_review_result(actions), "applied": len(actions),
                **{k: usage[k] for k in (*policy._USAGE_COUNTERS, "estimated_cost_usd")}}


def before_request():
    run = current.get()
    if run is None:
        return
    if (run.closed or run.requests >= run.max_requests
            or (run.max_output_tokens is not None and run.session_output_tokens >= run.max_output_tokens)
            or policy._review_input_budget_exhausted(run)):
        run.closed = True
        run.limited = True
        raise ReviewStopped("Review limit reached")
    run.requests += 1


def observe_response(metrics: Any):
    run = current.get()
    if run is None:
        return
    run.session_api_calls += 1
    for key in policy._USAGE_COUNTERS:
        if key == "api_calls":
            continue
        value = getattr(metrics, key, None)
        if type(value) is int and value > 0:
            field = "session_" + key
            setattr(run, field, getattr(run, field) + value)


def observe_cost(cost):
    run = current.get()
    if run is not None and cost is not None:
        run.session_estimated_cost_usd = (run.session_estimated_cost_usd or 0) + cost


async def preempt(task):
    if not task or task.done():
        return
    task.cancel()
    await asyncio.wait({task}, timeout=2.0)
