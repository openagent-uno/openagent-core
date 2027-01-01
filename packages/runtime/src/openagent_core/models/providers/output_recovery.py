"""One bounded output-recovery policy for all four tool loops."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager

from openagent_core.core.public_errors import PUBLIC_MESSAGES, RunTurnError
from openagent_core.models.final_answer import ANSWER_FROM_RESULTS, incomplete_after_tools
from openagent_core.models.output_limits import has_explicit_limit, model_for_attempt, remaining_output, request_limit
from openagent_core.models.providers import truncation
from openagent_core.models.providers.message import Message
from openagent_core.tool_scope import capability_scope


_CONTINUE = (
    "Your last response stopped at the output limit. Continue exactly where it ended, "
    "including any necessary leading space. Return only the missing suffix, in the same "
    "language and format. Finish concisely. Do not repeat previous text or actions."
)
_FINISH = (
    "The response reached its output limit before any answer was visible. "
    "Give a concise complete answer now. Do not request or repeat any actions."
)


def _suffix(prefix: str, text: str) -> str:
    """Remove a full restart or a substantial, exact overlap at the join."""
    if text.startswith(prefix):
        return text[len(prefix):]
    for size in range(min(len(prefix), len(text), 1024), 11, -1):
        if prefix.endswith(text[:size]):
            return text[size:]
    return text


class OutputRecovery:
    """A state belongs to one response, never to the shared provider instance."""

    def __init__(self, model):
        self.model = model
        self.attempt = 0
        self.prefix = ""
        self.reminder = None
        self.usage = None
        self.input = self.output = 0
        self.last_input = self.last_output = 0
        self.guard = getattr(model, "_openagent_budget_guard", None)

    @property
    def continuing(self):
        return self.reminder is not None

    async def async_model(self, messages, tools):
        if self.attempt:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise asyncio.CancelledError
            refresh = getattr(self.guard, "ensure_fresh", None)
            if refresh is not None:
                await refresh()
        return self.request_model(messages, tools)

    def request_model(self, messages, tools):
        if self.continuing and self._implicit_actions():
            raise self.failure()
        guarded = self.guard is not None and getattr(self.guard, "has_output_rules", False)
        if not self.attempt and not guarded:
            return model_for_attempt(self.model)
        room = None
        if self.attempt:
            room = remaining_output(self.model, self.last_input, self.last_output)
            if room is not None:
                room -= 128  # synthetic instruction and message framing
                if room <= 0:
                    raise truncation.output_limit()
        prompt = self.last_input + self.last_output + 128
        if guarded and (not self.continuing or not self.last_input):
            prompt = max(prompt if self.attempt else 0, self.model.count_tokens(messages, tools))
        usage = (self.input, self.output, prompt)
        check = getattr(self.guard, "recovery_allowance", None)
        if check is not None:
            allowance = check(self.model._openagent_runtime_id, *usage)
            if allowance is not None:
                if allowance <= 0 or self.attempt and request_limit(self.model, self.attempt) is None:
                    raise RunTurnError(PUBLIC_MESSAGES["budget_exhausted"], code="budget_exhausted")
                room = min(room, allowance) if room is not None else allowance
        return model_for_attempt(self.model, self.attempt, max_tokens=room, usage=usage)

    def _implicit_actions(self):
        # Some SDKs inject provider-hosted actions even when passed an empty tool list.
        if "deep-research" in (self.model.id or ""):
            return True
        for key in ("vertexai_search", "parallel_search", "skills", "mcp_servers", "agent", "search", "grounding", "url_context",
                    "file_search_store_names", "code_execution"):
            if getattr(self.model, key, None):
                return True
        for key in ("request_params", "extra_body", "generation_config"):
            params = getattr(self.model, key, None)
            if isinstance(params, dict):
                for nested in (params, params.get("config"), params.get("extra_body")):
                    if isinstance(nested, dict) and (nested.get("tools") or nested.get("mcp_servers")):
                        return True
        return False

    @contextmanager
    def request(self, messages, tools, choice, response):
        """Keep continuations private and prevent dispatch even if a model ignores tool_choice."""
        if not self.continuing:
            yield dict(messages=messages, tools=tools, tool_choice=choice)
            return
        self.previous_executions = len(response.tool_executions or ())
        prompt = list(messages)
        if self.prefix:
            prompt.append(Message(role="assistant", content=self.prefix))
        prompt.append(Message(role="user", content=self.reminder))
        try:
            with capability_scope(()):
                yield dict(messages=prompt, tools=[], tool_choice="none")
        except (RunTurnError, PermissionError):
            raise
        except Exception as exc:
            # Never let an outer retry replay the original actions.
            raise self.failure() from exc

    def failure(self):
        return incomplete_after_tools() if self.reminder == ANSWER_FROM_RESULTS else truncation.output_limit()

    def join(self, message, response):
        """Return just the newly visible text and keep one complete message in history."""
        if len(response.tool_executions or ()) != self.previous_executions:
            raise self.failure()
        if message.output_cut and not message.output_limited:
            raise self.failure()
        if message.tool_calls or not isinstance(message.content, str) or not message.content.strip():
            if message.output_limited and not message.tool_calls and not message.content:
                return ""
            raise self.failure()
        suffix = _suffix(self.prefix, message.content)
        if not suffix.strip():
            raise self.failure()
        message.content = self.prefix + suffix
        return suffix

    def observe(self, message, *, after_tools=False, structured=False):
        """True means another model request, without publishing an incomplete final answer."""
        usage = message.metrics
        self.last_input = getattr(usage, "input_tokens", 0) or 0
        self.last_output = getattr(usage, "output_tokens", 0) or 0
        if usage is not None:
            self.usage = usage if self.usage is None else self.usage + usage
        self.input += self.last_input
        self.output += self.last_output
        if message.output_cut and message.output_limited is False:
            # Refusals, filters and exhausted context are not requests for more tokens.
            if self.continuing or message.tool_calls or not message.content:
                raise truncation.output_limit()
            return False
        if message.tool_calls:
            if message.output_cut and (self._implicit_actions() or has_explicit_limit(self.model)):
                raise truncation.output_limit()
            self.attempt = self.attempt + 1 if truncation.is_cut(message) else 0
            return False  # the normal batch guard refuses every cut tool
        media = any((message.audio_output, message.image_output, message.video_output, message.file_output))
        if message.output_limited:
            if (self.attempt + 1 >= truncation.MAX_CUT_ROUNDS or media or has_explicit_limit(self.model)
                    or (message.content and (structured or not isinstance(message.content, str)))):
                raise truncation.output_limit()
            self.prefix = message.content or self.prefix
            self.reminder = _CONTINUE if self.prefix else (ANSWER_FROM_RESULTS if after_tools else _FINISH)
        elif (after_tools and not self.continuing and not media
              and (not message.content or isinstance(message.content, str) and not message.content.strip())):
            self.reminder = ANSWER_FROM_RESULTS
        else:
            return False
        self.attempt += 1
        return True
