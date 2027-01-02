"""Opt-in prefix checkpoints for a host's dedicated local chat engine."""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time

from openagent_core.configuration import getenv

_LOG = logging.getLogger(__name__)


async def prime_local_prefix(client, params):
    """Make a stable checkpoint before the engine sees the session tail.

    The real request stays intact. A warmup is an extra inference, so it
    requires an explicit endpoint and never runs on a review or a retry
    with tool results. The caller excludes account-bound model routes.
    """
    try:
        await _prime(client, params)
    except Exception as exc:
        _LOG.warning("Local prefix warmup failed (%s), continuing", type(exc).__name__)


async def _prime(client, params):
    endpoint = getenv("OPENAGENT_LOCAL_PREFIX_URL")
    if not endpoint or str(client.base_url).rstrip("/") != endpoint.rstrip("/"):
        return
    from openagent_core.core.review_run import current
    if current.get() is not None or params.get("extra_headers") or params.get("extra_body"):
        return
    messages = params.get("messages") or ()
    if len(messages) != 2 or [m.get("role") for m in messages] != ["system", "user"]:
        return
    system = messages[0].get("content")
    if not isinstance(system, str) or "\n\n<openagent-turn-context>" not in system:
        return
    from openagent_core.prompts import split_prompt
    prefix, _ = split_prompt(system)
    if len(prefix) < 4096:
        return
    request = dict(model=params["model"], max_tokens=1, stream=False, messages=[
        {"role": "system", "content": prefix.rstrip()}, {"role": "user", "content": "OK"},
    ])
    if params.get("tools"):
        request["tools"] = params["tools"]
    from openagent_core.runtime import current_runtime
    # Some hosts construct a new client per conversation. Remember only a
    # digest on the owning runtime. Record the attempt before yielding to
    # prevent concurrent first turns or an unavailable cache from flooding it.
    scope = current_runtime() or client
    key = hashlib.sha256(json.dumps([endpoint, request], ensure_ascii=False).encode()).digest()
    now = time.monotonic()
    previous, expires = getattr(scope, "_oa_prefix_attempt", (None, 0))
    if previous == key and now < expires:
        return
    scope._oa_prefix_attempt = key, now + 3600
    async with asyncio.timeout(30):
        response = await client.with_options(max_retries=0).chat.completions.create(**request)
    _LOG.info("Local prefix warmup input tokens=%s", getattr(response.usage, "prompt_tokens", None))


def local_review_params(client, params):
    """Opt in only for a dedicated compatible endpoint and a live memory child."""
    from openagent_core.core.review_run import current
    run = current.get()
    if not getattr(run, "memory_review", False) or run.closed:
        return params
    endpoint = getenv("OPENAGENT_LOCAL_REVIEW_NO_THINK_URL")
    if (not endpoint or str(client.base_url).rstrip("/") != endpoint.rstrip("/")
            or params.get("extra_headers") or params.get("extra_body")
            or params.get("reasoning_effort") is not None):
        return params
    return {**params, "extra_body": {"chat_template_kwargs": {"enable_thinking": False}}}
