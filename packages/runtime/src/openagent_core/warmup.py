"""Pay the first turn's one-time costs before anyone is waiting.

The first model call of a process imports the session store, the runtime agent
and the provider client. The first context measurement loads a tokenizer, which
is read from the network when its cache is empty. Together they add seconds to
the first answer of a process and to the measurement after it.

A host that serves chats calls :func:`warm_first_turn` once it has started.
Importing this package or constructing an Agent never does. Every step is
best-effort: a step that fails leaves the first turn to pay for it as before.
"""
from __future__ import annotations

import asyncio
import sys
import time
from importlib import import_module as _import
from typing import Any, Iterable

# What the first turn of a process imports on the event loop.
FIRST_TURN_MODULES = (
    "openagent_core.core._runner.agent",
    "openagent_core.memory.store.sqlite",
    "openagent_core.core.compaction",
    "openagent_core.core.context_report",
    # The OpenAI-compatible driver that self-hosted servers, subscriptions and
    # most hosted providers share.
    "openagent_core.models.providers.openai",
)

# Client libraries that load their request tree on first use. Only a library
# that is already imported is completed, so nothing is loaded for a provider
# the host does not use.
LAZY_CLIENT_TREES = {"openai": "openai.resources", "anthropic": "anthropic.resources"}


def _load_tokenizers(agent: Any, models: tuple[str, ...]) -> None:
    from openagent_core.core._runner.utils.tokens import _select_tokenizer
    from openagent_core.core.context_report import _resolve_runtime_id
    from openagent_core.models.catalog import model_id_from_runtime

    wanted = []
    if agent is not None:
        try:
            wanted.append(_resolve_runtime_id(agent, [], None))
        except Exception:  # noqa: BLE001 - the default tokenizer is still worth loading
            pass
    for runtime_id in (*wanted, *models):
        _select_tokenizer(model_id_from_runtime(runtime_id) or runtime_id)
    if not wanted and not models:
        _select_tokenizer("gpt-4o")


async def warm_first_turn(
    agent: Any = None, *, modules: Iterable[str] = (), models: Iterable[str] = (),
) -> dict[str, float]:
    """Import what the first turn imports and load its tokenizer.

    Work runs on worker threads, one step at a time, so the host keeps serving
    meanwhile. Returns the seconds each completed step took; a failed step is
    left out. ``modules`` names further modules the host's first turn needs.

    Before any turn the agent has picked no model, so the tokenizer loaded is
    the one of its default. Most models share it. ``models`` names the model
    ids of a host whose chats use another one, such as a Llama 3 or Command R
    model.
    """
    from openagent_core.core.logging import elog

    seconds: dict[str, float] = {}

    async def step(name: str, operation: Any, *args: Any) -> None:
        started = time.monotonic()
        try:
            await asyncio.to_thread(operation, *args)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the first turn pays for it instead
            elog("warmup.step_error", level="debug", step=name, error=type(exc).__name__)
            return
        seconds[name] = round(time.monotonic() - started, 3)

    for name in (*FIRST_TURN_MODULES, *modules):
        await step(name, _import, name)
    for library, tree in LAZY_CLIENT_TREES.items():
        if library in sys.modules:
            await step(tree, _import, tree)
    await step("tokenizer", _load_tokenizers, agent, tuple(models))
    elog("warmup.first_turn.done", steps=len(seconds), seconds=round(sum(seconds.values()), 3))
    return seconds


__all__ = ["FIRST_TURN_MODULES", "LAZY_CLIENT_TREES", "warm_first_turn"]
