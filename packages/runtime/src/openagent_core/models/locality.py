"""Where a model may run: an agent's locality policy.

A catalog row declares ``metadata.locality: "local"`` when its inference
stays inside the deployment's own perimeter (a model served on the host's
own hardware, for example). Nothing is inferred from a ``base_url``: a
private address may be a proxy to a cloud vendor.

The policy, ``routing.locality``, has three modes:

``any`` (default)
    No restriction. Behaviour is unchanged.
``local_only``
    The roster and every fallback chain keep only local rows. When no local
    model can answer, the turn fails with the provider's error instead of
    reaching any other model.
``prefer_local``
    Local rows, plus the reserves the operator names explicitly in
    ``reserves`` (runtime ids). Nothing else is ever used as a fallback, even
    when it declares ``fallback_priority``.

Independently of the mode, a failure whose outcome is unknown (the upstream
accepted the request and did not finish it, error code
``request_outcome_unknown``) is never replayed on another model: the same work
may already be running, and repeating it elsewhere could duplicate effects or
send its data where it was not meant to go.
"""
from __future__ import annotations

from copy import copy
from typing import Any, Iterable

from openagent_core.configuration import runtime_environment
from openagent_core.core.logging import elog

MODES = ("any", "local_only", "prefer_local")
OUTCOME_UNKNOWN = "request_outcome_unknown"


def _ref(value: Any) -> str:
    if isinstance(value, str):
        return value.strip()
    return str(getattr(value, "id", None) or getattr(value, "runtime_id", None) or "").strip()


def _bare(ref: str) -> str:
    return ref.split(":", 1)[-1]


def is_local_entry(entry: Any) -> bool:
    metadata = getattr(entry, "metadata", None)
    return isinstance(metadata, dict) and metadata.get("locality") == "local"


def outcome_unknown(error: BaseException) -> bool:
    return getattr(error, "code", None) == OUTCOME_UNKNOWN


def policy_from_environment() -> "LocalityPolicy":
    """The host's choice for this runtime: ``OPENAGENT_LOCALITY`` (any,
    local_only, prefer_local) and ``OPENAGENT_LOCALITY_RESERVES`` (comma
    separated runtime ids). Unset means ``any``."""
    environment = runtime_environment()
    mode = str(environment.get("OPENAGENT_LOCALITY") or "").strip()
    if not mode:
        return LocalityPolicy()
    reserves = [item for item in str(environment.get("OPENAGENT_LOCALITY_RESERVES") or "").split(",") if item.strip()]
    return LocalityPolicy({"mode": mode, "reserves": reserves})


class LocalityPolicy:
    def __init__(self, raw: Any = None) -> None:
        cfg = raw if isinstance(raw, dict) else ({"mode": raw} if isinstance(raw, str) else {})
        mode = str(cfg.get("mode") or "any").strip()
        if mode not in MODES:
            elog("router.locality_invalid", level="warning", mode=mode)
            # An unknown mode must not silently widen where data may go.
            mode = "local_only"
        self.mode = mode
        self.reserves = tuple(dict.fromkeys(
            str(item).strip() for item in (cfg.get("reserves") or []) if str(item).strip()
        )) if mode == "prefer_local" else ()

    @property
    def active(self) -> bool:
        return self.mode != "any"

    def _reserve(self, ref: str) -> bool:
        return ref in self.reserves or _bare(ref) in {_bare(item) for item in self.reserves}

    def local_refs(self, entries: Iterable[Any]) -> set[str]:
        refs: set[str] = set()
        for entry in entries:
            if is_local_entry(entry):
                runtime_id = str(getattr(entry, "runtime_id", "") or "")
                refs.update({runtime_id, _bare(runtime_id)})
        refs.discard("")
        return refs

    def allows(self, ref: Any, local_refs: set[str]) -> bool:
        value = _ref(ref)
        if not self.active:
            return True
        if value in local_refs or _bare(value) in local_refs:
            return True
        return self.mode == "prefer_local" and self._reserve(value)

    def filter_catalog(self, entries: list) -> list:
        if not self.active or not entries:
            return entries
        local = self.local_refs(entries)
        return [entry for entry in entries if self.allows(getattr(entry, "runtime_id", ""), local)]

    def filter_fallback_config(self, config: Any, entries: Iterable[Any]) -> Any:
        """A copy of ``config`` whose chains keep only allowed models."""
        if not self.active or config is None:
            return config
        local = self.local_refs(entries)
        filtered = copy(config)
        for attr in ("on_error", "on_rate_limit", "on_context_overflow"):
            chain = list(getattr(config, attr, None) or [])
            kept = [item for item in chain if self.allows(item, local)]
            if len(kept) != len(chain):
                elog("router.locality_fallback_filtered", mode=self.mode, chain=attr,
                     removed=[_ref(item) for item in chain if item not in kept])
            setattr(filtered, attr, kept)
        return filtered
