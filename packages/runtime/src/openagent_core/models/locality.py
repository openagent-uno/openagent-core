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

Enforcement (contract version 1)
--------------------------------
Filtering the roster and the fallback chains is routing. The guarantee is
enforced where a request leaves the runtime: every model attempt
(``provider_admission``), every audio row (transcription and speech) and the
embedding endpoint. Under an active policy a request is sent only to

* a host-declared local endpoint (``OPENAGENT_LOCALITY_ENDPOINTS``, comma
  separated base URLs; a request's base URL must equal one or lie below it), or,
  when the host declared none, a row whose catalog metadata says
  ``locality: "local"``;
* with ``prefer_local``, a model whose runtime id is a named reserve.

Anything else fails with ``locality_refused`` (status 403, never retried)
before any byte is sent, including a session pinned to another model, a model
built from a bare string, and a model built before the policy changed.

A policy set by the host environment (``OPENAGENT_LOCALITY``) is locked for
the life of the process: configuration cannot widen or replace it.
``attestation()`` reports the policy in force, for the host to verify that
what it asked for is what the runtime applies.
"""
from __future__ import annotations

from copy import copy
import threading
from typing import Any, Iterable
from urllib.parse import urlsplit

from openagent_core.configuration import runtime_environment
from openagent_core.core.logging import elog

MODES = ("any", "local_only", "prefer_local")
OUTCOME_UNKNOWN = "request_outcome_unknown"
REFUSED = "locality_refused"
# Version of the enforcement contract described above. A host checks it
# before relying on a restrictive policy.
CONTRACT_VERSION = 1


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


# ── enforcement ──────────────────────────────────────────────────────────

_lock = threading.Lock()
_host: "LocalityPolicy | None" = None
_host_read = False
_host_endpoints: tuple[str, ...] = ()
_configured: "LocalityPolicy | None" = None


def _normalized_endpoint(url: Any) -> str | None:
    """scheme://host:port/path without a trailing slash, or None."""
    try:
        parts = urlsplit(str(url or "").strip())
        port = parts.port
    except ValueError:
        return None
    if parts.scheme not in ("http", "https") or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment:
        return None
    default = 443 if parts.scheme == "https" else 80
    return f"{parts.scheme}://{parts.hostname.lower()}:{port or default}{parts.path.rstrip('/')}"


def _read_host() -> None:
    global _host, _host_read, _host_endpoints
    if _host_read:
        return
    environment = runtime_environment()
    mode = str(environment.get("OPENAGENT_LOCALITY") or "").strip()
    _host = policy_from_environment() if mode else None
    endpoints = [_normalized_endpoint(item) for item in str(environment.get("OPENAGENT_LOCALITY_ENDPOINTS") or "").split(",") if item.strip()]
    if any(item is None for item in endpoints):
        # A declaration that cannot be read must not widen anything: no
        # endpoint counts as local.
        elog("router.locality_endpoints_invalid", level="warning")
        endpoints = ["invalid:"]
    _host_endpoints = tuple(item for item in endpoints if item)
    _host_read = True


def host_locked() -> bool:
    with _lock:
        _read_host()
        return _host is not None


def configure_policy(raw: Any) -> "LocalityPolicy":
    """Record the policy from configuration and return the one in force. A
    policy set by the host environment is never replaced."""
    global _configured
    with _lock:
        _read_host()
        if _host is not None:
            if raw is not None:
                elog("router.locality_config_ignored", level="warning", host_mode=_host.mode)
            return _host
        _configured = LocalityPolicy(raw)
        return _configured


def effective_policy() -> "LocalityPolicy":
    with _lock:
        _read_host()
        return _host or _configured or LocalityPolicy()


def local_endpoint(base_url: Any) -> bool:
    """Whether a base URL is a host-declared local endpoint."""
    with _lock:
        _read_host()
        endpoints = _host_endpoints
    value = _normalized_endpoint(base_url)
    return bool(value) and any(value == item or value.startswith(item + "/") for item in endpoints)


def _declared_endpoints() -> bool:
    with _lock:
        _read_host()
        return bool(_host_endpoints)


def stamp_model(model: Any, entry: Any) -> None:
    """Record, at build time, whether a model's catalog row is local and the
    endpoint it was built for."""
    try:
        model._openagent_catalog_local = bool(entry is not None and is_local_entry(entry))
        model._openagent_built_endpoint = _normalized_endpoint(getattr(model, "base_url", None))
    except Exception:  # A model that refuses attributes stays unstamped: refused.
        pass


def _model_is_local(model: Any) -> bool:
    endpoint = getattr(model, "base_url", None)
    if _declared_endpoints():
        return local_endpoint(endpoint)
    # Without host endpoints, the catalog declaration of the row the model
    # was built from, for the endpoint it was built for.
    return bool(getattr(model, "_openagent_catalog_local", False)) and (
        _normalized_endpoint(endpoint) == getattr(model, "_openagent_built_endpoint", None))


def _refusal(model_id: str | None, mode: str) -> Exception:
    from openagent_core.core.runtime_errors import ModelProviderError

    error = ModelProviderError(
        f"The locality policy ({mode}) does not allow this model's destination; nothing was sent.",
        status_code=403, model_name=str(model_id or ""), model_id=str(model_id or ""))
    error.code = REFUSED
    return error


def refusal(runtime_id: str | None) -> Exception:
    """The error for a model the policy in force does not allow."""
    return _refusal(runtime_id, effective_policy().mode)


def denies_entry(runtime_id: str | None, entries: Iterable[Any]) -> bool:
    """Whether the policy in force refuses an explicitly chosen model (a
    session pin or an override) that is configured in the catalog."""
    policy = effective_policy()
    if not policy.active or not runtime_id:
        return False
    return not policy.allows(runtime_id, policy.local_refs(entries))


def enforce_model(model: Any) -> None:
    """Refuse, before any byte is sent, a model attempt the policy does not
    allow. Called for every attempt, synchronous or not."""
    policy = effective_policy()
    if not policy.active:
        return
    runtime_id = str(getattr(model, "_openagent_runtime_id", None) or "")
    if _model_is_local(model):
        return
    if policy.mode == "prefer_local" and runtime_id and policy._reserve(runtime_id):
        return
    elog("router.locality_refused", level="warning", mode=policy.mode, model=runtime_id or str(getattr(model, "id", "")),
         reason="not_local" if runtime_id else "unidentified_model")
    raise _refusal(runtime_id or getattr(model, "id", None), policy.mode)


def allows_provider_row(row: dict) -> bool:
    """Whether a catalog row (audio, image or any typed route) may be used:
    its endpoint is local, or with prefer_local it is a named reserve."""
    policy = effective_policy()
    if not policy.active:
        return True
    metadata = row.get("metadata") if isinstance(row.get("metadata"), dict) else {}
    if _declared_endpoints():
        local = local_endpoint(row.get("base_url"))
    else:
        local = metadata.get("locality") == "local" and _normalized_endpoint(row.get("base_url")) is not None
    if local:
        return True
    reference = str(row.get("runtime_id") or f"{row.get('provider_name') or ''}:{row.get('model') or ''}")
    return policy.mode == "prefer_local" and policy._reserve(reference)


allows_audio_row = allows_provider_row


# Variables a runtime forwards to every subprocess that may send requests on
# its behalf (builtin MCP servers), so the policy holds there too.
ENVIRONMENT = ("OPENAGENT_LOCALITY", "OPENAGENT_LOCALITY_RESERVES", "OPENAGENT_LOCALITY_ENDPOINTS")


def allows_endpoint(base_url: Any) -> bool:
    """Whether a request without a catalog row (embeddings) may go to base_url."""
    policy = effective_policy()
    return not policy.active or local_endpoint(base_url)


def attestation() -> dict:
    """The policy this process enforces, for its host to verify."""
    with _lock:
        _read_host()
        policy = _host or _configured or LocalityPolicy()
        source = "environment" if _host is not None else "configuration" if _configured is not None else "default"
        endpoints = len(_host_endpoints)
    return {"contract": CONTRACT_VERSION, "mode": policy.mode, "reserves": list(policy.reserves), "source": source,
            "hostLocked": source == "environment", "localEndpoints": endpoints,
            "enforcement": ["model_attempts", "audio", "embeddings", "images", "subprocesses"]}


def _reset_for_tests() -> None:
    global _host, _host_read, _host_endpoints, _configured
    with _lock:
        _host, _host_read, _host_endpoints, _configured = None, False, (), None
