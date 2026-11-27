"""Instance configuration for inherited algorithms and explicit subprocesses.

Products interpret their environment before constructing RuntimeSettings. Once
bound to a runtime there is no fallback to another agent's process environment.
The unbound fallback supports standalone module entrypoints during migration.
"""
from __future__ import annotations
from collections.abc import Mapping
from types import MappingProxyType
import os


_DEFAULT_SQLITE_BUSY_TIMEOUT_MS = 60_000


def runtime_environment() -> Mapping[str, str]:
    from .runtime import current_runtime
    runtime = current_runtime()
    if runtime is not None:
        return MappingProxyType(dict(runtime.settings.environment))
    return MappingProxyType(dict(os.environ))


def getenv(name: str, default=None):
    return runtime_environment().get(name, default)


_EXTERNAL_MODEL_CATALOG_OFF = frozenset({"0", "false", "no", "off", "disabled"})


def external_model_catalog_allowed() -> bool:
    """Whether this instance may fetch the public cross-vendor model catalog.

    Model discovery and pricing may consult a third-party catalog that no
    configured provider row names. A host that must contact only the endpoints
    it configured, such as an offline installation or one whose models run on
    its own machines, sets ``OPENAGENT_EXTERNAL_MODEL_CATALOG=off`` in the
    instance environment. Discovery through a configured provider's own
    endpoint is unaffected. The default keeps the existing behaviour.
    """
    value = str(runtime_environment().get("OPENAGENT_EXTERNAL_MODEL_CATALOG") or "").strip().lower()
    return value not in _EXTERNAL_MODEL_CATALOG_OFF


def sqlite_busy_timeout_ms() -> int:
    """Shared SQLite writer budget for every core and module connection."""
    raw = runtime_environment().get("OPENAGENT_SQLITE_BUSY_TIMEOUT_MS")
    if raw is None:
        return _DEFAULT_SQLITE_BUSY_TIMEOUT_MS
    try:
        value = int(float(raw))
    except (TypeError, ValueError):
        return _DEFAULT_SQLITE_BUSY_TIMEOUT_MS
    return value if value > 0 else _DEFAULT_SQLITE_BUSY_TIMEOUT_MS


def sqlite_busy_timeout_s() -> float:
    """The shared writer budget in seconds for ``sqlite3.connect``."""
    return sqlite_busy_timeout_ms() / 1000.0
