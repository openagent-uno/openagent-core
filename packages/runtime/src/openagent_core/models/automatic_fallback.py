"""Resolve backup models against the enabled catalog without changing pins."""
from __future__ import annotations

from copy import copy

from .catalog import iter_configured_models
from .media_capabilities import input_modalities_for, native_modalities_for_payload
from .providers.fallback import FallbackConfig
from ..subscriptions.errors import MISSING_MODEL_CODES


def backup_catalog(providers):
    """Only these runtime IDs may be used for a catalog-backed fallback."""
    return {
        entry.runtime_id: entry for entry in iter_configured_models(providers)
        if ((entry.metadata or {}).get("kind") or "llm") == "llm"
    }


def resolve_backups(values, providers, catalog, *, db_path=None, guard=None):
    """Keep host models and bind named backups to this catalog snapshot.

    An enabled-only database read omits disabled rows. Passing a missing ID
    on to the standalone string factory could build it with ambient credentials.
    """
    from openagent_core.core.logging import elog
    from openagent_core.core.metrics import ModelType
    from .native_provider import NativeProvider

    resolved = []
    seen = set()
    for value in values:
        if value is None:
            continue
        if isinstance(value, str):
            # A bare name can exist on several independent connections.
            runtime_id = value.strip()
        else:
            runtime_id = getattr(value, "_openagent_runtime_id", None)
            if not runtime_id:
                # Direct host-supplied drivers have no catalog identity.
                resolved.append(value)
                continue
        if runtime_id not in catalog or runtime_id in seen:
            continue
        if isinstance(value, str):
            try:
                value = NativeProvider(
                    runtime_id, providers_config=providers, db_path=db_path, budget_guard=guard,
                ).build_runtime_model()
                value.model_type = ModelType.MODEL
            except Exception as exc:
                elog("router.catalog_fallback_model_error", level="warning",
                     model=runtime_id, error=type(exc).__name__)
                continue
        seen.add(runtime_id)
        resolved.append(value)
    return resolved


def unavailable_model_error(error) -> bool:
    """Connection/model failures, never a content refusal or malformed request."""
    status = getattr(error, "status_code", None)
    if status == 401:
        return True
    # A structured code names the refusal exactly; the wording around it is the
    # provider's (or a relay's) to change and must not decide recovery.
    if getattr(error, "code", None) in MISSING_MODEL_CODES:
        return True
    message = str(getattr(error, "message", error)).lower()
    if status in {400, 403, 404}:
        return any(marker in message for marker in (
            "model_not_found", "unknown model", "model not found",
            "invalid_api_key", "refresh_token_invalidated", "token expired",
            "model is not supported", "model' is not supported",
            "model does not exist", "not supported when using codex",
        ))
    return False


def automatic_fallback_config(providers, configured, *, db_path=None, guard=None):
    """Use enabled language models; explicit backup order retains precedence."""
    catalog = backup_catalog(providers)
    entries = list(catalog.values())
    config = copy(configured) if configured is not None else FallbackConfig()
    config.recover_unavailable = True
    config.first_output_timeout = 60.0
    async def prepare():
        if guard is not None:
            await guard.ensure_fresh()
    config.prepare = prepare
    automatic_ids = [entry.runtime_id for entry in entries
                     if (entry.metadata or {}).get("auto_fallback", True) is not False]
    models = resolve_backups(automatic_ids, providers, catalog, db_path=db_path, guard=guard)
    for model in models:
        model._openagent_automatic_backup = True

    for field in ("on_error", "on_rate_limit", "on_context_overflow"):
        candidates = list(getattr(config, field) or [])
        if field != "on_context_overflow":
            candidates.extend(models)
        setattr(config, field, resolve_backups(candidates, providers, catalog, db_path=db_path, guard=guard))

    def eligible(model, kwargs):
        runtime_id = getattr(model, "_openagent_runtime_id", None)
        entry = catalog.get(runtime_id)
        if entry is None:
            return not runtime_id  # Host-supplied models without a catalog identity.
        if guard is not None and runtime_id in guard.blocked_runtime_ids(entries):
            return False
        # Catalog capabilities describe advertised features and may be
        # incomplete. Language models receive the same tools on automatic
        # routes as they do on pinned routes.
        required = set()
        for message in kwargs.get("messages") or []:
            def value(key):
                return message.get(key) if isinstance(message, dict) else getattr(message, key, None)
            required.update(native_modalities_for_payload(
                images=value("images"), audio=value("audio"), videos=value("videos"), files=value("files")))
            content = value("content")
            if isinstance(content, list):
                for block in content:
                    if not isinstance(block, dict):
                        continue
                    modality = {"image_url": "image", "input_audio": "audio", "video_url": "video",
                                "file": "file"}.get(block.get("type"))
                    if modality:
                        required.add(modality)
        return required <= input_modalities_for(entry)

    config.eligible = eligible
    async def authorize(model):
        from .catalog_routes import authorized_model_use
        await authorized_model_use(getattr(model, "_openagent_runtime_id", None) or model.id)
    config.authorize_model = authorize
    return config
