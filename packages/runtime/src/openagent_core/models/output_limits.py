"""Per-call output limits. A context window includes input and isn't an output limit."""

from __future__ import annotations

import re
from copy import copy
from typing import Any

# Conservative fallback for installed rows without a discovery record. Match
# exact families only within their own transport. Never infer the capacity of an
# arbitrary local endpoint from a similar model name.
_OUTPUT_LIMITS = {
    "anthropic": (
        (r"claude-(?:(?:opus|sonnet)-4-[678]|(?:opus|sonnet|haiku|fable|mythos)-5(?:-\d)?)", 128_000),
        (r"claude-(?:opus-4-5|sonnet-4(?:-5)?|haiku-4-5)", 64_000),
        (r"claude-opus-4(?:-1)?", 32_000),
        (r"claude-3-5-(?:sonnet|haiku)", 8_192),
    ),
    "openai": (
        (r"gpt-5(?:\.\d)?(?:-mini|-nano|-pro|-codex)?", 128_000),
        (r"o(?:1|3|4)(?:-mini|-pro)?", 100_000),
        (r"gpt-4\.1(?:-mini|-nano)?", 32_768),
        (r"(?:gpt-4o(?:-mini)?|gpt-5(?:\.\d)?-chat-latest)", 16_384),
    ),
    "google": (
        (r"gemini-(?:2\.5|3(?:\.\d)?)-(?:pro|flash|flash-lite)(?:-preview)?", 65_536),
        (r"gemini-2\.0-flash(?:-lite)?", 8_192),
    ),
    "deepseek": ((r"deepseek-(?:flash|v4-(?:flash|pro))", 384_000),),
    "groq": (
        (r"openai/gpt-oss-(?:20|120)b", 65_536),
        (r"llama-3\.3-70b-versatile", 32_768),
    ),
}

_FIELDS = ("max_output_tokens", "max_completion_tokens", "max_tokens")


def _positive(value: Any) -> int | None:
    return value if type(value) is int and value > 0 else None


def advertised_limit(entry: dict | None) -> dict[str, int]:
    """Normalize documented provider response fields without importing arbitrary metadata."""
    entry = entry or {}
    top = entry.get("top_provider")
    values = (entry.get("output_token_limit"), entry.get("outputTokenLimit"), entry.get("max_output_tokens"),
              entry.get("max_completion_tokens"), top.get("max_completion_tokens") if isinstance(top, dict) else None)
    capacity = min((value for value in values if _positive(value)), default=None)
    return {"output_token_limit": capacity} if capacity else {}


def known_limit(vendor: str, identifier: str) -> int | None:
    if not isinstance(identifier, str):
        return None
    name = re.sub(r"-(?:\d{8}|\d{4}-\d{2}-\d{2})$", "", identifier.lower())
    if vendor == "openrouter" and "/" in name:
        vendor, name = name.split("/", 1)
    if vendor == "anthropic":
        name = name.replace(".", "-")
    return next((limit for pattern, limit in _OUTPUT_LIMITS.get(vendor, ()) if re.fullmatch(pattern, name)), None)


def automatic_limit(capacity: int, attempt: int = 0) -> int:
    """Start small on small models, doubling only after a cut."""
    start = 32_768 if capacity > 65_536 else 16_384 if capacity > 32_768 else 8_192
    return min(capacity, start << min(max(attempt, 0), 10))


def claude_default_limit(identifier: str, default_max_tokens: int) -> int:
    """Preserve custom provider defaults and support legacy subscription registrations."""
    if default_max_tokens != 16_384:
        return default_max_tokens
    capacity = known_limit("anthropic", identifier)
    return automatic_limit(capacity) if capacity else default_max_tokens


def _field(model, vendor: str) -> str | None:
    if vendor == "google" and getattr(model, "agent", None):
        return None
    if hasattr(model, "max_output_tokens"):
        return "max_output_tokens"
    if vendor == "openai" and hasattr(model, "max_completion_tokens"):
        return "max_completion_tokens"
    return next((key for key in ("max_tokens", "max_completion_tokens") if hasattr(model, key)), None)


def configure_output_limit(model, provider: dict, metadata: dict) -> None:
    """Stamp a new model instance once, before it can serve concurrent calls."""
    from .connections import connection_info, subscription_model_id

    info = connection_info(provider)
    vendor = info["vendor"]
    field = _field(model, vendor)
    if info["access"] == "subscription" and vendor == "openai":
        # The Codex backend rejects max_output_tokens. Recovery can still
        # continue a cut response without sending an unsupported argument.
        field = None
    model._openagent_output_field = field
    # Discovery normalizes a capability to output_token_limit. The remaining
    # SDK spellings in persisted settings represent user-selected limits.
    explicit = min((n for key in _FIELDS if (n := _positive(metadata.get(key)))), default=None) or _explicit(model)
    if field is None:
        # Legacy imports can carry a setting the upstream never supported.
        # Keep the original request usable, but never extend that reply.
        model._openagent_unenforced_limit = explicit
        return
    identifier = model.id
    if info["access"] == "subscription" and vendor == "anthropic":
        settings = (provider.get("metadata") or {}).get("subscription_settings") or {}
        identifier = (settings.get("model_map") or {}).get(identifier) or subscription_model_id(vendor, identifier)
        default = _positive(settings.get("default_max_tokens"))
        # Older registrations serialize the adapter's default even if the
        # operator never chose a limit. Only a model setting pins that value.
        if default != 16_384:
            explicit = explicit or default
    capacity = _positive(metadata.get("output_token_limit")) or known_limit(vendor, identifier)
    context = _positive(metadata.get("context"))
    if context:
        model.context_window = context
        if capacity:
            capacity = min(capacity, context)
    model._openagent_output_capacity = capacity
    if field != "max_tokens" and hasattr(model, "max_tokens"):
        model.max_tokens = None
    if explicit:
        setattr(model, field, min(explicit, capacity) if capacity else explicit)
    elif capacity:
        limit = automatic_limit(capacity)
        model._openagent_auto_limit = limit
        setattr(model, field, limit)


def _overrides(model):
    params = getattr(model, "request_params", None) or {}
    return (params, params.get("config"), params.get("extra_body"),
            getattr(model, "generation_config", None), getattr(model, "generative_model_kwargs", None),
            getattr(model, "extra_body", None))


def _explicit(model) -> int | None:
    if getattr(model, "_openagent_unenforced_limit", None):
        return model._openagent_unenforced_limit
    for override in _overrides(model):
        for key in _FIELDS:
            value = override.get(key) if isinstance(override, dict) else getattr(override, key, None)
            if _positive(value):
                return value
    for key in _FIELDS:
        value = getattr(model, key, None)
        if _positive(value) and value != getattr(model, "_openagent_auto_limit", None):
            return value
    return None


def has_explicit_limit(model) -> bool:
    routes = getattr(model, "_openagent_account_routes", None)
    if routes is not None:
        from .account_routes import effective_model
        actual = routes.models.get(effective_model(routes.requested))
        if actual is not None and _explicit(actual):
            return True
    return _explicit(model) is not None


def _wire_field(model) -> str | None:
    if hasattr(model, "_openagent_output_field"):
        return model._openagent_output_field
    return _field(model, str(getattr(model, "provider", "")).lower())


def request_limit(model, attempt: int = 0) -> int | None:
    """Resolve a cap for an attempt. Unknown models keep their own defaults."""
    if _wire_field(model) is None:
        return None
    explicit = _explicit(model)
    if explicit:
        return explicit
    if hasattr(model, "_openagent_output_capacity"):
        capacity = model._openagent_output_capacity
    else:
        provider = str(getattr(model, "provider", "")).lower()
        if getattr(model, "name", "") == "OpenAILike":
            return None
        capacity = known_limit(provider, getattr(model, "id", ""))
    return automatic_limit(capacity, attempt) if capacity else None


def remaining_output(model, input_tokens, output_tokens=0) -> int | None:
    """Remaining room before adding any continuation instructions."""
    context = _positive(getattr(model, "context_window", None))
    if not context or not _positive(input_tokens):
        return None
    return max(0, context - input_tokens - (_positive(output_tokens) or 0))


def model_for_attempt(model, attempt: int = 0, *, max_tokens: int | None = None, usage=None):
    """Reuse the client and connection, changing only a request-local limit."""
    if max_tokens is not None and not _positive(max_tokens):
        raise ValueError("No remaining output allowance")
    field = _wire_field(model)
    limit = request_limit(model, attempt)
    if limit is not None and max_tokens is not None:
        limit = min(limit, max_tokens)
    # A failover uses the secondary account's own settings. Propagate the
    # retry allowance to that attempt too, without modifying cached routes.
    routed = (attempt or usage is not None) and getattr(model, "_openagent_account_routes", None) is not None
    local = copy(model) if routed else model
    if routed:
        local._openagent_recovery = (attempt, max_tokens, usage)
    if field is None or limit is None:
        return local
    if getattr(model, field) == limit and not any(_overrides(model)):
        return local
    if not routed:
        local = copy(model)
    # A transport-specific parameter bag can override the top-level field.
    # Preserve unrelated fields and keep the original bag untouched.
    for attr in ("request_params", "generation_config", "generative_model_kwargs", "extra_body"):
        options = getattr(local, attr, None)
        if options:
            setattr(local, attr, _clamp_options(options, limit, request=attr == "request_params"))
    for key in _FIELDS:
        if key != field and _positive(getattr(local, key, None)):
            setattr(local, key, None)
    setattr(local, field, limit)
    return local


def _clamp_options(options, limit, *, request=False):
    if not isinstance(options, dict):
        if hasattr(options, "max_output_tokens") and hasattr(options, "model_copy"):
            return options.model_copy(update={"max_output_tokens": limit})
        return options
    out = dict(options)
    for key in _FIELDS:
        out.pop(key, None)
    if request and "config" in out:
        # A supplied Gemini config replaces the entire generated config.
        config = _clamp_options(out["config"], limit)
        out["config"] = {**config, "max_output_tokens": limit} if isinstance(config, dict) else config
    if request and "extra_body" in out:
        out["extra_body"] = _clamp_options(out["extra_body"], limit)
    return out
