"""Account-scoped inference options for a model selected in a conversation."""

from __future__ import annotations

from dataclasses import dataclass
import re
from urllib.parse import quote, unquote

_PREFIX = "@model-options/"
_VALUE = re.compile(r"[a-z][a-z0-9_-]{0,47}")


def option_value(value: object) -> str | None:
    return value if isinstance(value, str) and _VALUE.fullmatch(value) else None


@dataclass(frozen=True)
class ChatOptions:
    effort: str | None = None
    speed: str | None = None

    def reference(self, model: str) -> str:
        return f"{_PREFIX}{quote(model, safe='')}/{self.effort or ''}/{self.speed or ''}"


def split_reference(reference: str) -> tuple[str, ChatOptions | None]:
    if not reference.startswith(_PREFIX):
        return reference, None
    pieces = reference[len(_PREFIX):].split("/")
    if len(pieces) != 3:
        raise ValueError("Invalid conversation model selection")
    model, effort, speed = pieces
    options = ChatOptions(option_value(effort), option_value(speed))
    model = unquote(model)
    if not model or options.reference(model) != reference:
        raise ValueError("Invalid conversation model selection")
    return model, options


async def rename_references(connection, old: str, new: str, *, provider: bool = False) -> None:
    """Keep conversation options when an operator renames a model or connection."""
    prefix = _PREFIX + quote(old, safe="") + ("" if provider else "/")
    rows = await (await connection.execute(
        "SELECT session_id, runtime_id FROM pinned_sessions WHERE runtime_id GLOB ?", (prefix + "*",),
    )).fetchall()
    for session_id, reference in rows:
        try:
            base, options = split_reference(reference)
        except ValueError:
            continue
        if options is None or not (base.startswith(old) if provider else base == old):
            continue
        renamed = options.reference(new + base[len(old):])
        await connection.execute(
            "UPDATE pinned_sessions SET runtime_id=? WHERE session_id=?", (renamed, session_id),
        )


@dataclass(frozen=True)
class ModelChatCapabilities:
    efforts: tuple[str, ...] = ()
    speeds: tuple[tuple[str, str], ...] = ()
    effort: str | None = None
    speed: str | None = None
    title: str | None = None
    description: str | None = None
    inputs: tuple[str, ...] = ("text",)

    def permits(self, options: ChatOptions) -> bool:
        return (
            (options.effort is None or options.effort in self.efforts)
            and (options.speed is None or any(key == options.speed for key, _ in self.speeds))
        )

    def choices(self, runtime_id: str) -> dict:
        """Publish only choices the runtime can validate and execute."""
        variants = []
        for effort in (None, *self.efforts):
            for speed, label in ((None, None), *self.speeds):
                if effort is None and speed is None:
                    continue
                variants.append({
                    "runtime_id": ChatOptions(effort, speed).reference(runtime_id),
                    "effort": effort or self.effort,
                    "speed": speed or self.speed,
                    "speed_label": label,
                })
        return {"effort": self.effort, "speed": self.speed, "variants": variants}


def codex_catalog(payload: object, *, default_effort: str | None = None) -> dict[str, ModelChatCapabilities]:
    """Translate the selected account's authenticated Codex model catalog."""
    if not isinstance(payload, dict) or not isinstance(payload.get("models"), list):
        raise ValueError("Invalid Codex model catalog")
    out = {}
    for row in payload["models"]:
        if not isinstance(row, dict) or row.get("visibility") != "list":
            continue
        slug = row.get("slug")
        if not isinstance(slug, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", slug):
            continue
        efforts = row.get("supported_reasoning_levels")
        efforts = efforts if isinstance(efforts, list) else []
        effort_ids = tuple(dict.fromkeys(
            value for item in efforts if isinstance(item, dict)
            if (value := option_value(item.get("effort"))) is not None
        ))
        tiers = row.get("service_tiers")
        speeds = {}
        if isinstance(tiers, list) and tiers:
            for tier in tiers:
                if not isinstance(tier, dict):
                    continue
                key, name = option_value(tier.get("id")), tier.get("name")
                if key and isinstance(name, str) and name.strip():
                    speeds[key] = name.strip()[:80]
        else:
            legacy = row.get("additional_speed_tiers")
            for tier in legacy if isinstance(legacy, list) else ():
                if (key := option_value(tier)) is not None:
                    speeds[key] = key.capitalize()
        speed = option_value(row.get("default_service_tier"))
        raw_inputs = row.get("input_modalities")
        inputs = ("text", "image") if isinstance(raw_inputs, list) and "image" in raw_inputs else ("text",)
        out[slug] = ModelChatCapabilities(
            effort_ids, tuple(speeds.items()),
            default_effort if default_effort in effort_ids else None,
            speed if speed in speeds else None,
            row["display_name"][:160] if isinstance(row.get("display_name"), str) else None,
            row["description"][:512] if isinstance(row.get("description"), str) else None,
            inputs,
        )
    return out


def claude_capability(row: dict) -> ModelChatCapabilities:
    capabilities = row.get("capabilities")
    capabilities = capabilities if isinstance(capabilities, dict) else {}
    effort = capabilities.get("effort")
    efforts = ()
    if isinstance(effort, dict) and effort.get("supported") is True:
        efforts = tuple(key for key in ("low", "medium", "high", "xhigh", "max")
                        if isinstance(effort.get(key), dict) and effort[key].get("supported") is True)
    inputs = ["text"]
    for field, modality in (("image_input", "image"), ("pdf_input", "file")):
        value = capabilities.get(field)
        if isinstance(value, dict) and value.get("supported") is True:
            inputs.append(modality)
    title = row.get("display_name")
    return ModelChatCapabilities(efforts=efforts, title=title if isinstance(title, str) else None,
                                 inputs=tuple(inputs))


async def capabilities_for(provider: dict, db_path: str) -> dict[str, ModelChatCapabilities]:
    """Use the connection's credential scope, never a sibling account's list."""
    from ..subscriptions.service import subscription_for

    meta = provider.get("metadata") or {}
    if meta.get("access") != "subscription" or meta.get("subscription_remote"):
        return {}
    try:
        service = subscription_for(provider, db_path)
        if service is None:
            return {}
        return await service.chat_capabilities(account_id=meta.get("account_id"))
    except (ValueError, KeyError, OSError):
        return {}


async def validate_options(db, model: dict, options: ChatOptions) -> None:
    provider = await db.get_provider(model["provider_id"])
    declared = (await capabilities_for(provider, db.db_path)).get(model["model"]) if provider else None
    if declared is None or not declared.permits(options):
        raise ValueError("The selected account and model do not advertise these conversation options")


def discovered_row(provider: dict, model: str, capability: ModelChatCapabilities) -> dict:
    from .catalog import build_runtime_model_id

    return {
        "id": -provider["id"],
        "provider_id": provider["id"],
        "provider_name": provider["name"],
        "framework": provider["framework"],
        "kind": "llm",
        "model": model,
        "display_name": capability.title,
        "description": capability.description,
        "runtime_id": build_runtime_model_id(provider["name"], model, provider["framework"]),
        "enabled": True,
        "provider_enabled": True,
        "is_classifier": False,
        "discovered_chat_model": True,
        "metadata": {"vendor": "anthropic" if (provider.get("metadata") or {}).get("vendor") == "anthropic" else "codex",
                     "input_modalities": list(capability.inputs)},
    }


async def resolve_row(db, reference: str) -> tuple[dict | None, ChatOptions | None]:
    from .catalog import framework_of, split_runtime_id

    model_id, options = split_reference(reference)
    row = await db.get_model_by_runtime_id(model_id)
    if options is None:
        return row, None
    if row is not None:
        if row.get("enabled") and row.get("provider_enabled") and row.get("kind") == "llm":
            await validate_options(db, row, options)
        return row, options
    provider_name, model = split_runtime_id(model_id)
    provider = await db.get_provider_by_name(provider_name, framework_of(model_id))
    if not provider or not provider["enabled"]:
        return None, options
    configured = await db.list_models_enriched(provider_id=provider["id"], enabled_only=True, kind="llm")
    if not configured:
        return None, options
    capability = (await capabilities_for(provider, db.db_path)).get(model)
    if not capability or not capability.permits(options):
        return None, options
    row = discovered_row(provider, model, capability)
    return (row if row["runtime_id"] == model_id else None), options


def include_discovered_model(providers, row: dict | None):
    """Keep live discoveries out of automatic and delegated model catalogs."""
    if row is None or not isinstance(providers, list):
        return providers
    return [
        {**provider, "models": [*provider.get("models", []), row]}
        if provider.get("id") == row["provider_id"] else provider
        for provider in providers
    ]
