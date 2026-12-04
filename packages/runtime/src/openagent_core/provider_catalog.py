"""Provider presets and authenticated discovery without starting a runtime."""

from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Literal
from urllib.parse import urlsplit

from .models.discovery import _AUDIO_BUNDLED, _OPENAI_STYLE, _kind_for_model, _parse_openai_style


AuthScheme = Literal["bearer", "api-key", "anthropic"]
_LABELS = {
    "anthropic": "Anthropic", "openai": "OpenAI", "google": "Google", "azure": "Azure",
    "xai": "xAI", "zai": "Z.ai", "openrouter": "OpenRouter", "deepseek": "DeepSeek",
    "cerebras": "Cerebras", "groq": "Groq", "mistral": "Mistral", "moonshot": "Moonshot",
    "qwen": "Qwen", "elevenlabs": "ElevenLabs", "deepgram": "Deepgram",
    "local": "Local server", "custom": "OpenAI-compatible",
}


@dataclass(frozen=True, slots=True)
class ProviderPreset:
    vendor: str
    label: str
    base_url: str
    auth_scheme: AuthScheme = "bearer"
    audio_only: bool = False
    subscription: bool = False


def provider_presets() -> tuple[ProviderPreset, ...]:
    """Return connection options, independently of accounts or access keys."""
    roots = {
        vendor: base.rstrip("/") + path.removesuffix("/models")
        for vendor, (base, path) in _OPENAI_STYLE.items()
        if vendor not in {"local", "anthropic"}
    }
    roots.update(anthropic="https://api.anthropic.com", google="https://generativelanguage.googleapis.com/v1beta/openai")
    roots.update(elevenlabs="https://api.elevenlabs.io/v1", deepgram="https://api.deepgram.com/v1")
    return tuple(
        ProviderPreset(vendor, label, roots.get(vendor, ""),
                       {"anthropic": "anthropic", "azure": "api-key"}.get(vendor, "bearer"),
                       vendor in _AUDIO_BUNDLED, vendor in {"anthropic", "openai"})
        for vendor, label in _LABELS.items()
    )


def trusted_http_url(endpoint: str) -> str:
    """Validate URI syntax. The host is responsible for endpoint admission."""
    url = urlsplit(endpoint)
    if (url.scheme not in {"https", "http"} or not url.hostname
            or url.username is not None or url.password is not None or url.query or url.fragment):
        raise ValueError("A trusted HTTP endpoint is required")
    return endpoint


def provider_headers(credential: str, auth_scheme: AuthScheme = "bearer") -> dict[str, str]:
    if auth_scheme == "anthropic":
        return {"x-api-key": credential, "anthropic-version": "2023-06-01"}
    if auth_scheme == "api-key":
        return {"api-key": credential} if credential else {}
    if auth_scheme != "bearer":
        raise ValueError("Unknown provider authentication scheme")
    return {"Authorization": "Bearer " + credential} if credential else {}


class CatalogUnavailable(Exception):
    """The configured endpoint did not report a model catalog."""


async def discover_connection_models(
    vendor: str,
    base_url: str,
    credential: str = "",
    *,
    auth_scheme: AuthScheme = "bearer",
) -> list[dict]:
    """Return the connected account's catalog, without guessing from other services."""
    if vendor in _AUDIO_BUNDLED:
        return [{**entry, "kind": _kind_for_model(vendor, entry["id"])} for entry in _AUDIO_BUNDLED[vendor]]
    import httpx

    root = trusted_http_url(base_url.rstrip("/"))
    if auth_scheme == "anthropic" and not root.endswith("/v1"):
        root += "/v1"
    headers = provider_headers(credential, auth_scheme)
    models: dict[str, dict] = {}
    params = {"limit": 100} if auth_scheme == "anthropic" else {}
    try:
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=8) as client:
            for _ in range(8):
                async with client.stream("GET", root + "/models", headers=headers, params=params) as response:
                    if response.status_code != 200:
                        raise CatalogUnavailable(f"Models endpoint returned HTTP {response.status_code}")
                    data = bytearray()
                    async for chunk in response.aiter_bytes(chunk_size=65536):
                        if len(data) + len(chunk) > 2 * 1024 * 1024:
                            raise CatalogUnavailable("Models response is too large")
                        data.extend(chunk)
                document = json.loads(data)
                for model in _parse_openai_style(document):
                    mid = model["id"]
                    models[mid] = {**model, "kind": _kind_for_model(vendor, mid)}
                    if len(models) >= 2000:
                        return list(models.values())
                if auth_scheme != "anthropic" or not isinstance(document, dict) or not document.get("has_more"):
                    return list(models.values())
                last_id = document.get("last_id")
                if not isinstance(last_id, str) or not last_id or last_id == params.get("after_id"):
                    raise CatalogUnavailable("Models endpoint returned an invalid cursor")
                params["after_id"] = last_id
    except (httpx.HTTPError, ValueError, TypeError):
        raise CatalogUnavailable("The connected models endpoint could not be read") from None
    return list(models.values())
