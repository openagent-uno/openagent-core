"""Public session operations for an already authorized host request.

The host authenticates the caller and checks access to the exact session before
using this service. Core owns the compaction lock and model eligibility rules;
hosts own their commands, HTTP routes, and authorization policy.
"""
from __future__ import annotations

from typing import Any


class SessionControl:
    def __init__(self, agent: Any) -> None:
        self.agent = agent

    @property
    def _db(self) -> Any:
        db = getattr(self.agent, "memory_db", None)
        if db is None:
            raise RuntimeError("Session storage is unavailable")
        return db

    async def compact(self, session_id: str, *, on_status: Any = None) -> dict[str, Any] | None:
        if not session_id:
            raise ValueError("session_id is required")
        from .core import compaction

        async with compaction.session_lock(session_id):
            return await compaction.compact(
                session_id, self.agent.model, self.agent, on_status=on_status, keep=0,
            )

    async def model_pin(self, session_id: str) -> str | None:
        if not session_id:
            raise ValueError("session_id is required")
        return await self._db.get_session_pin(session_id)

    async def available_models(self) -> list[dict[str, Any]]:
        return await self._db.list_models_enriched(enabled_only=True, kind="llm")

    async def chat_catalog(self, rows: list[dict[str, Any]]) -> list[dict]:
        import asyncio
        from .models.chat_options import ChatOptions, capabilities_for, discovered_row

        eligible = [row for row in rows if row.get("enabled") and row.get("provider_enabled")
                    and row.get("kind") == "llm"]
        provider_ids = sorted({row["provider_id"] for row in eligible})

        async def load(provider_id):
            provider = await self._db.get_provider(provider_id)
            capabilities = await capabilities_for(provider, self._db.db_path) if provider else {}
            return provider, capabilities

        catalogs = dict(zip(provider_ids, await asyncio.gather(*(load(pid) for pid in provider_ids))))
        out = []
        for row in rows:
            _, capabilities = catalogs.get(row["provider_id"], (None, {}))
            capability = capabilities.get(row["model"]) if row.get("kind") == "llm" else None
            if capability:
                options = capability.choices(row["runtime_id"])
                out.append({**row, "chat_options": options, "description": capability.description})
            else:
                out.append(row)
        for provider_id, (provider, capabilities) in catalogs.items():
            if not capabilities:
                continue
            configured = await self._db.list_models_enriched(provider_id=provider_id, kind="llm")
            known = {row["model"] for row in configured}
            for model, capability in capabilities.items():
                if model in known:
                    continue
                row = discovered_row(provider, model, capability)
                base_id = row["runtime_id"]
                out.append({**row, "runtime_id": ChatOptions().reference(base_id),
                            "chat_options": capability.choices(base_id)})
        return out

    async def model_row(self, runtime_id: str) -> dict[str, Any] | None:
        from .models.chat_options import resolve_row

        row, _ = await resolve_row(self._db, runtime_id)
        return row

    async def pin_model(self, session_id: str, runtime_id: str) -> dict[str, Any]:
        if not session_id or not runtime_id:
            raise ValueError("session_id and runtime_id are required")
        row = await self.model_row(runtime_id)
        if (row is None or row.get("kind") != "llm" or not row.get("enabled")
                or not row.get("provider_enabled")):
            raise LookupError(f"Model {runtime_id!r} is unavailable")
        await self._db.pin_session_model(session_id, runtime_id)
        return row

    async def clear_model_pin(self, session_id: str) -> None:
        if not session_id:
            raise ValueError("session_id is required")
        await self._db.unpin_session_model(session_id)

    async def invalidate_context(self, session_id: str) -> None:
        """Drain cached model context without deleting persistent session data.

        Host authorization and admission fencing precede this operation. It is
        invoked by a background privacy job, never inside its own model call.
        Unsupported providers and cleanup failures block the host receipt.
        """
        if not session_id:
            raise ValueError("session_id is required")
        await self.agent.model.invalidate_session_context(session_id)
