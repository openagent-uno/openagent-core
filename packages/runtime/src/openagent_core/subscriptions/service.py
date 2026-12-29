"""Explicit, instance-owned Claude/Codex subscription lifecycle and OAuth API."""
from __future__ import annotations

import asyncio
import importlib
import json
import secrets
import time
from pathlib import Path

from openagent_core.instance_state import InstanceMapping

_SERVICES = InstanceMapping("model-subscriptions")


class SubscriptionService:
    """Host supplies the credential path; no environment, keychain or CLI imports.

    The optional protocol app is invoked in memory, including streamed chunks.
    It is never mounted on a host gateway or started as an HTTP listener.
    """
    def __init__(self, provider: str, credentials_path: Path, *, settings=None, _access_grant=None):
        if provider not in {"claude", "codex"}:
            raise ValueError("Unknown subscription provider")
        if not credentials_path.is_absolute():
            raise ValueError("An absolute, host-owned credential path is required")
        import httpx
        from .transport import SubscriptionTransport
        base = f"openagent_core.subscriptions.{provider}"
        config = importlib.import_module(base + ".config")
        auth = importlib.import_module(base + ".auth")
        adapter = importlib.import_module(base + ".adapter")
        if isinstance(settings, dict):
            if "creds_file" in settings or "admission_path" in settings:
                raise ValueError("The host supplies the credential path separately")
            settings = config.Settings(creds_file=credentials_path, **settings)
        settings = settings or config.Settings(creds_file=credentials_path)
        if Path(settings.creds_file) != credentials_path:
            raise ValueError("The credential path must match the protocol settings")
        if provider == "codex":
            settings.usage_file = str(credentials_path.with_suffix(".usage.json"))
        settings.api_key = secrets.token_urlsafe(32)
        settings.admin_api_key = secrets.token_urlsafe(32)
        self.provider, self.settings = provider, settings
        self._inference_clients = {}
        self._inference_apps = {}
        self._catalog_client = httpx.AsyncClient(timeout=10, trust_env=False)
        self._chat_catalog = {}
        self._chat_catalog_lock = asyncio.Lock()
        self._adapter = adapter
        self._access_grant = _access_grant is not None
        if self._access_grant:
            from .grants import AccessGrantManager
            self.manager = AccessGrantManager(auth, **_access_grant)
        else:
            self.manager = auth.TokenManager(credentials_path, **({"settings": settings} if provider == "codex" else {}))
        self.app = adapter.create_app(settings, token_manager=self.manager)
        self.client = httpx.AsyncClient(
            transport=SubscriptionTransport(self.app), base_url="http://subscription.internal",
            headers={"Authorization": "Bearer " + settings.api_key}, timeout=settings.request_timeout,
        )

    @classmethod
    def from_access_token(cls, provider: str, access_token: str, *, account_id: str,
                          admission_path: Path, vendor_account_id='', plan='', settings=None):
        """Use a host's authorized grant without copying its credential store.

        This inference-only service never persists tokens or refresh material.
        The explicit admission path coordinates workers and may hold nonsecret
        pacing/lease files. The host owns authorization, renewal and storage.
        """
        if provider not in {'claude', 'codex'}:
            raise ValueError('Unknown subscription provider')
        from dataclasses import replace
        config = importlib.import_module(f'openagent_core.subscriptions.{provider}.config')
        if isinstance(settings, dict):
            if "creds_file" in settings:
                raise ValueError("The host supplies the admission path separately")
            options = config.Settings(creds_file=admission_path, **settings)
        else:
            options = replace(settings) if settings is not None else config.Settings(creds_file=admission_path)
        if Path(options.creds_file) != admission_path or options.admission_path is not None and Path(options.admission_path) != admission_path:
            raise ValueError('The admission path must match the protocol settings')
        options.rate_limit_retries = 0
        options.require_completed = True
        if provider == 'codex':
            from .codex.auth import credential_from_tokens
            identity = credential_from_tokens(access_token)
            vendor_account_id = vendor_account_id or identity['account_id']
            plan = plan or identity['plan']
            options.usage_enabled = False
        return cls(provider, admission_path, settings=options, _access_grant={
            'access_token':access_token, 'identifier':account_id,
            'vendor_account_id':vendor_account_id, 'plan':plan})

    async def complete(self, body: dict, *, account_id: str | None = None) -> dict:
        """One shared Chat Completions result for a trusted host adapter."""
        from .errors import SubscriptionError, completion_failure
        response = await self.inference_client(account_id).post(
            "/v1/chat/completions", json={**body, "stream": False})
        if len(response.content) > 32 << 20:
            raise SubscriptionError()
        try:
            result = response.json()
        except ValueError:
            raise SubscriptionError() from None
        if not response.is_success or (isinstance(result, dict) and result.get("error")):
            raise completion_failure(self.provider, result, response.status_code, response.headers)
        if not isinstance(result, dict):
            raise SubscriptionError()
        return result

    async def stream_chat(self, body: dict, *, account_id: str | None = None):
        """Validated OpenAI SSE frames; prefetch keeps early errors as errors.

        A host can await the first frame before committing its HTTP status.
        Closing this iterator closes the shared upstream response. Heartbeat
        comments do not prematurely commit a host's successful inference.
        """
        import json
        from .errors import SubscriptionError, completion_failure
        async with self.inference_client(account_id).stream(
                "POST", "/v1/chat/completions", json={**body, "stream": True}) as response:
            if not response.is_success:
                content = await response.aread()
                try:
                    result = json.loads(content) if len(content) <= 64 << 10 else {}
                except ValueError:
                    result = {}
                raise completion_failure(self.provider, result, response.status_code, response.headers)
            total, pending, completed = 0, [], False
            async for line in response.aiter_lines():
                size = len(line.encode("utf-8"))
                total += size
                if size > 4 << 20 or total > 32 << 20:
                    raise SubscriptionError()
                if line.startswith("data:"):
                    pending.append(line[5:].lstrip())
                elif not line and pending:
                    data = "\n".join(pending)
                    pending.clear()
                    if data.strip() == "[DONE]":
                        completed = True
                        yield "data: [DONE]\n\n"
                        break
                    try:
                        event = json.loads(data)
                    except ValueError:
                        raise SubscriptionError() from None
                    if not isinstance(event, dict):
                        raise SubscriptionError()
                    if event.get("error"):
                        raise completion_failure(self.provider, event, 200, response.headers)
                    yield "data: " + data + "\n\n"
            if not completed:
                raise SubscriptionError(code="subscription_inference_failed",
                                        message="The subscription provider stopped this answer before it completed.")

    async def request(self, method: str, path: str, **kwargs):
        if self._access_grant and path.startswith('/admin/') and method != 'GET':
            raise ValueError('The host manages this account; this service only accepts access grants')
        response = await self.client.request(method, path,
            headers={"Authorization": "Bearer " + self.settings.admin_api_key}, **kwargs)
        if not response.is_success:
            # Never surface credential exchange bodies or upstream exception strings.
            raise ValueError("Subscription operation failed; reconnect the account" if response.status_code != 400
                             else "Invalid or expired subscription sign-in; start again")
        return response.json()

    async def capabilities(self):
        return {"sign_in": True, "credential_management": "local"}

    async def accounts(self):
        result = await self.request("GET", "/admin/accounts")
        fields = {"id", "name", "enabled", "priority", "plan", "managed", "limited", "limited_until_ms", "limited_for_s", "expires_at_ms", "has_refresh_token", "quota", "status"}
        return [{key: value for key, value in account.items() if key in fields}
                for account in result.get("accounts", []) if isinstance(account, dict)]

    async def refresh_usage(self, *, account_id: str, model: str) -> dict:
        """Probe Claude quota through the exact account's normal admission lane.

        This consumes a minimal model request. No raw token or vendor headers
        leave the Core; missing telemetry never becomes a fabricated zero.
        """
        if self.provider != 'claude':
            raise ValueError('This quota probe is available for Claude subscriptions')
        import time
        started = int(time.time()*1000)
        accounts = await self.accounts()
        if not any(a['id'] == account_id for a in accounts):
            raise KeyError('Unknown account')
        response = await self.inference_client(account_id, single_attempt=True).post(
            '/v1/chat/completions', json={'model':model, 'max_tokens':1,
                'messages':[{'role':'user','content':'.'}], 'stream':False})
        accounts = await self.accounts()
        quota = next((a.get('quota') or {} for a in accounts if a['id'] == account_id), {})
        return {'status':response.status_code, 'quota':quota,
                'fresh':quota.get('observed_at_ms', 0) >= started}

    def inference_base_url(self, account_id=None, *, single_attempt=False):
        return "http://subscription.internal/v1"

    def inference_app(self, account_id: str, *, single_attempt: bool = False, usage_ledger=None, metrics_state=None):
        """Exact-account ASGI protocol, reusable by an explicitly started host."""
        if not isinstance(account_id, str) or not account_id or len(account_id) > 1024:
            raise ValueError("A bounded account identifier is required")
        key = (account_id, single_attempt, id(usage_ledger), id(metrics_state))
        if key not in self._inference_apps:
            from dataclasses import replace
            manager = self.manager

            class BoundAccount:
                def __getattr__(self, name):
                    return getattr(manager, name)

                def account_ids(self):
                    return [account_id]

                def select_account(self, **kwargs):
                    exclude = set(kwargs.pop("exclude_ids", set()) or set())
                    exclude.update(a["id"] for a in manager.list_accounts() if a["id"] != account_id)
                    return manager.select_account(exclude_ids=exclude, **kwargs)

                def get_token(self):
                    return self.select_account().token

            settings = replace(self.settings)
            # The route policy owns account failover. Do not sleep and retry
            # the same exhausted account before it can choose its next account.
            if single_attempt:
                settings.rate_limit_retries = 0
            if self.provider == "codex":
                # Core owns usage accounting; avoid multiple file-ledger writers.
                settings.usage_enabled = usage_ledger is not None
            shared = {"metrics_state":metrics_state} if metrics_state is not None else {}
            if usage_ledger is not None: shared["usage_ledger"] = usage_ledger
            app = self._adapter.create_app(settings, token_manager=BoundAccount(), **shared)
            self._inference_apps[key] = app
        return self._inference_apps[key]

    def inference_client(self, account_id: str | None = None, *, single_attempt: bool = False):
        """Bind selection and retries to the card's exact account, never a sibling."""
        if account_id is None:
            return self.client
        client_key = (account_id, True) if single_attempt else account_id
        if client_key not in self._inference_clients:
            import httpx
            from .transport import SubscriptionTransport
            app = self.inference_app(account_id, single_attempt=single_attempt)
            self._inference_clients[client_key] = httpx.AsyncClient(
                transport=SubscriptionTransport(app), base_url="http://subscription.internal",
                headers={"Authorization": "Bearer " + self.settings.api_key}, timeout=self.settings.request_timeout)
        return self._inference_clients[client_key]

    async def _claude_models(self, account_id=None, *, chat_options=False):
        """Read the authenticated provider catalog rather than a version snapshot."""
        import asyncio
        import json
        from openagent_core.persistence import run_sync
        try:
            if account_id is None:
                token = await run_sync(self.manager.get_token)
            else:
                def selected_token():
                    exclude = {a['id'] for a in self.manager.list_accounts() if a['id'] != account_id}
                    return self.manager.select_account(exclude_ids=exclude).token
                token = await run_sync(selected_token)
            entries, seen, cursor = [], set(), None
            async with asyncio.timeout(15):
                for _ in range(5):
                    params = {"limit": 100}
                    if cursor: params["after_id"] = cursor
                    async with self._catalog_client.stream("GET", "https://api.anthropic.com/v1/models",
                            params=params, headers={"Authorization": "Bearer " + token,
                            "anthropic-version": "2023-06-01", "anthropic-beta": "oauth-2025-04-20"}) as response:
                        response.raise_for_status()
                        payload = bytearray()
                        async for chunk in response.aiter_bytes():
                            payload.extend(chunk)
                            if len(payload) > 2 << 20: raise ValueError("Catalog exceeds limit")
                    page = json.loads(payload)
                    for item in page.get("data", []):
                        identifier = item.get("id")
                        if not isinstance(identifier, str) or not identifier or len(identifier) > 256: continue
                        if identifier in seen: continue
                        seen.add(identifier)
                        known_media = identifier.startswith(("claude-opus-", "claude-sonnet-", "claude-haiku-"))
                        entry = {"id": identifier, "object": "model", "kind": "llm",
                            "display_name": item.get("display_name") or identifier,
                            "owned_by": "anthropic-subscription", "catalog_source": "provider",
                            "input_modalities": ["text", "image", "file"] if known_media else ["text"]}
                        if chat_options:
                            from openagent_core.models.chat_options import claude_capability

                            entry["chat_options"] = claude_capability(item)
                        entries.append(entry)
                    if not page.get("has_more"): return entries
                    next_cursor = page.get("last_id")
                    if not isinstance(next_cursor, str) or not next_cursor or next_cursor == cursor:
                        raise ValueError("Invalid catalog cursor")
                    cursor = next_cursor
            raise ValueError("Catalog exceeds page limit")
        except Exception:
            # Preserve cancellation and never expose token exchange/upstream bodies.
            raise ValueError("Subscription model discovery failed; retry or reconnect the account") from None

    async def _codex_catalog(self, account):
        """Read the authenticated Codex catalog for the selected account."""
        from openagent_core.persistence import run_sync
        from openagent_core.models.chat_options import codex_catalog
        from .codex.codex_backend import catalog_client_version, codex_headers

        token = await run_sync(self.manager.get_account_token, account["id"])
        version = await catalog_client_version(self._catalog_client)
        headers = codex_headers(token, account.get("account_id") or "")
        headers["accept"] = "application/json"
        payload = bytearray()
        async with asyncio.timeout(12):
            async with self._catalog_client.stream(
                "GET", "https://chatgpt.com/backend-api/codex/models",
                headers=headers, params={"client_version": version},
            ) as response:
                response.raise_for_status()
                async for chunk in response.aiter_bytes():
                    payload.extend(chunk)
                    if len(payload) > 2 << 20:
                        raise ValueError("Catalog exceeds limit")
        return codex_catalog(json.loads(payload), default_effort=self.settings.default_reasoning_effort)

    async def chat_capabilities(self, *, account_id=None):
        """Short-lived capability cache scoped to the credential used for inference."""
        import httpx
        from openagent_core.persistence import run_sync

        async with self._chat_catalog_lock:
            identity = None
            try:
                accounts = await run_sync(self.manager.list_accounts)
                matches = [account for account in accounts if account.get("enabled") is not False
                           and (account_id is None or account.get("id") == account_id)]
                if len(matches) != 1:
                    return {}
                account = matches[0]
                identity = (account["id"], account.get("account_id"), account.get("expires_at_ms"),
                            account.get("last_refresh_at_ms"))
                cached = self._chat_catalog.get(account_id)
                if cached and cached[0] == identity and cached[1] > time.monotonic():
                    return cached[2]
                if self.provider == "claude":
                    models = await self._claude_models(account_id=account["id"], chat_options=True)
                    result = {model["id"]: model["chat_options"] for model in models}
                else:
                    result = await self._codex_catalog(account)
            except (httpx.HTTPError, TimeoutError, ValueError, KeyError, RuntimeError, OSError):
                result = {}
            if identity is not None:
                self._chat_catalog[account_id] = (identity, time.monotonic() + (300 if result else 20), result)
            return result

    async def models(self, *, account_id=None):
        # Before sign-in, the declared catalog is a credential-free preview.
        # A signed-in connection reports what its own account can use now: a
        # provider retires models without notice, and advertising a retired one
        # makes every conversation routed to it fail.
        if self._access_grant and self.provider == "codex":
            return await self._codex_models(account_id)
        if self.provider == "claude":
            from openagent_core.persistence import run_sync
            if await run_sync(self.manager.list_accounts):
                return await self._claude_models(account_id=account_id)
        elif await self._has_exact_codex_catalog(account_id):
            entries = await self._codex_models(account_id)
            if self.settings.image_enabled:
                entries = [{**entry, "capabilities": ["chat", "image_generation"]} for entry in entries]
            return entries + self._image_entries(entries)
        result = await self.request("GET", "/v1/models")
        entries = result.get("data", [])
        return entries + self._image_entries(entries)

    async def _has_exact_codex_catalog(self, account_id) -> bool:
        """True when one signed-in account owns the answer and the host declared no list."""
        from openagent_core.persistence import run_sync
        from .codex.config import declared_models

        if self.settings.models != declared_models():
            return False
        accounts = await run_sync(self.manager.list_accounts)
        return sum(account.get("enabled") is not False and (account_id is None or account.get("id") == account_id)
                   for account in accounts) == 1

    async def _codex_models(self, account_id) -> list[dict]:
        models = await self.chat_capabilities(account_id=account_id)
        if not models:
            raise ValueError("Subscription model discovery failed; retry or reconnect the account")
        return [{"id": identifier, "display_name": options.title or identifier,
                 "kind": "llm", "catalog_source": "provider", "input_modalities": list(options.inputs)}
                for identifier, options in models.items()]

    @staticmethod
    def _image_entries(entries: list[dict]) -> list[dict]:
        # One upstream reasoning model may expose image generation too. Give that
        # capability its own typed catalog identity without colliding with text.
        return [{**entry, "id": "image/" + entry["id"], "kind": "image",
                 "image_model_id": entry["id"], "display_name": entry["id"] + " · Images"}
                for entry in entries if "image_generation" in entry.get("capabilities", [])]

    async def start_sign_in(self):
        return await self.request("POST", "/admin/oauth/start")

    async def complete_sign_in(self, fields, *, account_id: str | None = None):
        fields = dict(fields)
        code = str(fields.get("code") or "").strip()
        if code.startswith(("http://", "https://")):
            from urllib.parse import parse_qs, urlsplit
            query = parse_qs(urlsplit(code).query)
            if query.get("state", [fields.get("state")])[0] != fields.get("state"):
                raise ValueError("OAuth state mismatch")
            fields["code"] = query.get("code", [""])[0]
        allowed = {key: fields[key] for key in ("state", "code", "name") if key in fields}
        if account_id is not None:
            allowed["account_id"] = account_id
        return await self.request("POST", "/admin/oauth/complete", json=allowed)

    async def update_account(self, fields):
        """Update the exact credential without exposing or replacing its tokens."""
        import asyncio
        if self._access_grant:
            raise ValueError("The host manages this account")
        identifier = fields.get("id")
        patch = {key: fields[key] for key in ("name", "enabled", "priority") if key in fields}
        if not isinstance(identifier, str) or not identifier:
            raise ValueError("Account id is required")
        if "enabled" in patch and not isinstance(patch["enabled"], bool):
            raise ValueError("enabled must be boolean")
        if "name" in patch and (not isinstance(patch["name"], str) or not patch["name"].strip()):
            raise ValueError("Account name is required")
        def update():
            with self.manager._lock:
                store = self.manager._load_store_unlocked()
                account = self.manager._find_account_unlocked(identifier)
                if account is None: raise LookupError("Account not found")
                account.update(patch)
                self.manager._save_store_unlocked(store)
            return {"ok": True}
        return await asyncio.to_thread(update)

    async def close(self):
        for client in self._inference_clients.values():
            await client.aclose()
        self._inference_clients.clear()
        await self.client.aclose()
        if self._catalog_client is not None:
            await self._catalog_client.aclose()


def subscription_for(row: dict, db_path: str | Path) -> SubscriptionService | None:
    """Resolve a persisted connection. Legacy external endpoints stay explicit."""
    metadata = row.get("metadata") or {}
    if metadata.get("access") != "subscription":
        return None
    vendor = metadata.get("vendor", row.get("name"))
    provider = {"anthropic": "claude", "openai": "codex"}.get(vendor)
    if provider is None:
        raise ValueError("Subscription access is supported by Anthropic and OpenAI")
    if metadata.get('subscription_remote') is True:
        from .remote import RemoteSubscriptionService
        key = ('remote', provider, row.get('base_url'), row.get('api_key'), metadata.get('account_id'), metadata.get('subscription_remote_unkeyed', False))
        if key not in _SERVICES or _SERVICES[key].client.is_closed:
            _SERVICES[key] = RemoteSubscriptionService(provider, row.get('base_url') or '', row.get('api_key'), account_id=metadata.get('account_id'), allow_unkeyed=metadata.get('subscription_remote_unkeyed') is True)
        return _SERVICES[key]
    from openagent_core.runtime import current_runtime
    runtime = current_runtime()
    if runtime is not None and runtime.settings.workspace is None:
        raise ValueError("A diskless runtime requires a remote subscription connection")
    if not db_path:
        raise ValueError("Subscription access requires an explicit host database path")
    path = Path(db_path)
    if not path.is_absolute() or str(path) == ":memory:":
        raise ValueError("Subscription access requires an explicit persistent host database path")
    # IDs remain stable across renames; no user-controlled path component.
    identifier = int(metadata.get("credential_store_id", row["id"]))
    from .settings import native_settings, validate_settings, store_directory, store_layout
    import json
    options = validate_settings(provider, metadata.get('subscription_settings'))
    admission_id = metadata.get('subscription_admission_id')
    if admission_id is not None and (type(admission_id) is not int or admission_id < 1):
        raise ValueError('subscription_admission_id must be a positive identifier')
    layout = store_layout(metadata.get('subscription_store_layout', 'flat'))
    directory = store_directory(path, provider, layout)
    admission = directory / f'admission-{admission_id}-{provider}' if admission_id else None
    store = directory / f'{identifier}-{provider}.json'
    key = (str(path), identifier, provider, layout, admission_id, json.dumps(options, sort_keys=True))
    if key not in _SERVICES or _SERVICES[key].client.is_closed:
        _SERVICES[key] = SubscriptionService(provider, store,
            settings=native_settings(provider, store, options, admission_path=admission))
    return _SERVICES[key]
