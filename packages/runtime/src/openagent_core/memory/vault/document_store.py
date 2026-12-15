"""Persistence contract for a host-owned, revisioned Markdown vault."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Iterable, Mapping
from pathlib import PurePosixPath
import re
import sys
from typing import Any, Protocol

from ...contracts import Authorizer, ExecutionContext, ResourceRef, require_authorized
from ...dream_evidence import is_document_dream
from ...runtime import current_run_id, current_runtime


class RevisionConflict(ValueError):
    """The writer's observed version is no longer current."""


class DocumentVault(Protocol):
    """A scoped vault and its immutable revision receipts.

    The host selects spaces using verified execution contexts. A revision
    receipt must become unreadable when that revision is erased.
    """

    @property
    def authorizer(self) -> Authorizer: ...

    @property
    def dream_queue(self) -> Any: ...

    async def resolve_space(self, context: ExecutionContext) -> str: ...
    async def read(self, context, path, *, revision=None): ...
    async def contains(self, context, path): ...
    async def is_current_revision(self, context, path, revision): ...
    async def write(
        self, context, path, content, *, expected_revision, before_commit=None
    ): ...
    async def delete(self, context, path, *, expected_revision, before_commit=None): ...
    async def forget(self, context, path, *, expected_revision): ...
    async def list_notes(self, context, *, after=None, limit=50): ...
    async def search(self, context, *, query, limit=20): ...
    async def search_page(self, context, *, query, limit=20, after=None): ...
    async def recall(self, context, *, query, limit=3): ...
    async def backlinks(self, context, path, *, after=None, limit=50): ...
    async def history(self, context, path, *, before=None, limit=50): ...
    async def maintenance_sample(self, context): ...
    async def note_receipts(
        self, scope: Mapping[str, str], keys: Iterable[tuple[str, int]]
    ) -> tuple[str, ...]: ...
    async def resolve_note_receipts(
        self,
        scope: Mapping[str, str],
        tokens: Iterable[str],
    ) -> tuple[tuple[str, int], ...]: ...


def resolve_document_vault(lookup: Callable[[object], Any]) -> DocumentVault | None:
    vault = lookup(DocumentVault)
    if vault is not None:
        return vault
    # Older hosts registered the concrete SQL type. If they did, the module
    # defining that type is already loaded.
    sql_module = sys.modules.get(f"{__package__}.documents")
    return lookup(sql_module.SqlDocumentVault) if sql_module is not None else None


def note_path(value: str, *, allow_generated=False) -> str:
    if allow_generated and value == "llms.txt":
        return value
    if (
        not isinstance(value, str)
        or len(value.encode()) > 700
        or "\\" in value
        or ":" in value
        or "\0" in value
        or PurePosixPath(value).suffix.lower() != ".md"
        or any(not part or part.startswith(".") for part in value.split("/"))
    ):
        raise ValueError("Expected a relative Markdown note path")
    return value


async def resolve_document_scope(
    context: ExecutionContext,
    resolve_space: Callable[[ExecutionContext], Awaitable[str]],
) -> dict[str, str]:
    from .document_jobs import check_dream_space

    if not isinstance(context, ExecutionContext):
        raise TypeError("A verified execution context is required")
    space = await resolve_space(context)
    fields = {"tenant": context.tenant_id, "agent": context.agent_id, "space": space}
    if any(
        not isinstance(value, str) or not value or len(value.encode()) > 200
        for value in fields.values()
    ):
        raise ValueError("Invalid vault space identity")
    check_dream_space(context, fields)
    return fields


async def document_scope(
    context: ExecutionContext,
    action: str,
    authorizer: Authorizer,
    resolve_space: Callable[[ExecutionContext], Awaitable[str]],
) -> dict[str, str]:
    fields = await resolve_document_scope(context, resolve_space)
    target = ResourceRef("vault-space", context.tenant_id, fields["space"])
    if is_document_dream(context):
        runtime = current_runtime()
        if (
            runtime is None
            or not current_run_id()
            or not context.deferred
            or not context.delegation_id
        ):
            raise PermissionError("A live delegated dream run is required")
        await runtime.authorize(
            context, "memory.dream", target, audience=context.audience
        )
    await require_authorized(
        authorizer, context, action, target, audience=(context.initiator,)
    )
    await require_authorized(
        authorizer, context, "memory.publish", target, audience=context.audience
    )
    return fields


def dream_enrollment_check(vault):
    queue = getattr(vault, "dream_queue", None)
    return getattr(queue, "require_enrollment", None)


async def require_dream_run_enrollment(runtime, context):
    vault = resolve_document_vault(runtime.service)
    check = dream_enrollment_check(vault)
    if check is not None:
        from .document_jobs import check_dream_space

        scope = {
            "tenant": context.tenant_id,
            "agent": context.agent_id,
            "space": await vault.resolve_space(context),
        }
        check_dream_space(context, scope)
        await check(scope)


def recall_terms(query: str) -> list[str]:
    # Bound work even for an unstructured prompt. Questions on either end
    # remain eligible when the host has no dedicated query selector.
    sample = query if len(query) <= 8192 else query[:4096] + " " + query[-4096:]
    words = re.findall(r"[^\W_]+", sample.casefold())
    # Interrogatives and common conversational glue rarely identify notes.
    # Single-character tokens still work through explicit vault search.
    stop = {
        "the",
        "and",
        "that",
        "this",
        "which",
        "where",
        "when",
        "what",
        "how",
        "you",
        "your",
        "are",
        "can",
        "could",
        "have",
        "with",
        "for",
        "from",
        "would",
        "please",
        "tell",
        "about",
        "che",
        "cosa",
        "come",
        "dove",
        "quale",
        "quali",
        "quando",
        "con",
        "per",
        "una",
        "uno",
        "dei",
        "del",
        "della",
        "delle",
        "degli",
        "nel",
        "nella",
        "sono",
        "puoi",
        "sapere",
        "vorrei",
        "mio",
        "mia",
        "miei",
        "mie",
        "nostro",
        "nostra",
        "ho",
        "alla",
        "la",
        "il",
        "le",
        "lo",
        "gli",
        "un",
        "in",
        "di",
        "da",
        "al",
        "su",
        "si",
        "mi",
        "perché",
        "is",
        "it",
        "on",
        "of",
        "to",
        "at",
        "or",
        "be",
        "we",
        "us",
        "my",
        "me",
        "if",
        "as",
        "do",
        "an",
        "by",
        "so",
        "am",
    }
    words = [w for w in words if 2 <= len(w) <= 64 and w not in stop]
    # Alternate ends to keep both subject and trailing question in the term
    # budget. Exact terms are always bound parameters, never FTS operators.
    terms = []
    for left, right in zip(words, reversed(words)):
        for term in (left, right):
            if term not in terms and len(terms) < 12:
                terms.append(term)
        if len(terms) == 12:
            break
    return terms
