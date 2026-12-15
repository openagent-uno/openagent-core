"""Authorized passage retrieval for hosts that use the public document vault."""

from __future__ import annotations

import asyncio
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
import math
import re

from ...contracts import ExecutionContext
from ...dream_evidence import is_document_dream
from ..document_exposure import saw_notes
from .document_store import DocumentVault, RevisionConflict, document_scope, note_path, recall_terms
from .passages import BLOCK_ID, document_blocks, passages


@dataclass(frozen=True, slots=True)
class VaultSource:
    """A host-selected live revision. Empty block sets grant no content."""

    owner_agent: str
    space: str
    path: str
    revision: int
    block_ids: frozenset[str] | None = None

    def __post_init__(self):
        if any(not isinstance(v, str) or not v.strip() or len(v.encode()) > 200 or "\0" in v
               for v in (self.owner_agent, self.space)):
            raise ValueError("Invalid document owner or space")
        note_path(self.path, allow_generated=True)
        if type(self.revision) is not int or not 0 < self.revision < (1 << 63):
            raise ValueError("Invalid document revision")
        if self.block_ids is not None:
            if isinstance(self.block_ids, str):
                raise TypeError("Expected a collection of block identifiers")
            identifiers = frozenset(self.block_ids)
            if not all(isinstance(key, str) and BLOCK_ID.fullmatch(key) for key in identifiers):
                raise ValueError("Invalid block identifier")
            object.__setattr__(self, "block_ids", identifiers)

    @property
    def key(self):
        return self.owner_agent, self.space, self.path


SourceResolver = Callable[[ExecutionContext], Awaitable[Iterable[VaultSource]]]
Embedder = Callable[[list[str]], Awaitable[Sequence[Sequence[float] | None] | None]]


def _normalize(vector):
    if vector is None or not 1 <= len(vector) <= 16000:
        return None
    if any(isinstance(value, bool) or not isinstance(value, (float, int)) for value in vector):
        return None
    magnitude = math.hypot(*vector)
    if not math.isfinite(magnitude) or magnitude == 0:
        return None
    return [value / magnitude for value in vector]


def _record(row):
    return {field: row[field] for field in ("owner_agent", "space", "path", "revision")}


def _key(row):
    return row["owner_agent"], row["space"], row["path"]


def _fuse(rankings, limit, max_chars):
    """Fuse independently ranked channels without comparing raw score scales."""
    scores = defaultdict(float)
    candidates = {}
    for ranking in rankings:
        for rank, row in enumerate(ranking, start=1):
            scores[row["id"]] += 1 / (60 + rank)
            candidates[row["id"]] = row
    results = []
    seen = set()
    for ident in sorted(scores, key=lambda key: -scores[key]):
        row = candidates[ident]
        canonical = " ".join(row["excerpt"].casefold().split())
        if not canonical or canonical in seen:
            continue
        seen.add(canonical)
        excerpt = row["excerpt"][:max_chars]
        results.append({**_record(row), "title": row["title"], "block_id": row["block_id"],
                        "excerpt": excerpt, "score": scores[ident]})
        max_chars -= len(excerpt)
        if len(results) >= limit or max_chars <= 0:
            break
    return results


class VaultRetrieval:
    """Read a trusted set of document revisions through the caller's real identity.

    The source resolver belongs to the host. It grants an exact set of live
    documents within the execution tenant, including any shared owners.
    """

    def __init__(self, vault: DocumentVault, *, resolve_sources: SourceResolver,
                 embed: Embedder | None = None, embedding_key: str = "",
                 timeout: float = 1.5, min_similarity: float = 0.45, scan_limit: int = 512):
        if embed and (not isinstance(embedding_key, str) or not embedding_key.strip()
                      or len(embedding_key) > 256 or "\0" in embedding_key):
            raise ValueError("An embedding configuration identifier is required")
        if not math.isfinite(timeout) or timeout <= 0 or not -1 <= min_similarity <= 1:
            raise ValueError("Invalid retrieval timeout or similarity threshold")
        if type(scan_limit) is not int or not 0 <= scan_limit <= 16384:
            raise ValueError("Invalid fallback scan budget")
        self.vault = vault
        self.resolve_sources = resolve_sources
        self.embed = embed
        self.embedding_key = embedding_key
        self.timeout = timeout
        self.min_similarity = min_similarity
        self.scan_limit = scan_limit

    async def _resolve(self, context):
        if not isinstance(context, ExecutionContext) or is_document_dream(context):
            raise PermissionError("A verified, interactive document context is required")
        grants = {}
        for ref in await self.resolve_sources(context):
            if not isinstance(ref, VaultSource) or (ref.key in grants and grants[ref.key] != ref):
                raise ValueError("Ambiguous document grant")
            grants[ref.key] = ref
        for space in sorted({ref.space for ref in grants.values()}):
            async def target(_context, selected=space):
                return selected

            await document_scope(context, "memory.read", self.vault.authorizer, target)
        return grants

    async def _recheck(self, context, grants):
        if grants != await self._resolve(context):
            raise PermissionError("Authorized document sources changed during retrieval")

    def _store(self, context, grants):
        if hasattr(self.vault, "_passage_store"):
            return self.vault._passage_store(context.tenant_id, grants.values())
        return _PortableReader(self.vault, context, grants)

    async def _finish(self, context, grants, store, results):
        selected = {grants[_key(item)] for item in results}
        await store.assert_current(selected)
        await self._recheck(context, grants)
        groups = defaultdict(list)
        for item in results:
            groups[item["owner_agent"], item["space"]].append(item)
        for (owner, space), items in groups.items():
            scope = {"tenant": context.tenant_id, "agent": owner, "space": space}
            await saw_notes(self.vault, context, scope, items)
        return results

    async def read_blocks(self, context: ExecutionContext) -> list[dict]:
        """Read every selected block or fail if any required revision or block is missing."""
        grants = await self._resolve(context)
        if not grants:
            return []
        store = self._store(context, grants)
        documents = await store.documents()
        if len(documents) != len(grants):
            raise RevisionConflict("A selected document revision is unavailable")
        results = []
        for document in documents:
            selected = grants[_key(document)].block_ids
            found = set()
            for block in document_blocks(document["content"], document["title"] or ""):
                if selected is None or block.id in selected:
                    results.append({**_record(document), "block_id": block.id, "title": block.title,
                                    "text": block.text})
                    found.add(block.id)
            if selected is not None and selected != found:
                raise RevisionConflict("A selected block is unavailable")
        return await self._finish(context, grants, store, results)

    async def _vectors(self, texts):
        try:
            async with asyncio.timeout(self.timeout):
                values = await self.embed(texts)
            if values is not None and len(values) == len(texts):
                return [_normalize(value) for value in values]
        except PermissionError:
            raise
        except Exception:
            # The lexical index remains usable during provider or transport failure.
            # Cancellation and other BaseExceptions still propagate.
            pass
        return [None] * len(texts)

    async def index(self, context: ExecutionContext, limit: int = 64) -> int:
        """Embed one bounded batch of missing live passages outside the write transaction."""
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError("Invalid embedding batch size")
        grants = await self._resolve(context)
        if self.embed is None or not grants:
            return 0
        store = self._store(context, grants)
        if not hasattr(store, "pending"):
            return 0
        pending = await store.pending(self.embedding_key, limit)
        if not pending:
            return 0
        await self._recheck(context, grants)
        vectors = await self._vectors([item["search_text"] for item in pending])
        await self._recheck(context, grants)
        return await store.save(self.embedding_key, [
            (row, vector) for row, vector in zip(pending, vectors, strict=True) if vector is not None
        ])

    async def recall(self, context: ExecutionContext, query: str, *, limit: int = 8,
                     max_chars: int = 7000) -> list[dict]:
        """Rank full-text and vector matches, returning scoped excerpts with revision identity."""
        if not isinstance(query, str) or not query.strip() or "\0" in query:
            raise ValueError("A non-empty text query is required")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Invalid passage limit")
        if type(max_chars) is not int or not 1 <= max_chars <= 128000:
            raise ValueError("Invalid passage character budget")
        grants = await self._resolve(context)
        if not grants:
            return []
        store = self._store(context, grants)
        terms = recall_terms(query)
        window = min(400, max(24, limit * 4))
        if self.embed is not None and hasattr(store, "semantic"):
            sample = query if len(query) <= 8192 else query[:4096] + " " + query[-4096:]
            lexical, (vector,) = await asyncio.gather(
                store.lexical(terms, window), self._vectors([sample]))
        else:
            lexical, vector = await store.lexical(terms, window), None
        semantic = []
        if vector is not None:
            semantic = await store.semantic(self.embedding_key, vector, window,
                                            self.min_similarity, self.scan_limit)
        results = _fuse((lexical, semantic), limit, max_chars)
        return await self._finish(context, grants, store, results)


class _PortableReader:
    """Lexical fallback for vaults that expose single-space document reads."""

    def __init__(self, vault, context, grants):
        self.vault = vault
        self.context = context
        self.grants = grants

    async def _read(self, ref):
        if (ref.owner_agent != self.context.agent_id
                or ref.space != await self.vault.resolve_space(self.context)):
            raise PermissionError("This document adapter requires a single native space")
        row = await self.vault.read(self.context, ref.path)
        if row["revision"] != ref.revision:
            raise RevisionConflict("The selected document revision changed")
        return {**row, "owner_agent": ref.owner_agent, "space": ref.space}

    async def documents(self):
        return [await self._read(ref) for ref in self.grants.values()]

    async def assert_current(self, refs):
        for ref in refs:
            if (ref.space != await self.vault.resolve_space(self.context)
                    or not await self.vault.is_current_revision(self.context, ref.path, ref.revision)):
                raise RevisionConflict("The selected document revision changed")

    async def lexical(self, terms, limit):
        if not terms:
            return []
        space = await self.vault.resolve_space(self.context)
        records = await self.vault.recall(self.context, query=" ".join(terms), limit=min(limit, 8))
        candidates = []
        for item in records:
            ref = self.grants.get((self.context.agent_id, space, item["path"]))
            if ref is None or ref.revision != item["revision"]:
                continue
            row = await self._read(ref)
            for part in passages(row["content"], row["title"] or ""):
                if ref.block_ids is not None and part["block_id"] not in ref.block_ids:
                    continue
                words = Counter(re.findall(r"[^\W_]+", part["search_text"].casefold()))
                candidates.append((words, len(part["search_text"]), {**_record(row), **part}))
        # Frequencies cover only the passages of the recalled notes, so terms
        # that occur together in the matches would weigh less than a term
        # found alone. Rank by distinct query terms first; BM25 breaks ties.
        scores = _bm25([(words, size) for words, size, _ in candidates], terms)
        ranked, distinct = [], set(terms)
        for index, ((words, _, _), score) in enumerate(zip(candidates, scores)):
            if found := sum(1 for term in distinct if words[term]):
                ranked.append((-found, -score, index))
        return [{"id": index, **candidates[index][2]} for *_, index in sorted(ranked)[:limit]]


def _bm25(documents, terms, k1=1.2, b=0.75):
    """Score (term counts, length) pairs with Okapi BM25 over the given passages.

    Terms that occur in fewer passages weigh more, repeated terms saturate
    and long passages are discounted relative to the average passage.
    """
    if not documents:
        return []
    average = sum(size for _, size in documents) / len(documents)
    weights = {}
    for term in set(terms):
        frequency = sum(term in words for words, _ in documents)
        weights[term] = math.log(1 + (len(documents) - frequency + 0.5) / (frequency + 0.5))
    scores = []
    for words, size in documents:
        norm = k1 * (1 - b + b * size / average)
        scores.append(sum(weight * words[term] * (k1 + 1) / (words[term] + norm)
                          for term, weight in weights.items() if words[term]))
    return scores
