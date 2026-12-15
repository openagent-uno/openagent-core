"""Revisioned Markdown vault for embedding hosts using MongoDB."""

from __future__ import annotations

import re
from uuid import uuid4

from pymongo.errors import AutoReconnect, InvalidOperation

from openagent_core.contracts import ServingUnavailable

from openagent_core.dream_evidence import is_document_dream
from openagent_core.memory.document_exposure import note_sources, saw_notes
from openagent_core.memory.vault.document_store import (
    RevisionConflict,
    document_scope,
    dream_enrollment_check,
    note_path,
    recall_terms,
)
from openagent_core.memory.vault.parser import link_key, parse_note_text
from openagent_core.memory.vault.privacy import require_unprotected_execution
from openagent_core.runtime import current_run_id

from .db import MongoTransactions, check_limit, now_ms, stable_key

try:
    from openagent_core.memory.vault.document_store import lexical_form
except ImportError:
    # Runtimes before 1.2.0b1+vault.6 satisfy this distribution's pin but
    # have no lexical_form. Lowercase as it does, with every "ς" spelled "σ".
    def lexical_form(text: str) -> str:
        return text.lower().replace("ς", "σ")

PROJECTION = {"_id": 0, "path": 1, "revision": 1, "title": 1}
SCOPE_INDEX = [("tenant", 1), ("agent", 1), ("space", 1)]


class MongoDocumentVault(MongoTransactions):
    """Persistent Markdown notes and immutable, scoped revision receipts.

    Each mutation locks one logical vault space. The current note, its
    revision, links, search terms and queued maintenance share a transaction.
    """

    def __init__(self, database, authorizer, resolve_space, *, dream_queue=None):
        super().__init__(database)
        self.authorizer = authorizer
        self.resolve_space = resolve_space
        if dream_queue is not None and (
            dream_queue.database.name != self.database.name
            or dream_queue.database.client is not self.database.client
        ):
            raise ValueError("Document dreams must share the vault database and client")
        self.dream_queue = dream_queue
        self._notes = self.database["oa_vault_notes"]
        self._revisions = self.database["oa_vault_revisions"]
        self._heads = self.database["oa_vault_heads"]

    async def initialize(self):
        """Create the vault indexes before serving workers."""
        await self.check_topology()
        await self._heads.create_index(SCOPE_INDEX, unique=True)
        await self._notes.create_index([*SCOPE_INDEX, ("state", 1), ("path", 1)])
        await self._notes.create_index(
            [*SCOPE_INDEX, ("state", 1), ("updated_at_ms", -1), ("path", 1)]
        )
        await self._notes.create_index([*SCOPE_INDEX, ("links", 1), ("path", 1)])
        await self._notes.create_index(
            [*SCOPE_INDEX, ("content", "text")], default_language="none"
        )
        await self._revisions.create_index(
            [*SCOPE_INDEX, ("path", 1), ("revision", -1)], unique=True
        )
        await self._revisions.create_index(
            [("receipt", 1)],
            unique=True,
            partialFilterExpression={"receipt": {"$type": "string"}},
        )
        await self._revisions.create_index(
            [*SCOPE_INDEX, ("sources.path", 1), ("sources.revision", 1)]
        )
        if self.dream_queue is not None:
            await self.dream_queue.initialize()

    async def _scope(self, context, action):
        scope = await document_scope(
            context, action, self.authorizer, self.resolve_space
        )
        check = dream_enrollment_check(self)
        if is_document_dream(context) and check is not None:
            await check(scope)
        return scope

    async def _recheck(self, context, action, scope):
        if await self._scope(context, action) != scope:
            raise PermissionError("The selected vault space changed")

    async def _publish(self, context, scope, rows):
        await self._recheck(context, "memory.read", scope)
        await saw_notes(self, context, scope, rows)

    @staticmethod
    def _key(scope, *parts):
        return stable_key(scope["tenant"], scope["agent"], scope["space"], *parts)

    async def note_receipts(self, scope, keys):
        keys = tuple(sorted(set(keys)))
        receipts = []
        for start in range(0, len(keys), 256):
            batch = keys[start : start + 256]
            query = {
                **scope,
                "_id": {
                    "$in": [
                        self._key(scope, path, revision) for path, revision in batch
                    ]
                },
                "receipt": {"$type": "string"},
            }
            rows = await self._revisions.find(query, {"receipt": 1}).to_list()
            if len(rows) != len(batch):
                raise PermissionError("A source note revision is no longer available")
            receipts.extend(row["receipt"] for row in rows)
        return tuple(receipts)

    async def resolve_note_receipts(self, scope, tokens):
        tokens = tuple(tokens)
        rows = []
        try:
            for start in range(0, len(tokens), 256):
                query = {**scope, "receipt": {"$in": list(tokens[start : start + 256])}}
                rows.extend(
                    await self._revisions.find(
                        query, {"path": 1, "revision": 1}
                    ).to_list()
                )
        except (AutoReconnect, InvalidOperation) as error:
            raise ServingUnavailable(
                "Document revision storage is unavailable"
            ) from error
        return tuple((row["path"], row["revision"]) for row in rows)

    async def _current(self, context, path, revision=None):
        scope = await self._scope(context, "memory.read")
        query = {
            **scope,
            "path": note_path(path, allow_generated=True),
            "state": "live",
        }
        if revision is not None:
            if type(revision) is not int or not 1 <= revision < 1 << 63:
                raise ValueError("Invalid note revision")
            query["revision"] = revision
        found = await self._notes.find_one(query, {"_id": 1})
        await self._recheck(context, "memory.read", scope)
        return found is not None

    async def contains(self, context, path):
        return await self._current(context, path)

    async def is_current_revision(self, context, path, revision):
        if revision is None:
            raise ValueError("Invalid note revision")
        return await self._current(context, path, revision)

    async def read(self, context, path, *, revision=None):
        scope = await self._scope(context, "memory.read")
        path = note_path(path, allow_generated=True)
        if revision is None:
            row = await self._notes.find_one(
                {**scope, "path": path, "state": "live"},
                {**PROJECTION, "content": 1},
            )
        else:
            if type(revision) is not int or not 1 <= revision < 1 << 63:
                raise ValueError("Invalid note revision")
            row = await self._revisions.find_one(
                {
                    "_id": self._key(scope, path, revision),
                    "receipt": {"$type": "string"},
                },
                {"_id": 0, "path": 1, "revision": 1, "content": 1},
            )
        await self._publish(context, scope, [row] if row is not None else [])
        if row is None:
            raise LookupError("Note not found")
        return row

    async def _page(self, context, *, limit, after, extra=None):
        check_limit(limit, 200)
        scope = await self._scope(context, "memory.read")
        query = {**scope, "state": "live", **(extra or {})}
        if after is not None:
            query["path"] = {"$gt": note_path(after, allow_generated=True)}
        rows = (
            await self._notes.find(query, PROJECTION)
            .sort("path", 1)
            .limit(limit + 1)
            .to_list()
        )
        await self._publish(context, scope, rows[:limit])
        return rows[:limit], rows[limit - 1]["path"] if len(rows) > limit else None

    async def list_notes(self, context, *, after=None, limit=50):
        rows, cursor = await self._page(context, after=after, limit=limit)
        return {"notes": rows, "next_cursor": cursor}

    async def backlinks(self, context, path, *, after=None, limit=50):
        rows, cursor = await self._page(
            context,
            after=after,
            limit=limit,
            extra={"links": link_key(note_path(path))},
        )
        return {"paths": [row["path"] for row in rows], "next_cursor": cursor}

    async def _search(
        self, context, terms, *, limit, after=None, paginated=False, partial=False
    ):
        check_limit(limit, 200)
        scope = await self._scope(context, "memory.read")
        if not terms:
            await self._recheck(context, "memory.read", scope)
            return [], None
        query = {**scope, "state": "live", "$text": {"$search": " ".join(terms)}}
        if not partial:
            # Mongo text search matches any term by default. Explicit search
            # requires all literal words. The text index bounds candidates.
            query["$and"] = [
                {
                    "content": {
                        # Terms spell a final sigma "σ"; the text may use "ς".
                        "$regex": r"(*UCP)(?<!\w)"
                        + re.escape(term).replace("σ", "[σς]")
                        + r"(?!\w)",
                        "$options": "i",
                    }
                }
                for term in terms
            ]
        if after is not None:
            query["path"] = {"$gt": note_path(after, allow_generated=True)}
        order = (
            [("path", 1)]
            if paginated
            else [("score", {"$meta": "textScore"}), ("path", 1)]
        )
        rows = (
            await self._notes.find(
                query,
                PROJECTION,
                max_time_ms=5000,
            )
            .sort(order)
            .limit(limit + int(paginated))
            .to_list()
        )
        await self._publish(context, scope, rows[:limit])
        return [{"kind": "note", **row} for row in rows[:limit]], rows[limit - 1][
            "path"
        ] if len(rows) > limit else None

    @staticmethod
    def _search_terms(query):
        if not isinstance(query, str) or not query.strip() or len(query) > 1024:
            raise ValueError("Invalid vault search")
        # Normalize like recall terms. Case folding would turn "ß" into "ss",
        # which neither the text index nor the literal word match.
        return tuple(dict.fromkeys(re.findall(r"[^\W_]+", lexical_form(query))))

    async def search(self, context, *, query, limit=20):
        hits, _ = await self._search(context, self._search_terms(query), limit=limit)
        return {"hits": hits}

    async def search_page(self, context, *, query, limit=20, after=None):
        hits, cursor = await self._search(
            context, self._search_terms(query), limit=limit, after=after, paginated=True
        )
        return {"hits": hits, "next_cursor": cursor}

    async def recall(self, context, *, query, limit=3):
        if not isinstance(query, str) or type(limit) is not int or limit < 1:
            raise ValueError("Invalid document recall request")
        hits, _ = await self._search(
            context, recall_terms(query), limit=min(limit, 8), partial=True
        )
        return hits

    async def history(self, context, path, *, before=None, limit=50):
        check_limit(limit, 200)
        scope = await self._scope(context, "memory.read")
        query = {
            **scope,
            "path": note_path(path, allow_generated=True),
            "receipt": {"$type": "string"},
        }
        if before is not None:
            if type(before) is not int or before < 1:
                raise ValueError("Invalid revision cursor")
            query["revision"] = {"$lt": before}
        rows = (
            await self._revisions.find(query, {"path": 1, "revision": 1})
            .sort("revision", -1)
            .limit(limit + 1)
            .to_list()
        )
        await self._publish(context, scope, rows[:limit])
        revisions = [row["revision"] for row in rows[:limit]]
        return {
            "revisions": revisions,
            "next_cursor": revisions[-1] if len(rows) > limit else None,
        }

    async def maintenance_sample(self, context):
        if not is_document_dream(context):
            raise PermissionError("A document maintenance delegation is required")
        scope = await self._scope(context, "memory.read")
        pipeline = [
            {"$match": {**scope, "state": "live"}},
            {"$sort": {"updated_at_ms": -1, "path": 1}},
            {"$limit": 4},
            {
                "$project": {
                    "_id": 0,
                    "path": 1,
                    "revision": 1,
                    "excerpt": {"$substrCP": ["$content", 0, 768]},
                }
            },
        ]
        rows = await (await self._notes.aggregate(pipeline)).to_list()
        await self._publish(context, scope, rows)
        return rows

    async def write(
        self, context, path, content, *, expected_revision, before_commit=None
    ):
        path = note_path(path)
        if (
            not isinstance(content, str)
            or len(content.encode()) > 2 << 20
            or "\0" in content
        ):
            raise ValueError("Invalid Markdown content")
        parsed = parse_note_text(path, content)
        if not parsed.frontmatter_valid:
            raise ValueError("Invalid Markdown frontmatter")
        return await self._change(
            context, path, expected_revision, "write", content, parsed, before_commit
        )

    async def delete(self, context, path, *, expected_revision, before_commit=None):
        return await self._change(
            context,
            note_path(path),
            expected_revision,
            "delete",
            before_commit=before_commit,
        )

    async def forget(self, context, path, *, expected_revision):
        return await self._change(context, note_path(path), expected_revision, "forget")

    async def _change(
        self,
        context,
        path,
        expected,
        operation,
        content=None,
        parsed=None,
        before_commit=None,
    ):
        await require_unprotected_execution("Document vault")
        if (
            type(expected) is not int
            or not 0 <= expected < (1 << 63) - 1
            or (expected == 0 and operation != "write")
        ):
            raise ValueError("Invalid expected revision")
        scope = await self._scope(context, "memory.write")
        revision = expected + 1
        receipt = uuid4().hex
        seen = note_sources(scope) if parsed else ()

        async def change(session):
            await self._heads.update_one(
                {"_id": self._key(scope)},
                {"$setOnInsert": scope, "$inc": {"revision": 1}},
                upsert=True,
                session=session,
            )
            key = {"_id": self._key(scope, path)}
            current = await self._notes.find_one(
                key, {"revision": 1, "state": 1}, session=session
            )
            if (
                current is None
                and expected != 0
                or current is not None
                and (
                    current["revision"] != expected
                    or current["state"] == "forgotten"
                    or operation == "delete"
                    and current["state"] != "live"
                )
            ):
                raise RevisionConflict(
                    "Note has a conflicting revision or was forgotten"
                )
            sources = []
            for first in range(0, len(seen), 256):
                batch = seen[first : first + 256]
                valid = await self._revisions.count_documents(
                    {
                        "_id": {
                            "$in": [
                                self._key(scope, source, rev) for source, rev in batch
                            ]
                        },
                        "receipt": {"$type": "string"},
                    },
                    session=session,
                )
                if valid != len(batch):
                    raise PermissionError(
                        "A source note revision is no longer available"
                    )
                sources.extend(
                    {"path": source, "revision": rev}
                    for source, rev in batch
                    if source != path
                )
            if operation == "forget":
                await self._erase_lineage(scope, path, session)
            else:
                await self._save(
                    scope,
                    path,
                    revision,
                    context,
                    session,
                    content=content,
                    parsed=parsed,
                    sources=sources,
                    receipt=receipt,
                )
            if is_document_dream(context):
                if self.dream_queue is None:
                    raise PermissionError("Document maintenance is disabled")
                await self.dream_queue.verify_dream_write(
                    session, scope, current_run_id()
                )
            elif self.dream_queue is not None:
                await self.dream_queue.mark_changed(session, scope)
            await self._recheck(context, "memory.write", scope)
            if before_commit is not None:
                await before_commit()
            return {
                "path": path,
                "revision": revision,
                "forgotten": operation == "forget",
                "commit": receipt,
            }

        return await self.transact(change)

    async def _save(
        self,
        scope,
        path,
        revision,
        context,
        session,
        *,
        content,
        parsed,
        sources,
        receipt,
    ):
        ident = self._key(scope, path)
        note = dict(
            _id=ident,
            **scope,
            path=path,
            revision=revision,
            updated_at_ms=now_ms(),
            state="live" if parsed is not None else "deleted",
        )
        version = dict(
            _id=self._key(scope, path, revision),
            **scope,
            path=path,
            revision=revision,
            author=context.author.key,
            session_id=context.session_id,
            run_id=current_run_id(),
            sources=sources,
        )
        if parsed is not None:
            note.update(
                content=content,
                title=parsed.title,
                links=sorted(
                    {
                        link_key(link)
                        for link in parsed.outlinks
                        if len(link_key(link).encode()) <= 700
                    }
                ),
            )
            version.update(content=content, receipt=receipt)
        await self._revisions.insert_one(version, session=session)
        await self._notes.replace_one(
            {"_id": ident}, note, upsert=True, session=session
        )

    async def _erase_lineage(self, scope, root, session):
        # Mongo notes have no moves/imports. A derivative can retain bytes from
        # the first affected revision through every subsequent edit at its path.
        first_affected = {root: 0}
        pending = [root]
        while pending:
            source = pending.pop()
            pipeline = [
                {
                    "$match": {
                        **scope,
                        "sources": {
                            "$elemMatch": {
                                "path": source,
                                "revision": {"$gte": first_affected[source]},
                            }
                        },
                    }
                },
                {"$group": {"_id": "$path", "first": {"$min": "$revision"}}},
            ]
            async for edge in await self._revisions.aggregate(
                pipeline, session=session
            ):
                path, first = edge["_id"], edge["first"]
                if path not in first_affected or first < first_affected[path]:
                    first_affected[path] = first
                    pending.append(path)
        for path, first in first_affected.items():
            key = {"_id": self._key(scope, path)}
            current = await self._notes.find_one(key, {"revision": 1}, session=session)
            if current is not None and current["revision"] >= first:
                previous = await self._revisions.find_one(
                    {**scope, "path": path, "revision": {"$lt": first}},
                    session=session,
                    sort=[("revision", -1)],
                )
                if previous is not None and "content" in previous:
                    # Restoration is a new revision with an independent,
                    # surviving origin and the same provenance as that origin.
                    content = previous["content"]
                    await self._revisions.insert_one(
                        dict(
                            previous,
                            _id=self._key(scope, path, current["revision"] + 1),
                            revision=current["revision"] + 1,
                            receipt=uuid4().hex,
                        ),
                        session=session,
                    )
                    parsed = parse_note_text(path, content)
                    await self._notes.replace_one(
                        key,
                        dict(
                            **key,
                            **scope,
                            path=path,
                            revision=current["revision"] + 1,
                            updated_at_ms=now_ms(),
                            state="live",
                            content=content,
                            title=parsed.title,
                            links=sorted(
                                {
                                    link_key(link)
                                    for link in parsed.outlinks
                                    if len(link_key(link).encode()) <= 700
                                }
                            ),
                        ),
                        session=session,
                    )
                else:
                    await self._notes.replace_one(
                        key,
                        dict(
                            **key,
                            **scope,
                            path=path,
                            revision=current["revision"] + 1,
                            state="forgotten",
                        ),
                        session=session,
                    )
            upper = (1 << 63) - 1 if current is None else current["revision"]
            await self._revisions.delete_many(
                {**scope, "path": path, "revision": {"$gte": first, "$lte": upper}},
                session=session,
            )
