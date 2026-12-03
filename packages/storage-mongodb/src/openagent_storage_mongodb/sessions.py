"""Authorized session, transcript and document lineage queries."""

from __future__ import annotations

import re

from pymongo import ReturnDocument

from openagent_core.contracts import IdempotencyConflict, SessionRef, canonical_json
from openagent_core.provider_history import ProviderHistoryMessage

from .db import check_limit, decode_cursor, encode_cursor, now_ms, principal_keys


def _wire(row):
    ref = SessionRef(row["authority"], row["tenant"], row["agent"], row["id"])
    return dict(
        session_ref=ref.token,
        session_id=row["id"],
        agent_id=row["agent"],
        title=row["title"],
        archived=row["archived"],
        status="archived" if row["archived"] else "active",
        kind="chat",
        origin="native",
        parent_session_id=row["parent_id"],
        root_session_id=row["root_id"],
        created_at_ms=row["created_at_ms"],
        updated_at_ms=row["updated_at_ms"],
        last_activity_at_ms=row["last_activity_at_ms"],
    )


def _message_view(row):
    body = row["body"]
    return dict(
        id=row["id"],
        run_id=row["run_id"],
        sequence=row["sequence"],
        role=row["role"],
        status=row["status"],
        author_kind=row["author_kind"],
        author_principal_id=row["author"],
        created_at_ms=row["created_at_ms"],
        text=body if isinstance(body, str) else canonical_json(body),
        content_json=None,
        tool_call_id=row["call_id"],
    )


class MongoSessions:
    def _boundary(self, reference, context):
        if (
            reference.authority,
            reference.tenant_id,
            reference.agent_id,
            context.agent_id,
        ) != (
            context.authority.authority,
            context.tenant_id,
            self.agent_id,
            self.agent_id,
        ):
            raise PermissionError("Foreign session reference")

    async def _session(self, ident, context, session=None, *, write=False):
        row = await self._sessions.find_one(self._identity(ident), session=session)
        if row is None or row.get("purged"):
            raise LookupError(ident)
        if (
            context.agent_id != self.agent_id
            or row["tenant"] != context.tenant_id
            or row["authority"] != context.authority.authority
            or not set(principal_keys(context)).issubset(row["participants"])
            or write
            and row["owner_id"] != context.authority.key
        ):
            raise PermissionError("Session unavailable")
        return row

    async def _ensure_session(
        self, ident, context, session, *, title=None, parent=None, strict=False
    ):
        if context.agent_id != self.agent_id:
            raise PermissionError("Foreign agent")
        key = self._identity(ident)
        row = await self._sessions.find_one(key, session=session)
        if row is not None:
            if row.get("purged"):
                raise IdempotencyConflict("Session was permanently removed")
            row = await self._session(ident, context, session)
            if strict:
                raise IdempotencyConflict("Session ID already exists")
            return row
        root = None
        if parent is not None:
            self._boundary(parent, context)
            ancestor = await self._session(parent.session_id, context, session)
            root = ancestor["root_id"] or ancestor["id"]
        stamp = now_ms()
        row = dict(
            **key,
            id=ident,
            tenant=context.tenant_id,
            authority=context.authority.authority,
            owner_id=context.authority.key,
            participants=principal_keys(context),
            title=title,
            archived=False,
            parent_id=parent.session_id if parent else None,
            root_id=root,
            ordinal=0,
            sequence=-1,
            created_at_ms=stamp,
            updated_at_ms=stamp,
            last_activity_at_ms=stamp,
        )
        await self._sessions.insert_one(row, session=session)
        return row

    async def check_session_access(self, context, ident):
        try:
            await self._session(ident, context)
        except LookupError:
            pass  # Submission may create the session.

    async def require_artifact_origin(self, context, session_id, run_id):
        await self._session(session_id, context)
        if run_id is not None:
            row = await self._run(run_id)
            self._check_run(row, context, require_session=False)
            if row["session_id"] != session_id:
                raise LookupError("Artifact origin is unavailable")

    async def create_session(self, reference, context, *, title, parent=None):
        self._boundary(reference, context)

        async def create(session):
            return _wire(
                await self._ensure_session(
                    reference.session_id,
                    context,
                    session,
                    title=title,
                    parent=parent,
                    strict=True,
                )
            )

        return await self.transact(create)

    async def _list_sessions(
        self, context, *, include_archived, limit, cursor, agent_id, query=None
    ):
        if context.agent_id != self.agent_id or agent_id not in (None, self.agent_id):
            raise PermissionError("Foreign agent")
        check_limit(limit, 100)
        stamp, ident = decode_cursor(cursor, int, str)
        members = principal_keys(context)
        scope = {
            "agent": self.agent_id,
            "tenant": context.tenant_id,
            "authority": context.authority.authority,
            "participants": {"$all": members},
        }
        if not include_archived:
            scope["archived"] = False
        if stamp is not None:
            scope["$or"] = [
                {"last_activity_at_ms": {"$lt": stamp}},
                {"last_activity_at_ms": stamp, "id": {"$lt": ident}},
            ]
        order = {"last_activity_at_ms": -1, "id": -1}
        pipeline = [{"$match": scope}, {"$sort": order}]
        if query is not None:
            match_text = {"$regex": re.escape(query), "$options": "i"}
            pipeline += [
                {
                    "$lookup": {
                        "from": self._messages.name,
                        "localField": "id",
                        "foreignField": "session_id",
                        "pipeline": [
                            {
                                "$match": {
                                    "agent": self.agent_id,
                                    "tenant": context.tenant_id,
                                    "members": {"$all": members},
                                    "role": {"$in": ["user", "assistant"]},
                                    "body": match_text,
                                }
                            },
                            {"$limit": 1},
                            {"$project": {"_id": 1}},
                        ],
                        "as": "matches",
                    }
                },
                {
                    "$match": {
                        "$or": [{"title": match_text}, {"matches.0": {"$exists": True}}]
                    }
                },
            ]
        pipeline.append({"$limit": limit + 1})
        rows = await (
            await self._sessions.aggregate(pipeline, maxTimeMS=5000)
        ).to_list()
        page = rows[:limit]
        return dict(
            sessions=list(map(_wire, page)),
            next_cursor=encode_cursor(page[-1]["last_activity_at_ms"], page[-1]["id"])
            if len(rows) > limit
            else None,
        )

    async def list_sessions(
        self, context, *, include_archived, limit, cursor=None, agent_id=None
    ):
        return await self._list_sessions(
            context,
            include_archived=include_archived,
            limit=limit,
            cursor=cursor,
            agent_id=agent_id,
        )

    async def search_sessions(
        self, context, *, query, limit, cursor=None, agent_id=None
    ):
        if not isinstance(query, str) or not query.strip() or len(query) > 512:
            raise ValueError("Invalid session search")
        page = await self._list_sessions(
            context,
            include_archived=False,
            limit=limit,
            cursor=cursor,
            agent_id=agent_id,
            query=query.strip(),
        )
        return dict(page, index={"kind": "canonical", "complete": True})

    async def read_session(self, reference, context, *, limit, cursor=None):
        self._boundary(reference, context)
        check_limit(limit, 100)
        (after,) = decode_cursor(cursor, int)

        async def read(session):
            row = await self._session(reference.session_id, context, session)
            rows = (
                await self._messages.find(
                    {
                        "agent": self.agent_id,
                        "tenant": context.tenant_id,
                        "session_id": reference.session_id,
                        "members": {"$all": principal_keys(context)},
                        "sequence": {"$gt": after if after is not None else -1},
                    },
                    session=session,
                )
                .sort("sequence", 1)
                .limit(limit + 1)
                .to_list()
            )
            page = rows[:limit]
            return dict(
                session=_wire(row),
                messages=list(map(_message_view, page)),
                next_cursor=encode_cursor(page[-1]["sequence"])
                if len(rows) > limit
                else None,
            )

        return await self.transact(read)

    async def _edit_session(self, reference, context, **fields):
        self._boundary(reference, context)

        async def edit(session):
            row = await self._session(
                reference.session_id, context, session, write=True
            )
            updated = await self._sessions.find_one_and_update(
                {"_id": row["_id"]},
                {"$set": fields, "$max": {"updated_at_ms": now_ms()}},
                return_document=ReturnDocument.AFTER,
                session=session,
            )
            return _wire(updated)

        return await self.transact(edit)

    async def rename_session(self, reference, context, *, title):
        if not isinstance(title, str) or not title.strip() or len(title) > 240:
            raise ValueError("Invalid session title")
        return await self._edit_session(reference, context, title=title.strip())

    async def archive_session(self, reference, context):
        return await self._edit_session(reference, context, archived=True)

    async def restore_session(self, reference, context):
        return await self._edit_session(reference, context, archived=False)

    async def purge_session(self, reference, context):
        self._boundary(reference, context)

        async def purge(session):
            row = await self._session(
                reference.session_id, context, session, write=True
            )
            if not row["archived"]:
                raise ValueError("Archive session before purging")
            scope = {"agent": self.agent_id, "session_id": reference.session_id}
            if await self._runs.find_one(
                {**scope, "status": {"$in": ["queued", "running"]}}, session=session
            ):
                raise ValueError("Active runs prevent purging")
            await self._sessions.replace_one(
                {"_id": row["_id"]},
                dict(_id=row["_id"], agent=self.agent_id, purged=True),
                session=session,
            )
            # Preserve only the non-reusable identities. Remove all associated
            # transcript and tool payloads before committing the tombstone.
            await self._keys.update_many(
                scope,
                {
                    "$unset": {"reservation": "", "session_id": ""},
                    "$set": {"retired": True},
                },
                session=session,
            )
            for collection in (self._events, self._messages, self._calls, self._runs):
                await collection.delete_many(scope, session=session)

        await self.transact(purge)

    async def read_tool_invocation(self, reference, selector, context):
        return await self._saved_tool(reference, selector, context, binding_only=False)

    async def read_tool_invocation_binding(self, reference, selector, context):
        return await self._saved_tool(reference, selector, context, binding_only=True)

    async def _saved_tool(self, reference, selector, context, *, binding_only):
        self._boundary(reference, context)
        if reference.session_id != context.session_id:
            raise PermissionError("Invocation must belong to the verified session")
        if (
            not isinstance(selector, str)
            or not 1 <= len(selector) <= 512
            or any(ord(value) < 32 for value in selector)
        ):
            raise ValueError("Invalid tool invocation identifier")

        async def read(session):
            await self._session(reference.session_id, context, session)
            rows = (
                await self._calls.find(
                    {
                        "agent": self.agent_id,
                        "tenant": context.tenant_id,
                        "session_id": reference.session_id,
                        "members": {"$all": principal_keys(context)},
                        "$or": [
                            {"invocation_id": selector},
                            {"call_id": selector},
                            {"intent.binding.provider_call_id": selector},
                        ],
                    },
                    session=session,
                )
                .limit(2)
                .to_list()
            )
            if not rows:
                raise LookupError("Tool invocation not found in this session")
            if len(rows) != 1:
                raise ValueError(
                    "Tool invocation identifier is ambiguous; use the invocation id"
                )
            row = rows[0]
            if binding_only:
                return {
                    "run_id": row["run_id"],
                    "binding": {"tool_ref": row["intent"]["binding"].get("tool_ref")},
                }
            result, error = row.get("result"), row.get("error")
            status = (
                "error"
                if error is not None
                or (isinstance(result, dict) and result.get("isError"))
                else "success"
            )
            return dict(
                id=row["invocation_id"],
                run_id=row["run_id"],
                tool_call_id=row["call_id"],
                session_id=reference.session_id,
                binding=row["intent"]["binding"],
                arguments=row["intent"]["arguments"],
                result=result,
                error=error,
                status=status if row["finished"] else "running",
            )

        return await self.transact(read)

    async def bind_document_sources(self, context, run_id, source_ids):
        if not source_ids or any(
            not isinstance(token, str) or len(token) != 32 for token in source_ids
        ):
            raise ValueError("Invalid document receipt")

        async def bind(session):
            row = await self._owned(run_id, session)
            self._check_run(row, context)
            if row["status"] != "running":
                raise PermissionError(
                    "Document provenance requires an admitted running turn"
                )
            sources = sorted(set(row["document_sources"]).union(source_ids))
            if len(sources) > 2048:
                raise PermissionError(
                    "Document provenance exceeds the admitted turn budget"
                )
            await self._update_run(row, {"document_sources": sources}, session)

        await self.transact(bind)

    def _source_scope(self, context, **scope):
        if context.agent_id != self.agent_id:
            raise PermissionError("Foreign agent")
        return {
            "agent": self.agent_id,
            "tenant": context.tenant_id,
            "authority": context.authority.authority,
            "document_sources.0": {"$exists": True},
            **scope,
        }

    async def document_source_runs(self, context, session_id):
        rows = (
            await self._runs.find(
                self._source_scope(context, session_id=session_id),
                {"id": 1},
            )
            .limit(2049)
            .to_list()
        )
        return tuple(row["id"] for row in rows)

    async def document_sources(self, context, *, run_id=None, session_id=None):
        if (run_id is None) == (session_id is None):
            raise ValueError("Expected one document-history selector")
        key = {"id": run_id} if run_id is not None else {"session_id": session_id}
        pipeline = [
            {"$match": self._source_scope(context, **key)},
            {"$unwind": "$document_sources"},
            {"$group": {"_id": "$document_sources"}},
            {"$limit": 2049},
        ]
        return tuple(
            [
                row["_id"]
                async for row in await self._runs.aggregate(pipeline, maxTimeMS=5000)
            ]
        )

    async def check_dream_session(self, reference, context):
        self._boundary(reference, context)
        await self._session(reference.session_id, context)

    async def dream_evidence_receipt(self, run_id):
        self._identity(run_id)
        row = await self._events.find_one(
            {"agent": self.agent_id, "run_id": run_id, "kind": "run.dream.evidence"},
            {"payload": 1},
            sort=[("cursor", 1)],
        )
        return row["payload"] if row is not None else None

    async def dream_session_activity(
        self, reference, context, *, since_ms, limit, run_ids=None
    ):
        from openagent_core.dream_evidence import (
            CANDIDATE_RUNS,
            EVENT_KINDS,
            EVENTS_PER_RUN,
            MESSAGE_CHARS,
            MESSAGES_PER_RUN,
        )

        check_limit(limit, 8)
        if type(since_ms) is not int:
            raise ValueError("Invalid activity query")
        if run_ids is not None and (
            not isinstance(run_ids, tuple)
            or len(run_ids) > limit
            or any(not isinstance(item, str) for item in run_ids)
        ):
            raise ValueError("Invalid activity selection")
        self._boundary(reference, context)

        async def read(session):
            await self._session(reference.session_id, context, session)
            scope = {
                "agent": self.agent_id,
                "tenant": context.tenant_id,
                "session_id": reference.session_id,
            }
            if run_ids is not None:
                scope["id"] = {"$in": list(run_ids)}
            recent = (
                await self._runs.find(
                    scope,
                    {"id": 1, "members": 1, "status": 1, "finished_at_ms": 1},
                    session=session,
                )
                .sort("ordinal", -1)
                .limit(CANDIDATE_RUNS)
                .to_list()
            )
            members = set(principal_keys(context))
            visible = [
                row
                for row in recent
                if row.get("finished_at_ms") is not None
                and row["finished_at_ms"] >= since_ms
                and len(row["id"].encode()) <= 200
                and members.issubset(row["members"])
            ]
            page = []
            for row in visible[:limit]:
                source = {"agent": self.agent_id, "run_id": row["id"]}
                messages = (
                    await self._messages.find(
                        source,
                        {"role": 1, "status": 1, "body": 1},
                        session=session,
                    )
                    .sort("sequence", -1)
                    .limit(MESSAGES_PER_RUN)
                    .to_list()
                )
                events = (
                    await self._events.find(
                        source,
                        {"kind": 1, "payload.status": 1},
                        session=session,
                    )
                    .sort("cursor", -1)
                    .limit(EVENTS_PER_RUN)
                    .to_list()
                )
                page.append(
                    dict(
                        run_id=row["id"],
                        status=row["status"],
                        finished_at_ms=row["finished_at_ms"],
                        messages=[
                            {
                                "role": message["role"],
                                "excerpt": message["body"][:MESSAGE_CHARS],
                            }
                            for message in reversed(messages)
                            if message["role"] in {"user", "assistant"}
                            and message["status"] == "complete"
                            and isinstance(message["body"], str)
                        ],
                        events=[
                            {
                                "kind": event["kind"],
                                "outcome": event["payload"]["status"]
                                if event["kind"] == "tool.completed"
                                and event.get("payload", {}).get("status")
                                in {"success", "error"}
                                else None,
                            }
                            for event in reversed(events)
                            if event["kind"] in EVENT_KINDS
                        ],
                    )
                )
            return page

        return await self.transact(read)

    async def provider_history(self, context, run_id, *, limit, max_bytes):
        check_limit(limit, 128)
        check_limit(max_bytes, 65536)

        async def read(session):
            await self._session(context.session_id, context, session)
            current = await self._run(run_id, session)
            self._check_run(current, context)
            if current["worker"] != self.worker or current["status"] != "running":
                raise PermissionError(
                    "Provider history requires the current admitted turn"
                )
            rows = (
                self._messages.find(
                    {
                        "agent": self.agent_id,
                        "tenant": context.tenant_id,
                        "session_id": context.session_id,
                        "ordinal": {"$lt": current["ordinal"]},
                        "members": {"$all": principal_keys(context)},
                        "role": {"$in": ["user", "assistant"]},
                        "status": "complete",
                        "body": {"$type": "string"},
                    },
                    {"role": 1, "body": 1, "run_id": 1},
                    session=session,
                )
                .sort([("ordinal", -1), ("sequence", -1)])
                .limit(limit)
            )
            history = []
            remaining = max_bytes
            async for row in rows:
                size = len(row["body"].encode())
                if size > remaining:
                    break
                remaining -= size
                history.append(
                    ProviderHistoryMessage(row["role"], row["body"], row["run_id"])
                )
            return tuple(reversed(history))

        return await self.transact(read)
