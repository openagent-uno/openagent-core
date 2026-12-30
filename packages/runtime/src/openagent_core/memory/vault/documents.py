"""Versioned Markdown notes for hosts that supply an asynchronous SQL engine."""
from __future__ import annotations

import logging
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal

from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from openagent_core.contracts import ExecutionContext
from openagent_core.memory.vault.parser import link_key, parse_note_text
from openagent_core.memory.vault.privacy import require_unprotected_execution
from openagent_core.runtime import current_run_id
from ..document_exposure import saw_notes, note_sources
from .document_dream import DocumentDreamQueue, is_document_dream
from .document_store import RevisionConflict, document_scope, dream_enrollment_check, note_path, recall_terms

# A sigma in any spelling that ends a word of an explicit search query.
_FINAL_SIGMA = re.compile(r"[σςΣ](?!\w)")
# The words of an explicit search, as PostgreSQL parses and lowercases them
# for the note index, each with its alternatives: the words at its positions
# in every spelling of the query. Every distinct word of the query as written
# is required, as plainto_tsquery requires it, so ts_rank compares the same
# number of terms. Each word is quoted as a tsquery operand, with backslashes
# and quotes doubled.
_POSTGRES_SPELLINGS = """(
    SELECT CAST(string_agg(alternatives, ' & ') AS tsquery) FROM (
        SELECT '(' || string_agg(DISTINCT chr(39) || replace(replace(spelled.lexeme,
               chr(92), chr(92) || chr(92)), chr(39), chr(39) || chr(39)) || chr(39), ' | ') || ')'
               AS alternatives
        FROM unnest(to_tsvector('simple', :query0)) AS written
        CROSS JOIN LATERAL unnest(written.positions) AS token(slot)
        JOIN (SELECT word.lexeme, place.slot FROM (VALUES {spellings}) AS spelling(query)
              CROSS JOIN LATERAL unnest(to_tsvector('simple', spelling.query)) AS word
              CROSS JOIN LATERAL unnest(word.positions) AS place(slot)) AS spelled
          ON spelled.slot = token.slot
        GROUP BY written.lexeme) AS words)"""
# Capitals that Python lowercases one way and the C library of some hosts,
# such as macOS, another, or not at all.
_DIVERGENT_CAPITALS = "Ύ Ώ ǅ ǈ ǋ ǲ"


async def _warn_without_unicode_lowercasing(connection):
    """Log when PostgreSQL full-text search here lowercases only ASCII, or capitals unlike Python."""
    encoding = await connection.scalar(sa.text(
        "SELECT pg_encoding_to_char(encoding) FROM pg_database WHERE datname = current_database()"))
    # Compare what the parser does rather than read LC_CTYPE: the result is
    # what search and recall depend on.
    same = "SELECT to_tsvector('simple', :upper) = to_tsvector('simple', :lower)"
    if encoding != "UTF8" or not await connection.scalar(sa.text(same), {"upper": "ÄΣ", "lower": "äσ"}):
        logging.getLogger(__name__).warning(
            "Vault full-text search lowercases letters beyond ASCII only in a UTF-8 PostgreSQL "
            "database whose LC_CTYPE is not C or POSIX. In this %s database, search and recall "
            "may miss words written with capitals beyond ASCII.", encoding)
    elif not await connection.scalar(sa.text(same), {
            "upper": _DIVERGENT_CAPITALS, "lower": _DIVERGENT_CAPITALS.lower()}):
        # Recall lowercases its words in Python and the indexes are lowercased
        # by PostgreSQL through the C library, which on such a host disagrees.
        logging.getLogger(__name__).warning(
            "PostgreSQL lowercases some of the capitals %s differently from Python in this "
            "database, as the C library of macOS does. Recall misses words written with them, and "
            "explicit search finds such a word only where the query and the note write it alike.",
            _DIVERGENT_CAPITALS)


@dataclass(frozen=True, slots=True)
class DocumentVaultMutation:
    """A newly applied note mutation in the host's vault transaction."""

    mutation_id: str
    context: ExecutionContext
    space: str
    path: str
    operation: Literal["create", "replace", "delete", "forget"]
    previous_revision: int
    revision: int


DocumentMutationObserver = Callable[[AsyncConnection, DocumentVaultMutation], Awaitable[None]]


metadata = sa.MetaData()


def identity_columns(*, primary_key=True):
    return (
        sa.Column("tenant", sa.String(200), primary_key=primary_key, nullable=False),
        sa.Column("agent", sa.String(200), primary_key=primary_key, nullable=False),
        sa.Column("space", sa.String(200), primary_key=primary_key, nullable=False),
        sa.Column("path", sa.String(700), primary_key=primary_key, nullable=False),
    )


notes = sa.Table("oa_vault_notes", metadata,
    sa.Column("id", sa.BigInteger().with_variant(sa.Integer, "sqlite"), primary_key=True),
    *identity_columns(primary_key=False),
    sa.UniqueConstraint("tenant", "agent", "space", "path"),
    sa.Column("revision", sa.BigInteger, nullable=False),
    sa.Column("title", sa.Text), sa.Column("content", sa.Text),
)
properties = sa.Table("oa_vault_note_properties", metadata,
    sa.Column("note_id", notes.c.id.type, sa.ForeignKey(notes.c.id, ondelete="CASCADE"), primary_key=True),
    sa.Column("revision", sa.BigInteger, nullable=False),
    sa.Column("tags", sa.JSON, nullable=False),
    sa.Column("note_type", sa.Text, nullable=False),
    sa.Column("size_bytes", sa.BigInteger, nullable=False),
)
versions = sa.Table("oa_vault_revisions", metadata, *identity_columns(),
    sa.Column("revision", sa.BigInteger, primary_key=True),
    sa.Column("content", sa.Text, nullable=False),
    sa.Column("author", sa.Text, nullable=False),
    sa.Column("session_id", sa.Text, nullable=False),
    sa.Column("run_id", sa.Text),
)
read_receipts = sa.Table("oa_vault_read_receipts", metadata, *identity_columns(),
    sa.Column("revision", sa.BigInteger, primary_key=True),
    sa.Column("token", sa.String(32), nullable=False, unique=True),
    sa.ForeignKeyConstraint(
        ["tenant","agent","space","path","revision"],
        ["oa_vault_revisions." + key for key in ("tenant","agent","space","path","revision")],
        ondelete="CASCADE"),
)
folders = sa.Table("oa_vault_folders", metadata, *identity_columns())

moves = sa.Table("oa_vault_moves", metadata, *identity_columns(),
    sa.Column("first_revision", sa.BigInteger, nullable=False),
    sa.Column("last_revision", sa.BigInteger, primary_key=True),
    sa.Column("destination", sa.String(700), nullable=False),
    sa.Column("destination_revision", sa.BigInteger, nullable=False))
sa.Index("oa_vault_move_destinations", moves.c.tenant, moves.c.agent, moves.c.space,
         moves.c.destination, moves.c.destination_revision)


links = sa.Table("oa_vault_links", metadata, *identity_columns(),
    sa.Column("target", sa.String(700), primary_key=True),
)
dependencies = sa.Table("oa_vault_derivations", metadata, *identity_columns(),
    sa.Column("revision", sa.BigInteger, primary_key=True),
    sa.Column("source_path", sa.String(700), primary_key=True),
    sa.Column("source_revision", sa.BigInteger, primary_key=True),
)
sa.Index("oa_vault_derivation_sources", dependencies.c.tenant, dependencies.c.agent,
         dependencies.c.space, dependencies.c.source_path, dependencies.c.source_revision)
sa.Index("oa_vault_backlinks", links.c.tenant, links.c.agent, links.c.space, links.c.target)


# Imported provenance is historical evidence, independent of runtime principals.
import_origins = sa.Table("oa_vault_import_origins", metadata, *identity_columns(),
    sa.Column("revision", sa.BigInteger, primary_key=True),
    sa.Column("facts", sa.Text, nullable=False),
)


async def refresh_indexes(con, key, note_id, parsed, content, *, revision=None):
    from .passage_store import refresh_passages

    await refresh_passages(con, note_id, revision, content, parsed.title if parsed else "")
    await con.execute(sa.delete(links).filter_by(**key))
    await con.execute(properties.delete().where(properties.c.note_id == note_id))
    if parsed:
        current = sa.select(notes.c.revision).where(notes.c.id == note_id).scalar_subquery()
        await con.execute(properties.insert().values(note_id=note_id, revision=current, tags=parsed.tags,
                          note_type=str(parsed.frontmatter.get("type") or ""), size_bytes=parsed.byte_size))
        targets = sorted({link_key(link) for link in parsed.outlinks if len(link_key(link).encode()) <= 700})
        if targets:
            await con.execute(sa.insert(links), [{**key, "target": target} for target in targets])
    if con.dialect.name == "sqlite":
        await con.execute(sa.text("DELETE FROM oa_vault_search WHERE rowid=:id"), {"id": note_id})
        if parsed:
            await con.execute(sa.text("INSERT INTO oa_vault_search(rowid,content) VALUES (:id,:content)"),
                              {"id": note_id, "content": content})


class SqlDocumentVault:
    """A space is one ACL domain. The host selects it from verified context.

    All notes in a space must be readable by its authorized readers. Assign
    distinct spaces to private and shared corpora. The host owns the engine.
    """

    def __init__(self, engine: AsyncEngine, authorizer,
                 resolve_space: Callable[[ExecutionContext], Awaitable[str]], *,
                 dream_queue: DocumentDreamQueue | None = None,
                 mutation_observer: DocumentMutationObserver | None = None):
        if engine.dialect.name not in {"sqlite", "postgresql"}:
            raise ValueError("Document vault requires SQLite or PostgreSQL")
        self.engine = engine
        self.authorizer = authorizer
        self.resolve_space = resolve_space
        if dream_queue is not None and dream_queue.engine is not engine:
            raise ValueError("Document dreams must share the vault transaction engine")
        self.dream_queue = dream_queue
        self.mutation_observer = mutation_observer

    async def initialize(self):
        """Install the schema during host provisioning, before starting workers."""
        from .passage_store import initialize_passages

        if self.dream_queue is not None:
            await self.dream_queue.initialize()
        async with self.engine.begin() as connection:
            from .document_history import heads, lock_head, meta as history_schema
            await connection.run_sync(metadata.create_all)
            await initialize_passages(connection)
            await connection.run_sync(history_schema.create_all)
            old_spaces = (await connection.execute(sa.select(notes.c.tenant,notes.c.agent,notes.c.space)
                .where(~sa.exists(sa.select(heads.c.head).where(heads.c.tenant==notes.c.tenant,
                         heads.c.agent==notes.c.agent,heads.c.space==notes.c.space))).distinct())).mappings().all()
            for fields in old_spaces:
                await lock_head(connection,dict(fields))
            if self.engine.dialect.name == "postgresql":
                await connection.execute(sa.text("""
                    CREATE INDEX IF NOT EXISTS oa_vault_search ON oa_vault_notes
                    USING GIN (to_tsvector('simple', content)) WHERE content IS NOT NULL
                """))
                await _warn_without_unicode_lowercasing(connection)
            else:
                await connection.execute(sa.text("""
                    CREATE VIRTUAL TABLE IF NOT EXISTS oa_vault_search USING fts5(
                        content
                    )
                """))

    async def _erase_space(self, scope, authorize, connection):
        if connection is None:
            async with self.engine.begin() as transaction:
                await self._erase_transaction(transaction, scope, authorize)
            return
        if (not isinstance(connection, AsyncConnection) or connection.engine is not self.engine
                or not connection.in_transaction()):
            raise ValueError("An active transaction from the vault engine is required")
        await self._erase_transaction(connection, scope, authorize)

    async def _erase_transaction(self, connection, scope, authorize):
        from .document_dream import clear_space_queue
        from .passage_store import delete_passages, passage_rows
        from .document_history import commits, edits, heads, lock_space

        await lock_space(connection, scope)
        await authorize()
        # The lock has started a real transaction on both drivers. Use a
        # savepoint so a caller catching an erasure failure cannot commit it.
        async with connection.begin_nested():
            ids = sa.select(notes.c.id).filter_by(**scope)
            if connection.dialect.name == "sqlite":
                search = sa.table("oa_vault_search", sa.column("rowid"))
                await connection.execute(search.delete().where(search.c.rowid.in_(ids)))
            await delete_passages(connection, passage_rows.c.note_id.in_(ids))
            await connection.execute(properties.delete().where(properties.c.note_id.in_(ids)))
            for table in (read_receipts, dependencies, links, moves, import_origins,
                          folders, versions, edits, commits, notes):
                await connection.execute(table.delete().filter_by(**scope))
            await clear_space_queue(connection, scope)
            # Retain the empty lock row, with no journal or note data attached.
            await connection.execute(heads.update().filter_by(**scope).values(head=None, serial=0))
            await authorize()

    def _passage_store(self, tenant, grants):
        from .passage_store import SqlPassageStore

        return SqlPassageStore(self.engine, tenant, grants)

    async def _scope(self, context, action):
        scope = await document_scope(context, action, self.authorizer, self.resolve_space)
        check = dream_enrollment_check(self)
        if is_document_dream(context) and check is not None:
            await check(scope)
        return scope

    async def _recheck(self, context, action, scope):
        if await self._scope(context, action) != scope:
            raise PermissionError("The selected vault space changed")

    async def note_receipts(self, scope, keys):
        """An opaque lifetime per observed revision, shared by repeats and replicas."""
        from sqlalchemy.dialects import postgresql, sqlite
        insert = postgresql.insert if self.engine.dialect.name == "postgresql" else sqlite.insert
        tokens = []
        keys = sorted(keys)
        async with self.engine.connect() as con:
            for start in range(0, len(keys), 100):
                batch = keys[start:start + 100]
                rows = await con.scalars(sa.select(read_receipts.c.token).filter_by(**scope).where(
                    sa.tuple_(read_receipts.c.path, read_receipts.c.revision).in_(batch)))
                tokens.extend(rows.all())
        if len(tokens) == len(keys):
            # The final live recheck joins every token to its surviving
            # revision just before releasing bytes to the model.
            return tuple(tokens)
        tokens.clear()
        async with self.engine.begin() as con:
            for start in range(0, len(keys), 100):
                batch = keys[start:start + 100]
                matching = sa.tuple_(versions.c.path, versions.c.revision).in_(batch)
                existing = (await con.execute(sa.select(versions.c.path, versions.c.revision)
                            .filter_by(**scope).where(matching))).all()
                if len(existing) != len(batch):
                    raise PermissionError("A source note revision is no longer available")
                await con.execute(insert(read_receipts).on_conflict_do_nothing(), [
                    {**scope, "path": path, "revision": revision, "token": uuid4().hex}
                    for path, revision in batch])
                tokens.extend((await con.scalars(sa.select(read_receipts.c.token).filter_by(**scope).where(
                    sa.tuple_(read_receipts.c.path, read_receipts.c.revision).in_(batch)))).all())
        return tuple(tokens)

    async def resolve_note_receipts(self, scope, tokens):
        # Always join the revision, including on SQLite installations where
        # foreign-key enforcement is owned by the embedding engine.
        join = versions.join(read_receipts, sa.and_(*(versions.c[k] == read_receipts.c[k]
                             for k in (*scope, "path", "revision"))))
        stmt = sa.select(versions.c.path, versions.c.revision).select_from(join).where(
            *(versions.c[k] == v for k, v in scope.items()))
        ids, rows = tuple(tokens), []
        async with self.engine.connect() as con:
            for start in range(0, len(ids), 256):
                rows.extend((await con.execute(stmt.where(read_receipts.c.token.in_(ids[start:start + 256])))).all())
        return rows

    async def procedure_reference(self, context, path):
        """Return a revision-bound handle after an authorized read."""
        scope = await self._scope(context, "memory.read")
        note = await self.read(context, path)
        token, = await self.note_receipts(scope, [(note["path"], note["revision"])])
        await self._recheck(context, "memory.read", scope)
        return token

    async def procedure_document(self, context, token):
        """Resolve only a surviving, unchanged head in the current space."""
        scope = await self._scope(context, "memory.read")
        rows = await self.resolve_note_receipts(scope, (token,))
        if len(rows) != 1:
            return None
        path, revision = rows[0]
        try:
            note = await self.read(context, path)
        except LookupError:
            return None
        await self._recheck(context, "memory.read", scope)
        return note["content"] if note["revision"] == revision else None

    async def contains(self, context, path):
        """Test membership of one live note under the same ACL as read()."""
        scope = await self._scope(context, "memory.read")
        stmt = sa.select(sa.literal(1)).select_from(notes).filter_by(
            **scope, path=note_path(path, allow_generated=True)).where(notes.c.content.is_not(None))
        async with self.engine.connect() as con:
            found = await con.scalar(stmt)
        await self._recheck(context, "memory.read", scope)
        return found is not None

    async def is_current_revision(self, context, path, revision):
        """Check a live head under the same read and audience policy as a note."""
        scope = await self._scope(context, "memory.read")
        if type(revision) is not int or not 1 <= revision < (1 << 63):
            raise ValueError("Invalid note revision")
        stmt = sa.select(notes.c.revision).filter_by(
            **scope, path=note_path(path, allow_generated=True)).where(notes.c.content.is_not(None))
        async with self.engine.connect() as con:
            current = await con.scalar(stmt)
        await self._recheck(context, "memory.read", scope)
        return current is not None and current == revision

    async def read(self, context, path, *, revision=None):
        scope = await self._scope(context, "memory.read")
        async with self.engine.connect() as con:
            stmt = sa.select(notes.c.path, notes.c.title, notes.c.content, notes.c.revision).filter_by(
                **scope, path=note_path(path, allow_generated=True)).where(notes.c.content.is_not(None))
            if revision is not None:
                if type(revision) is not int or not 1 <= revision < (1 << 63):
                    raise ValueError("Invalid note revision")
                stmt = sa.select(versions.c.path, versions.c.content, versions.c.revision).filter_by(
                    **scope, path=path, revision=revision)
            row = (await con.execute(stmt)).mappings().one_or_none()
        await self._recheck(context, "memory.read", scope)
        if row is None:
            raise LookupError("Note not found")
        await saw_notes(self, context, scope, [row])
        return dict(row)

    async def maintenance_sample(self, context):
        """Read a bounded excerpt from current revisions in the latest scoped edits."""
        from .document_history import commits, edits

        if not is_document_dream(context):
            raise PermissionError("A document maintenance delegation is required")
        scope = await self._scope(context, "memory.read")
        head_query = (sa.select(commits.c.digest).filter_by(**scope)
                      .order_by(commits.c.serial.desc()).limit(4))
        async with self.engine.connect() as con:
            heads = (await con.scalars(head_query)).all()
            if heads:
                # Limit each index range before joining current documents. A bulk
                # import can contain millions of paths in a single commit.
                pages = []
                for rank, digest in enumerate(heads):
                    page = (sa.select(edits.c.path, edits.c.present)
                            .filter_by(**scope, digest=digest).order_by(edits.c.path).limit(4).subquery())
                    pages.append(sa.select(page.c.path, sa.literal(rank).label("rank")).where(page.c.present))
                recent = sa.union_all(*pages).subquery()
                stmt = (sa.select(notes.c.path, notes.c.revision,
                                  sa.func.substr(notes.c.content, 1, 768).label("excerpt"))
                        .select_from(recent).join(notes, notes.c.path == recent.c.path)
                        .where(*(notes.c[k] == value for k, value in scope.items()), notes.c.content.is_not(None))
                        .order_by(recent.c.rank, recent.c.path))
                rows = (await con.execute(stmt)).mappings().all()
            else:
                rows = []
        await self._recheck(context, "memory.read", scope)
        sample = {}
        for row in rows:
            sample.setdefault(row["path"], dict(row))
            if len(sample) == 4:
                break
        await saw_notes(self, context, scope, sample.values())
        return list(sample.values())

    async def list_notes(self, context, *, after=None, limit=50):
        scope = await self._scope(context, "memory.read")
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("Invalid vault page size")
        stmt = sa.select(notes.c.path, notes.c.title, notes.c.revision).filter_by(**scope).where(
            notes.c.content.is_not(None))
        if after is not None:
            stmt = stmt.where(notes.c.path > note_path(after, allow_generated=True))
        async with self.engine.connect() as con:
            rows = (await con.execute(stmt.order_by(notes.c.path).limit(limit + 1))).mappings().all()
        await self._recheck(context, "memory.read", scope)
        await saw_notes(self, context, scope, rows[:limit])
        return {"notes": [dict(row) for row in rows[:limit]],
                "next_cursor": rows[limit - 1]["path"] if len(rows) > limit else None}

    async def search(self, context, *, query, limit=20):
        return await self._search(context, query=query, limit=limit, paginate=False, after=None)

    async def recall(self, context, *, query, limit=3):
        """Retrieve bounded lexical leads for a natural question in this vault space."""
        scope = await self._scope(context, "memory.read")
        if not isinstance(query, str) or type(limit) is not int or limit < 1:
            raise ValueError("Invalid document recall request")
        limit = min(limit, 8)
        terms = recall_terms(query)
        if not terms:
            return []
        postgres = self.engine.dialect.name == "postgresql"
        args = {**scope, "limit": limit}
        matches = []
        for index, term in enumerate(terms):
            key = f"term{index}"
            if postgres:
                args[key] = term
                match = f"plainto_tsquery('simple', :{key})"
                if term.endswith("σ"):
                    # The note index lowercases a capital "Σ" to "σ" but keeps
                    # a lowercase final "ς", and recall terms fold "ς" to "σ".
                    # Match a word ending in a sigma in both spellings.
                    args[key + "f"] = term[:-1] + "ς"
                    match = f"({match} || plainto_tsquery('simple', :{key}f))"
            else:
                args[key] = f'"{term}"'
                match = ":" + key
            matches.append(match)
        if postgres:
            source = "oa_vault_notes n"
            predicate = "to_tsvector('simple', n.content) @@ ({})"
            every = " && ".join(matches)
        else:
            source = "oa_vault_search JOIN oa_vault_notes n ON n.id=oa_vault_search.rowid"
            predicate = "oa_vault_search MATCH {}"
            args["every"] = " AND ".join(f'"{term}"' for term in terms)
            every = ":every"

        def scoped(match):
            return (f" FROM {source} WHERE n.tenant=:tenant AND n.agent=:agent AND n.space=:space "
                    f"AND n.content IS NOT NULL AND {predicate.format(match)}")

        # When enough documents match every term, their path order already
        # determines the top results. Buffer a small index window so a small
        # output limit does not favor scanning every path for a rare word.
        exact = ("WITH exact AS MATERIALIZED (SELECT n.path,n.title,n.revision"
                 + scoped(every) + " ORDER BY n.path LIMIT 128) "
                 "SELECT path,title,revision FROM exact ORDER BY path LIMIT :limit")
        async with self.engine.connect() as con:
            rows = (await con.execute(sa.text(exact), args)).mappings().all()
            if len(terms) > 1 and len(rows) < limit:
                # Rank documents before limiting. A per-term path cutoff can
                # discard the only note with several matches from every list.
                postings = ["SELECT n.id" + scoped(match) for match in matches]
                statement = ("WITH hits AS (" + " UNION ALL ".join(postings) + "), "
                             "scores AS (SELECT id,count(*) AS overlap FROM hits GROUP BY id) "
                             "SELECT n.path,n.title,n.revision FROM scores "
                             "JOIN oa_vault_notes n ON n.id=scores.id "
                             "ORDER BY scores.overlap DESC,n.path LIMIT :limit")
                rows = (await con.execute(sa.text(statement), args)).mappings().all()
        await self._recheck(context, "memory.read", scope)
        await saw_notes(self, context, scope, rows)
        return [{"kind":"note", **dict(row)} for row in rows]

    async def search_page(self, context, *, query, limit=20, after=None):
        """Keyset pagination of full-text matches in stable path order."""
        return await self._search(context, query=query, limit=limit, paginate=True, after=after)

    async def _search(self, context, *, query, limit, paginate, after):
        scope = await self._scope(context, "memory.read")
        if not isinstance(query, str) or not query.strip() or len(query) > 1024:
            raise ValueError("Invalid vault search")
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("Invalid vault page size")
        params = {**scope, "limit": limit + int(paginate)}
        if self.engine.dialect.name == "postgresql":
            # PostgreSQL parses and lowercases the query as it parsed and
            # lowercased the note index, so the query is bound whole and as
            # written. Python lowercases some letters differently, such as
            # "İ", a database with LC_CTYPE C lowercases only ASCII letters,
            # and the parser reads an HTML tag or comment, such as a block
            # marker, as one token that may span whitespace and that the index
            # drops: splitting the query on whitespace would turn its pieces
            # into required words. The index lowercases a capital "Σ" to "σ"
            # but keeps a lowercase final "ς", so a query with a word-final
            # sigma is also parsed with every such sigma spelled "σ" and "ς".
            # Respelling a letter moves no token boundary, so each word of the
            # query as written matches in the spelling of any of them at its
            # positions. Any other query is matched and ranked by the
            # plainto_tsquery of earlier previews.
            spellings = dict.fromkeys([query, *(_FINAL_SIGMA.sub(sigma, query) for sigma in "σς")])
            if len(spellings) == 1:
                params["query"] = query
                words = "plainto_tsquery('simple',:query)"
            else:
                for index, spelling in enumerate(spellings):
                    params[f"query{index}"] = spelling
                words = _POSTGRES_SPELLINGS.format(
                    spellings=",".join(f"(:query{index})" for index in range(len(spellings))))
            stmt = f"""
                SELECT path,title,revision FROM oa_vault_notes
                WHERE tenant=:tenant AND agent=:agent AND space=:space AND content IS NOT NULL
                AND to_tsvector('simple',content) @@ {words}
            """
            path = "path"
            rank = f"ts_rank(to_tsvector('simple',content),{words}) DESC"
        else:
            # Treat user input as terms, independent of FTS5 query syntax.
            params["query"] = " AND ".join('"' + word.replace('"', '""') + '"' for word in query.split())
            stmt = """
                SELECT n.path,n.title,n.revision FROM oa_vault_search s
                JOIN oa_vault_notes n ON n.id = s.rowid
                WHERE oa_vault_search MATCH :query AND n.tenant=:tenant AND n.agent=:agent
                AND n.space=:space AND n.content IS NOT NULL
            """
            path, rank = "n.path", "rank"
        if after is not None:
            params["after"] = note_path(after, allow_generated=True)
            stmt += f" AND {path} > :after"
        order = path if paginate else f"{rank}, {path}"
        stmt += f" ORDER BY {order} LIMIT :limit"
        async with self.engine.connect() as con:
            rows = (await con.execute(sa.text(stmt), params)).mappings().all()
        await self._recheck(context, "memory.read", scope)
        await saw_notes(self, context, scope, rows[:limit])
        result = {"hits": [{"kind": "note", **dict(row)} for row in rows[:limit]]}
        if paginate:
            result["next_cursor"] = rows[limit - 1]["path"] if len(rows) > limit else None
        return result

    async def inspect_corpus(self, context, operation, *, config=None):
        """Execute an explicit whole-space graph or quality inspection."""
        import asyncio
        from .gate import run_gate
        from .index import VaultIndex

        if operation not in {"graph", "gate", "stats"}:
            raise ValueError("Unknown vault inspection")
        scope = await self._scope(context, "memory.read")
        async with self.engine.connect() as con:
            records = (await con.execute(sa.select(notes.c.path, notes.c.content, notes.c.revision)
                       .filter_by(**scope).where(notes.c.content.is_not(None),
                           notes.c.path.not_in(("llms.txt", "_showcase/showcase.md"))))).all()

        def inspect():
            index = VaultIndex.from_documents([(r.path, r.content) for r in records])
            try:
                if operation == "gate":
                    return run_gate(index, config).to_dict()
                if operation == "stats":
                    return index.stats()
                nodes, edges = [], []
                for note in index.all_notes():
                    nodes.append({"id": note.path, "label": note.title or note.stem, "tags": note.tags})
                    targets = {index.resolve_link(link) for link in note.outlinks}
                    edges.extend({"source": note.path, "target": target} for target in sorted(targets - {None, note.path}))
                return {"nodes": nodes, "edges": edges}
            finally:
                index.close()

        result = await asyncio.to_thread(inspect)
        await self._recheck(context, "memory.read", scope)
        await saw_notes(self, context, scope, [r._mapping for r in records])
        return result

    async def backlinks(self, context, path, *, after=None, limit=50):
        """Page distinct sources that link to this vault-relative path."""
        target = link_key(note_path(path))
        scope = await self._scope(context, "memory.read")
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("Invalid vault page size")
        stmt = sa.select(links.c.path, notes.c.revision).select_from(
            links.join(notes, sa.and_(*(links.c[k] == notes.c[k] for k in (*scope, "path"))))
        ).where(links.c.target == target, *(links.c[k] == v for k, v in scope.items()))
        if after is not None:
            stmt = stmt.where(links.c.path > note_path(after, allow_generated=True))
        async with self.engine.connect() as con:
            rows = (await con.execute(stmt.order_by(links.c.path).limit(limit + 1))).mappings().all()
        await self._recheck(context, "memory.read", scope)
        await saw_notes(self, context, scope, rows[:limit])
        return {"paths": [r["path"] for r in rows[:limit]], "next_cursor": rows[limit - 1]["path"] if len(rows) > limit else None}

    async def history(self, context, path, *, before=None, limit=50):
        """Return revision metadata, newest first, for this space only."""
        scope = await self._scope(context, "memory.read")
        if type(limit) is not int or not 1 <= limit <= 200:
            raise ValueError("Invalid vault page size")
        stmt = sa.select(versions.c.revision).filter_by(**scope, path=note_path(path, allow_generated=True))
        if before is not None:
            if type(before) is not int or before < 1:
                raise ValueError("Invalid revision cursor")
            stmt = stmt.where(versions.c.revision < before)
        async with self.engine.connect() as con:
            rows = (await con.execute(stmt.order_by(versions.c.revision.desc()).limit(limit + 1))).scalars().all()
        await self._recheck(context, "memory.read", scope)
        await saw_notes(self, context, scope, [{"path": path, "revision": rev} for rev in rows[:limit]])
        return {"revisions": list(rows[:limit]), "next_cursor": rows[limit - 1] if len(rows) > limit else None}

    async def revision_origin(self, context, path, *, revision):
        """Return the separately attributed source evidence of an imported revision."""
        import json
        if type(revision) is not int or revision < 1:
            raise ValueError("Invalid note revision")
        scope = await self._scope(context, "memory.read")
        async with self.engine.connect() as con:
            facts = (await con.execute(sa.select(import_origins.c.facts).filter_by(
                **scope, path=note_path(path, allow_generated=True), revision=revision))).scalar_one_or_none()
        await self._recheck(context, "memory.read", scope)
        if facts is not None:
            await saw_notes(self, context, scope, [{"path": path, "revision": revision}])
        return json.loads(facts) if facts is not None else None

    async def write(self, context, path, content, *, expected_revision, before_commit=None):
        if not isinstance(content, str) or len(content.encode()) > 2 << 20 or "\0" in content:
            raise ValueError("Invalid Markdown content")
        operation = "create" if expected_revision == 0 else "replace"
        return await self._change(context, note_path(path), content, expected_revision,
                                  operation=operation, before_commit=before_commit)

    async def delete(self, context, path, *, expected_revision, before_commit=None):
        """Remove a note from the current corpus while retaining its revisions."""
        if expected_revision == 0:
            raise ValueError("Deleting a note requires an existing revision")
        return await self._change(context, note_path(path), None, expected_revision,
                                  operation="delete", before_commit=before_commit)

    async def forget(self, context, path, *, expected_revision):
        if expected_revision == 0:
            raise ValueError("Forgetting a note requires an existing revision")
        return await self._change(context, note_path(path), None, expected_revision, operation="forget")

    async def _change(self, context, path, content, expected, *, operation, before_commit=None):
        await require_unprotected_execution("Document vault")
        if type(expected) is not int or expected < 0 or expected >= (1 << 63) - 1:
            raise ValueError("Invalid expected revision")
        scope = await self._scope(context, "memory.write")
        erase = operation == "forget"
        from .document_history import lock_head, native_commit, redact
        async with self.engine.begin() as con:
            head = await lock_head(con, scope)
            sources = note_sources(scope) if content is not None else ()
            for start in range(0, len(sources), 256):
                batch = sources[start:start + 256]
                known = await con.scalar(sa.select(sa.func.count()).select_from(versions)
                    .filter_by(**scope).where(sa.tuple_(versions.c.path, versions.c.revision).in_(batch)))
                if known != len(batch):
                    raise PermissionError("A source revision is no longer available")
            revision = await self._apply(con,context,scope,path,content,expected,erase=erase)
            edges = [{**scope, "path": path, "revision": revision, "source_path": source_path,
                      "source_revision": source_revision} for source_path, source_revision in sources
                     if source_path != path]
            if edges:
                await con.execute(dependencies.insert(), edges)
            if erase:
                from .document_lineage import forget_derivations
                await redact(con,scope,path)
                digest = await forget_derivations(con, self, scope, head, context, path)
            else:
                digest = await native_commit(con,scope,head,context,[(path,revision,content is not None)],"Document update")
            if self.mutation_observer is not None:
                mutation = DocumentVaultMutation(uuid4().hex, context, scope["space"], path,
                                                 operation, expected, revision)
                await self.mutation_observer(con, mutation)
            await self._recheck(context, "memory.write", scope)
            if before_commit is not None:
                await before_commit()
        return {"path":path,"revision":revision,"forgotten":erase,"commit":digest}

    async def _apply(self,con,context,scope,path,content,expected,*,erase=False,historical=False,regenerate=False):
        key = {**scope,"path":path}
        parsed = parse_note_text(path, content) if content is not None else None
        if parsed and not parsed.frontmatter_valid and not historical:
            raise ValueError("Invalid Markdown frontmatter")
        revision = expected + 1
        values = {"content":content, "title":parsed.title if parsed else None, "revision":revision}
        if expected == 0:
            # ON CONFLICT is limited to this note's identity. Other database
            # errors still reach the caller and roll back the transaction.
            if self.engine.dialect.name == "postgresql":
                from sqlalchemy.dialects.postgresql import insert
            else:
                from sqlalchemy.dialects.sqlite import insert
            stmt = insert(notes).values(**key, **values).on_conflict_do_nothing(
                index_elements=list(key))
        else:
            mutable = notes.c.content.is_not(None)
            if content is not None or erase:
                saved = sa.select(versions.c.revision).filter_by(**key).exists()
                origin = sa.select(import_origins.c.revision).filter_by(**key).exists()
                mutable = sa.or_(mutable, saved, origin)
            if regenerate and path in {"llms.txt", "_showcase/showcase.md"}:
                # A fresh derivation can repopulate an erased output from live
                # source revisions. Ordinary reads/writes cannot replay it.
                mutable = sa.true()
            stmt = sa.update(notes).filter_by(**key, revision=expected).where(mutable).values(**values)
        changed = (await con.execute(stmt.returning(notes.c.id))).scalar_one_or_none()
        if changed is None:
            raise RevisionConflict("Note has a conflicting revision or was forgotten")
        if parsed:
            await con.execute(sa.insert(versions).values(**key, revision=revision, content=content,
                author=context.author.key, session_id=context.session_id, run_id=current_run_id()))
        elif erase:
            await con.execute(sa.delete(versions).filter_by(**key))
            await con.execute(sa.delete(import_origins).filter_by(**key))
        await refresh_indexes(con, key, changed, parsed, content, revision=revision)
        if is_document_dream(context):
            if self.dream_queue is None:
                raise PermissionError("Document maintenance is disabled")
            await self.dream_queue.verify_dream_write(con, scope, current_run_id())
        elif self.dream_queue is not None:
            await self.dream_queue.mark_changed(con, scope)
        return revision
