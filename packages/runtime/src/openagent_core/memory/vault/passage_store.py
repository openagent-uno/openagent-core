"""SQL passage projections derived from the live document revision."""

from __future__ import annotations

from itertools import islice
import json
import math

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql, sqlite

from .documents import notes, metadata
from .document_store import RevisionConflict
from .passages import passages


passage_rows = sa.Table(
    "oa_vault_passages", metadata,
    sa.Column("id", notes.c.id.type, primary_key=True),
    sa.Column("note_id", notes.c.id.type, sa.ForeignKey(notes.c.id, ondelete="CASCADE"), nullable=False),
    sa.Column("revision", sa.BigInteger, nullable=False),
    sa.Column("ordinal", sa.Integer, nullable=False),
    sa.Column("block_id", sa.String(128), nullable=False),
    sa.Column("title", sa.Text, nullable=False),
    sa.Column("excerpt", sa.Text, nullable=False),
    sa.Column("search_text", sa.Text, nullable=False),
    sa.UniqueConstraint("note_id", "ordinal"),
)

embeddings = sa.Table(
    "oa_vault_embeddings", metadata,
    sa.Column("passage_id", notes.c.id.type, sa.ForeignKey(passage_rows.c.id, ondelete="CASCADE"),
              primary_key=True),
    sa.Column("model", sa.String(256), primary_key=True),
    sa.Column("dims", sa.Integer, nullable=False),
    sa.Column("embedding", sa.JSON().with_variant(postgresql.ARRAY(sa.REAL), "postgresql"),
              nullable=False),
)


# PostgreSQL stores the lexemes of every passage in a tsvector column,
# ``lexemes``, which the statement that writes the passage fills. Ranking reads
# them instead of parsing each authorized passage on every recall. The text is
# normalized like the query terms (document_store.lexical_form): 'simple'
# lowercases a capital "Σ" to "σ" but keeps a lowercase final "ς".
_LEXEMES = "to_tsvector('simple', translate({}, 'ς', 'σ'))"
_POSTGRES_INSERT = sa.text(f"""
    INSERT INTO oa_vault_passages(note_id, revision, ordinal, block_id, title, excerpt,
                                  search_text, lexemes)
    VALUES (:note_id, :revision, :ordinal, :block_id, :title, :excerpt, :search_text,
            {_LEXEMES.format(":search_text")})
""")


async def delete_passages(connection, match):
    # Some SQLite hosts disable FK enforcement, so explicitly remove vectors.
    previous = sa.select(passage_rows.c.id).where(match)
    await connection.execute(embeddings.delete().where(embeddings.c.passage_id.in_(previous)))
    await connection.execute(passage_rows.delete().where(match))


async def refresh_passages(connection, note_id, revision, content, title):
    await delete_passages(connection, passage_rows.c.note_id == note_id)
    if content is None:
        return
    if revision is None:
        revision = await connection.scalar(sa.select(notes.c.revision).where(notes.c.id == note_id))
    insert = _POSTGRES_INSERT if connection.dialect.name == "postgresql" else passage_rows.insert()
    rows = enumerate(passages(content, title))
    while batch := list(islice(rows, 128)):
        await connection.execute(insert, [
            {"note_id": note_id, "revision": revision, "ordinal": ordinal, **item}
            for ordinal, item in batch
        ])


async def initialize_passages(connection):
    """Install full-text search and backfill notes that predate passage indexing."""
    if connection.dialect.name == "postgresql":
        # Ranking reads the stored lexemes of the authorized passages and no
        # text index. Earlier previews created an expression GIN index that no
        # statement reads any longer but every passage write maintained.
        await connection.execute(sa.text("DROP INDEX IF EXISTS oa_vault_passage_search"))
        columns = await connection.run_sync(
            lambda sync: {column["name"] for column in sa.inspect(sync).get_columns("oa_vault_passages")})
        if "lexemes" not in columns:
            # A nullable column without a default is added without rewriting
            # the table. ALTER TABLE locks the table exclusively until commit
            # even when the column exists, so it runs only when the column
            # was missing. Concurrent initializers can all find it missing
            # once the index above is gone: the first adds it, and IF NOT
            # EXISTS lets the others, which wait for its commit, skip it.
            await connection.execute(sa.text(
                "ALTER TABLE oa_vault_passages ADD COLUMN IF NOT EXISTS lexemes tsvector"))
        # Passages written before this column, or by an earlier version during
        # a rolling upgrade, have none. Ranking derives their lexemes from the
        # text until they are stored, so this is a one-time cost, not a
        # condition for correct results. Once every passage has its lexemes,
        # the statement only scans the table.
        await connection.execute(sa.text(
            f"UPDATE oa_vault_passages SET lexemes={_LEXEMES.format('search_text')} "
            "WHERE lexemes IS NULL"))
    else:
        await connection.execute(sa.text("""
            CREATE VIRTUAL TABLE IF NOT EXISTS oa_vault_passage_fts
            USING fts5(search_text, content='oa_vault_passages', content_rowid='id')
        """))
        await connection.execute(sa.text("""
            CREATE TRIGGER IF NOT EXISTS oa_vault_passage_insert AFTER INSERT ON oa_vault_passages
            BEGIN
                INSERT INTO oa_vault_passage_fts(rowid, search_text) VALUES (new.id, new.search_text);
            END
        """))
        await connection.execute(sa.text("""
            CREATE TRIGGER IF NOT EXISTS oa_vault_passage_delete AFTER DELETE ON oa_vault_passages
            BEGIN
                INSERT INTO oa_vault_passage_fts(oa_vault_passage_fts, rowid, search_text)
                VALUES ('delete', old.id, old.search_text);
            END
        """))
    cursor = 0
    missing = sa.select(notes.c.id, notes.c.revision, notes.c.content, notes.c.title).where(
        notes.c.content.is_not(None),
        ~sa.exists(sa.select(passage_rows.c.id).where(
            passage_rows.c.note_id == notes.c.id, passage_rows.c.revision == notes.c.revision)),
    ).order_by(notes.c.id).limit(16).with_for_update()
    while batch := (await connection.execute(missing.where(notes.c.id > cursor))).all():
        for row in batch:
            await refresh_passages(connection, row.id, row.revision, row.content, row.title or "")
        cursor = batch[-1].id


# The trusted resolver supplies the entire grant set in one bound parameter.
# Apply block permissions to both candidate sets before ranking or limiting.
_POSTGRES_GRANTS = """
    SELECT * FROM jsonb_to_recordset(CAST(:grants AS jsonb)) AS allowed(
        owner_agent text, space text, path text, revision bigint, blocks jsonb)
"""
_SQLITE_GRANTS = """
    SELECT json_extract(value,'$.owner_agent') AS owner_agent,
           json_extract(value,'$.space') AS space, json_extract(value,'$.path') AS path,
           json_extract(value,'$.revision') AS revision, json_extract(value,'$.blocks') AS blocks
    FROM json_each(:grants)
"""
# Each grant names one note, found through the unique note key, so the work
# follows the grants. Left to choose, SQLite reads the tenant's notes first and
# scans every grant for each of them; CROSS JOIN keeps the grants in its outer
# loop. A generic PostgreSQL plan assumes a hundred grants whatever their
# number and may scan the whole note table where a custom plan looks each note
# up. The LIMIT, which the unique key makes redundant, keeps the lookup a
# subquery run for each grant under both.
_NOTE_KEY = """
    n.tenant=:tenant AND n.agent=g.owner_agent AND n.space=g.space AND n.path=g.path
    AND n.revision=g.revision AND n.content IS NOT NULL
"""
_POSTGRES_NOTES = f"""
    FROM allowed g CROSS JOIN LATERAL (
        SELECT * FROM oa_vault_notes n WHERE {_NOTE_KEY} LIMIT 1) n
"""
_SQLITE_NOTES = f"FROM allowed g CROSS JOIN oa_vault_notes n ON {_NOTE_KEY}"
_HIT = "p.id, n.agent AS owner_agent, n.space, n.path, n.revision, p.block_id, p.title, p.excerpt"


def _params(tenant, grants):
    items = []
    for ref in grants:
        item = dict(owner_agent=ref.owner_agent, space=ref.space, path=ref.path, revision=ref.revision)
        if ref.block_ids is not None:
            item["blocks"] = sorted(ref.block_ids)
        items.append(item)
    return {"tenant": tenant, "grants": json.dumps(items, separators=(",", ":"))}


class SqlPassageStore:
    """Read and index only the live passages authorized for this operation."""

    def __init__(self, engine, tenant, grants):
        self.engine = engine
        self.params = _params(tenant, grants)
        self.postgres = engine.dialect.name == "postgresql"
        self.cte = "WITH allowed AS (" + (_POSTGRES_GRANTS if self.postgres else _SQLITE_GRANTS) + ") "
        self.notes = _POSTGRES_NOTES if self.postgres else _SQLITE_NOTES
        member = ("g.blocks ? p.block_id" if self.postgres
                  else "p.block_id IN (SELECT value FROM json_each(g.blocks))")
        self.join = self.notes + """
            JOIN oa_vault_passages p ON p.note_id=n.id AND p.revision=n.revision
        """ + f" AND (g.blocks IS NULL OR {member}) "

    async def _rows(self, query, **params):
        async with self.engine.connect() as con:
            return (await con.execute(sa.text(self.cte + query), {**self.params, **params})).mappings().all()

    async def documents(self):
        return await self._rows(
            "SELECT n.agent AS owner_agent, n.space, n.path, n.revision, n.title, n.content "
            + self.notes + " ORDER BY n.agent, n.space, n.path"
        )

    async def assert_current(self, refs):
        if not refs:
            return
        query = self.cte + "SELECT count(*) " + self.notes
        async with self.engine.connect() as con:
            count = await con.scalar(sa.text(query), _params(self.params["tenant"], refs))
        if count != len(refs):
            raise RevisionConflict("The selected document revision changed")

    async def lexical(self, terms, limit, budget=24):
        """Rank the passages containing any of the first ``budget`` usable terms.

        ``terms`` are candidates in priority order. A candidate is usable only
        if it occurs in a passage authorized for this operation, so words that
        match nothing here, or only other tenants, documents or blocks, never
        take a place in the budget.
        """
        if not terms:
            return []
        if not self.postgres:
            # Select the terms over the same grants, then let FTS5 rank the
            # matches with Okapi BM25. Terms are bound as quoted phrases.
            # FTS5 finds the matches of every tenant. Joining each match to
            # the grants would read all of them again for every match.
            # Instead each match is looked up among the ids of the authorized
            # passages, which SQLite collects once per statement, driven by
            # the grants, into an index.
            granted = f"m.id IN (SELECT p.id {self.join})"
            select = f"""
                , pool AS (SELECT key AS priority, value AS term FROM json_each(:pool))
                SELECT q.term FROM pool q WHERE EXISTS (
                    SELECT 1 FROM oa_vault_passage_fts
                    JOIN oa_vault_passages m ON m.id=oa_vault_passage_fts.rowid
                    WHERE oa_vault_passage_fts MATCH '"' || q.term || '"' AND {granted}
                ) ORDER BY q.priority LIMIT :budget
            """
            rank = f"""
                SELECT m.id, o.agent AS owner_agent, o.space, o.path, o.revision, m.block_id,
                       m.title, m.excerpt
                FROM oa_vault_passage_fts JOIN oa_vault_passages m ON m.id=oa_vault_passage_fts.rowid
                JOIN oa_vault_notes o ON o.id=m.note_id
                WHERE oa_vault_passage_fts MATCH :words AND {granted} ORDER BY rank, m.id LIMIT :limit
            """
            async with self.engine.connect() as con:
                found = (await con.execute(sa.text(self.cte + select), {
                    **self.params, "pool": json.dumps(list(terms)), "budget": budget})).scalars().all()
                if not found:
                    return []
                words = " OR ".join(f'"{word}"' for word in found)
                return (await con.execute(sa.text(self.cte + rank), {
                    **self.params, "words": words, "limit": limit})).mappings().all()
        # One statement selects the terms and ranks the passages, and the
        # authorized passages drive it. The statement text is constant, so
        # a pooled connection soon reuses a generic plan that cannot see the
        # grants or the terms. A text-search predicate would then let the
        # planner start from the full-text index and read every tenant's
        # matches before joining the grants. Instead each authorized passage
        # is reduced once to the candidate lexemes it contains, with their
        # positions, and everything else is derived from that set, so the
        # work follows the authorized passages under any plan. Candidates are
        # compared through the lexemes PostgreSQL derives from them, as for
        # the passage text. The first ``budget`` candidate lexemes that occur,
        # in priority order, are the query.
        # Each passage's lexemes are stored when it is written; a passage
        # written by an earlier version without them is parsed here.
        # Okapi BM25 with FTS5's defaults and the length in characters. The
        # passage count, average length and document frequencies cover every
        # authorized passage. Rarer terms weigh more, repeated terms saturate
        # and long passages are discounted. ts_rank_cd instead adds up every
        # occurrence of an OR term, and none of its normalizations keeps a
        # long repetitive passage below a short exact one.
        query = f"""
            , pool AS (
                SELECT e.lexeme, q.priority
                FROM jsonb_to_recordset(CAST(:pool AS jsonb)) AS q(term text, priority int)
                CROSS JOIN LATERAL unnest({_LEXEMES.format("q.term")}) e
            ), authorized AS MATERIALIZED (
                SELECT p.id, char_length(p.search_text) AS size,
                       ts_filter(setweight(coalesce(p.lexemes, {_LEXEMES.format("p.search_text")}), 'A',
                                           (SELECT array_agg(s.lexeme) FROM pool s)), '{{a}}') AS found
                {self.join}
            ), corpus AS (
                SELECT count(*) AS total, avg(a.size) AS average FROM authorized a
            ), postings AS MATERIALIZED (
                SELECT a.id, a.size, e.lexeme, cardinality(e.positions) AS tf,
                       count(*) OVER (PARTITION BY e.lexeme) AS df
                FROM authorized a CROSS JOIN LATERAL unnest(a.found) e
            ), selected AS (
                SELECT s.lexeme FROM pool s
                WHERE s.lexeme IN (SELECT t.lexeme FROM postings t)
                ORDER BY s.priority, s.lexeme LIMIT :budget
            ), scores AS (
                SELECT t.id, sum(ln(1 + (c.total - t.df + 0.5) / (t.df + 0.5)) * t.tf * 2.2
                                 / (t.tf + 1.2 * (0.25 + 0.75 * t.size / c.average))) AS score
                FROM postings t CROSS JOIN corpus c
                WHERE t.lexeme IN (SELECT s.lexeme FROM selected s)
                GROUP BY t.id
            ), ranked AS MATERIALIZED (
                SELECT s.id, s.score FROM scores s ORDER BY s.score DESC, s.id LIMIT :limit
            )
            SELECT p.id, n.agent AS owner_agent, n.space, n.path, n.revision, p.block_id,
                   p.title, p.excerpt
            FROM ranked r JOIN oa_vault_passages p ON p.id=r.id
            JOIN oa_vault_notes n ON n.id=p.note_id
            ORDER BY r.score DESC, p.id
        """
        pool = json.dumps([{"term": term, "priority": index} for index, term in enumerate(terms)])
        return await self._rows(query, pool=pool, budget=budget, limit=limit)

    async def coverage(self, model):
        """Count authorized passages and those with a vector for ``model``."""
        rows = await self._rows(f"""
            SELECT count(*) AS passages, count(e.passage_id) AS embedded {self.join}
            LEFT JOIN oa_vault_embeddings e ON e.passage_id=p.id AND e.model=:model
        """, model=model)
        return {"passages": rows[0]["passages"], "embedded": rows[0]["embedded"]}

    async def pending(self, model, limit):
        return await self._rows(f"""
            SELECT p.id, p.note_id, p.revision, p.ordinal, p.search_text {self.join}
            LEFT JOIN oa_vault_embeddings e ON e.passage_id=p.id AND e.model=:model
            WHERE e.passage_id IS NULL ORDER BY p.id LIMIT :limit
        """, model=model, limit=limit)

    async def save(self, model, vectors):
        if not vectors:
            return 0
        insert = postgresql.insert if self.postgres else sqlite.insert
        rows = [{"passage_id": item["id"], "model": model, "dims": len(vector), "embedding": vector}
                for item, vector in vectors]
        expected = {(item["id"], item["note_id"], item["revision"], item["ordinal"])
                    for item, _ in vectors}
        async with self.engine.begin() as con:
            # Lock only after embedding. A writer may have replaced or erased the
            # note while the caller was waiting on the provider.
            # SQLite can reuse passage identifiers after an index rebuild.
            live = await con.execute(
                sa.select(passage_rows.c.id, notes.c.id, notes.c.revision, passage_rows.c.ordinal)
                .join(notes, passage_rows.c.note_id == notes.c.id)
                .where(passage_rows.c.id.in_([key[0] for key in expected]),
                       passage_rows.c.revision == notes.c.revision, notes.c.content.is_not(None))
                .order_by(notes.c.id, passage_rows.c.id).with_for_update(read=True))
            if set(live) != expected:
                raise RevisionConflict("The document changed while indexing")
            statement = insert(embeddings).on_conflict_do_nothing().returning(embeddings.c.passage_id)
            return len((await con.execute(statement, rows)).all())

    async def semantic(self, model, vector, limit, minimum, scan_limit):
        join = self.join + """
            JOIN oa_vault_embeddings e ON e.passage_id=p.id AND e.model=:model AND e.dims=:dims
        """
        params = {**self.params, "model": model, "dims": len(vector)}
        async with self.engine.connect() as con:
            if self.postgres:
                schema = await con.scalar(sa.text("""
                    SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid=e.extnamespace
                    WHERE e.extname='vector' AND has_schema_privilege(n.oid, 'USAGE')
                """))
                if schema:
                    return await self._pgvector(con, schema, join, params, vector, limit, minimum)
            # Refuse to approximate an oversized corpus by an arbitrary prefix.
            scan_limit = min(scan_limit, 524288 // len(vector))
            query = self.cte + f"""
                , candidates AS (
                    SELECT {_HIT}, e.embedding {join} LIMIT :max_rows
                )
                SELECT * FROM candidates WHERE (SELECT count(*) FROM candidates)<:max_rows
            """
            rows = (await con.execute(sa.text(query), {**params, "max_rows": scan_limit + 1})).mappings()
            return self._portable_rank(rows, vector, limit, minimum)

    def _portable_rank(self, rows, vector, limit, minimum):
        candidates = []
        for row in rows:
            values = row["embedding"] if self.postgres else json.loads(row["embedding"])
            score = math.sumprod(vector, values) if hasattr(math, "sumprod") else sum(
                x * y for x, y in zip(vector, values, strict=True))
            if score >= minimum:
                candidates.append((-score, row["id"], row))
        return [item[2] for item in sorted(candidates)[:limit]]

    async def _pgvector(self, con, schema, join, params, vector, limit, minimum):
        # Keep one portable real[] representation when deployments enable or
        # disable the extension. Qualify both type and operator for custom schemas.
        schema = con.dialect.identifier_preparer.quote_identifier(schema)
        query = self.cte + f"""
            SELECT * FROM (
                SELECT {_HIT},
                       CASE WHEN e.dims=:dims THEN
                           CAST(e.embedding AS {schema}.vector) OPERATOR({schema}.<=>)
                           CAST(CAST(:vector AS text) AS {schema}.vector)
                       END AS distance
                {join}
            ) scores
            WHERE distance<=:distance ORDER BY distance, id LIMIT :limit
        """
        params = {**params, "vector": json.dumps(vector), "distance": 1.0 - minimum, "limit": limit}
        return (await con.execute(sa.text(query), params)).mappings().all()
