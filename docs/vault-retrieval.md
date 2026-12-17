# Authorized passage retrieval

Use `openagent_core.memory.vault.retrieval.VaultRetrieval` to select excerpts
before a model call or to implement a read-only search tool. The host supplies
the authorized sources for the verified execution context. Both paths can
share the same retrieval object. The API operates independently of session
persistence.

## Binding

```python
from openagent_core.memory.vault.retrieval import VaultRetrieval, VaultSource

async def sources(context):
    # Fetch fresh grants on every call from the trusted host.
    allowed = await directory.grants_for(context)
    return [
        VaultSource(entry.owner_agent, entry.space, entry.path, entry.revision,
                    entry.block_ids)
        for entry in allowed
    ]

async def embed(texts):
    return await provider.embed(texts)

reader = VaultRetrieval(
    vault, resolve_sources=sources, embed=embed,
    embedding_key="engine-a:model-v2:1024:preprocessing-v1",
    timeout=1.5, min_similarity=0.45, scan_limit=512,
)
hits = await reader.recall(context, "How does the observatory operate?",
                           limit=8, max_chars=7000)
```

Each hit has `owner_agent`, `space`, `path`, `revision`, `block_id`, `title`,
`excerpt`, and a reciprocal-rank fusion `score`. The length limit covers the
combined excerpts. Keep the path, revision and block identity with derived
output. Recheck publication authority immediately before dispatching output,
including after retries.

When the passage count or character budget is tight, recall reserves space
for distinct blocks. Within the first twice as many unique excerpts as the
requested limit, each block gets its highest-ranked passage before another
passage from that block can consume the remaining space. Block identity
includes the owner, space, document path and revision. Identical excerpts
still count only once across sources. The chosen passages retain their
original fusion scores and rank order. If all excerpts fit, nothing moves.
This selection needs no extra query or embedding and leaves mandatory
block reads unchanged.

The returned list also carries `hits.diagnostics`, a `RecallDiagnostics`
value. `passages`, `embedded` and `unembedded` count the authorized passages
of this recall and those with and without a vector for the configured
embedding key, and are zero when no source is authorized. They are `None`
without an embedder or with a document adapter that has no semantic index,
whether or not any source is authorized. `query_embedded` tells whether the
provider was asked for a query vector, and `lexical` and `semantic` count each
channel's candidates before fusion. The diagnostics contain no passage text.

Use a second resolver narrowed to mandatory blocks with
`await reader.read_blocks(context)` to load all their complete texts regardless
of query similarity. Results include `text` in place of `excerpt` and `score`.
A missing document revision or requested block raises `RevisionConflict`.
Treat a failed mandatory read as a failed precondition for generation.

## Access and revisions

- Resolve owners, spaces, paths, revisions and block grants server-side. The
  tenant always comes from the execution context. The original agent and
  complete audience remain visible to the authorizer even for a shared owner.
- Each selected space requires `memory.read` for the initiator and
  `memory.publish` for the audience. The resolver controls cross-owner access
  and is called again before results are released. A change invalidates the
  operation. A context used for scheduled document maintenance cannot perform
  federated retrieval.
- Scope the ordinary whole-note, history and listing APIs separately. A
  principal with access to selected blocks should only receive the scoped
  retrieval interface. The full-note APIs continue to require a whole-space
  grant. Hosts with durable runtime provenance must also satisfy the original
  runtime's revision-receipt policy, which checks the admitted principal and
  native space. Shared reads across spaces are designed for host-mediated
  ephemeral inference.
- Use one grant per live document. An omitted block filter admits every
  block. An empty set admits none. Markdown without markers has one block
  called `body`. Explicit markers occupy their own line, for example
  `<!-- block:observatory.hours -->`. Use stable, unique identifiers of
  1–128 ASCII letters, digits, dots, underscores or hyphens. Escape marker
  lines in imported prose before adding trusted boundaries. Ambiguous duplicate
  IDs prevent selective reads. A heading in the preamble, or the note's title
  when absent, is visible to every reader of an authorized block.
- Heading boundaries and whitespace guide splitting inside a block. Excerpts
  never span block boundaries. SQL applies tenant, owner, space, revision and
  block restrictions to both ranking channels before the candidate limit.

## Provisioning and indexing

Run `await vault.initialize()` during provisioning. This creates derived
passage and embedding tables and the SQLite FTS5 index, stores the lexemes of
PostgreSQL passages that have none, and backfills older live revisions in
bounded batches. SQL writers require access to the passage table and its
generated key sequence, plus the embedding table. Writes, replacements,
deletions and erasure update the derived data within the same document
transaction. On PostgreSQL the statement that writes a passage also stores
its lexemes in the `lexemes` column, the `to_tsvector('simple', …)` of its
text normalized like the query words (below). A forced index sync rebuilds
passages. New text is searchable immediately.

A trusted host worker runs `await reader.index(context, limit=64)` with a
freshly authorized source resolver. The method returns the number of vectors
inserted. Run bounded batches at a controlled interval. Use a single worker
or host-owned job lease per source group to avoid duplicate provider calls.
The embedding callback receives a list of texts and returns vectors in input
order. Keep its model, dimensions, revision and preprocessing in the
configuration key. Writes check the current passage and revision after
inference. The database connection is released during provider calls.

Full-text search and cosine similarity produce independent candidate lists.
Recall words are lowercased in Python, not case-folded: both indexes keep
`ß`, so folding it to `ss` would leave German words without a match. The
Greek final sigma is the exception. Lowercase text keeps `ς`, but PostgreSQL
lowercases a capital `Σ` to `σ` in every position, so an all-caps word such
as `ΟΔΟΣ` would never match `οδος`. Every `ς` therefore becomes `σ` in the
recall words, in the text from which PostgreSQL derives the stored passage
lexemes and in the single-space reader, as SQLite FTS5 folds it. On
PostgreSQL the SQL adapter's native recall over whole notes matches a word
ending in a sigma in both spellings. The SQL adapter's explicit search over
whole notes leaves lowercasing to the database, which lowercases the query as
it lowercased the note index. On PostgreSQL it also matches a word ending in a
sigma in both spellings.

PostgreSQL parses the whole query of explicit search as it parsed the notes,
and requires every word, as earlier previews did. Its parser reads an HTML tag
or comment, including a block marker such as `<!-- block:intro -->`, as one
token, even across spaces, and leaves it out of the index and the query
alike, so `<!-- block:intro --> Astronomy` finds a note with that marker and
word. A query with a word-final sigma is also parsed with every such sigma
spelled `σ` and `ς`. Respelling a letter moves no token boundary, so each
distinct word of the query as written is required in any spelling found at its
positions. `ts_rank` then weighs as many words as for the query as written,
so the notes that earlier previews found keep their order, unless a note
writes a word in both spellings. `ts_rank` then reads the two spellings as two
different query words standing close together, so such a note, for example an
all-caps heading above the same word in lowercase, can rank above a note where
the query words are adjacent. Notes that
write a word only in the other spelling are ranked among them by the same
measure. Any other query is the `plainto_tsquery` statement of earlier
previews. SQLite FTS5 instead requires each whitespace-separated piece of the
query as a phrase, and its index keeps the words of tags and comments: a
piece without a word, such as `<!--`, matches no note, and
`class="warn">careful` requires those three words in that order, as in
earlier previews.

Python lowercases a few capitals differently from the databases. It writes
the Turkish `İ` as `i` followed by a combining dot above, where PostgreSQL
and SQLite FTS5 write `i`. Recall therefore misses a question word with
`İ`, such as `İstanbul` or `İZMİR`, on every backend, and the single-space
reader, which lowercases passages in Python, also misses `istanbul` in a note
that writes `İstanbul`, as earlier previews did. Explicit search finds these
words in either spelling on PostgreSQL and SQLite. The MongoDB adapter
lowercases its search words in Python too, so it misses a word with `İ` in
explicit search as well.

These rules need a UTF-8 PostgreSQL database whose `LC_CTYPE` is not `C` or
`POSIX`. With `C` or `POSIX` its full-text search lowercases ASCII letters
only, and `initialize()` logs a warning, as it does in a database that is not
UTF-8. Explicit search then matches other letters only in the case the note
uses: `ΟΔΟΣ` does not find `οδος`, nor `CAFÉ` `café`. Recall, whose words
Python lowercases, misses words that the notes write with such capitals, as
earlier previews did.

PostgreSQL 17 lowercases full-text words through the C library of its host,
by `LC_CTYPE`, whatever the collation provider. The rules were qualified on
macOS 15.7 (Darwin 24.6 and its C library) with PostgreSQL 17.9, `LC_CTYPE`
`en_US.UTF-8`, a default collation from libc or from ICU, and Python 3.12.
Of the 1,836 uppercase and titlecase letters beyond ASCII in Python's Unicode
data, that C library lowercases seven unlike Python: `Ύ` as `ώ` and `Ώ` as
`Ϗ`, where Python writes `ύ` and `ώ`; it keeps the titlecase digraphs `ǅ`,
`ǈ`, `ǋ` and `ǲ`, which Python writes `ǆ`, `ǉ`, `ǌ` and `ǳ`; and it writes
`İ` as `i`, as described above. On PostgreSQL on such a host recall misses
words written with these capitals, and explicit search finds such a word only
where the query and the note write it alike: `Ύστερα` finds `Ύστερα`, but
`ύστερα` does not. `initialize()` logs a warning, never an error, when
PostgreSQL lowercases any of the first six unlike Python. It does not check
`İ`, which only Python writes with a combining dot, nor any other letter.
Other C libraries, such as glibc or musl, and other locales were not
qualified: qualify `en_US.UTF-8`, or the locale in use, on the C library of
the deployment OS before relying on these rules, for example by comparing
`to_tsvector('simple', c)` with Python's `c.lower()` for every uppercase and
titlecase letter `c`. So too a PostgreSQL 18 database whose default collation
is ICU or builtin: PostgreSQL 18 lowercases by the default collation provider
instead.

Accents depend on the backend. PostgreSQL compares them as written in search
and recall: `cafe` does not find `café`, and all-caps Greek, which drops its
accents, matches only the unaccented lowercase spelling. The default
`unicode61` tokenizer of SQLite FTS5 removes diacritics from Latin letters, so
on SQLite explicit search and recall find `café` for `cafe` and the reverse.
Greek accents still count there. MongoDB text indexes ignore diacritics, so
MongoDB recall, which uses only its text index, finds `café` for `cafe` too,
while MongoDB explicit search also requires each word as written. The
single-space reader keeps only query words found as written in the passages
it reads, so its results compare accents as written with any adapter.

Full-text search drops function words and conversational glue in English,
Italian, Spanish, French, German and Portuguese, including the older German
spellings `daß` and `muß`. Words that are also common content words, numbers
or acronyms in one of these languages, such as `son`, `plus`, `die`, `mes`,
`sim` or `eu`, remain terms. It takes up to 64 distinct
remaining words, alternating between both ends of the query, and keeps only
those that occur in at least one passage authorized for this recall. The first
24 of them in that order are the query, and passages containing any of them
match. A word that matches no authorized passage cannot score, so it never
takes a place from one that does, and words found only in other tenants,
documents outside the grants or ungranted blocks do not count. PostgreSQL
selects the terms in the ranking statement itself; SQLite selects them in a
preceding statement over the same grants. SQLite reads the grants once, finds
each granted note through its unique key, and checks every FTS5 match, which
may belong to any tenant, against the ids of the authorized passages, which it
collects into an index once per statement. Its work grows with the grants,
the authorized passages and the matches, but not with the matches times the
grants.
Matches are ranked with Okapi BM25 (k1 1.2, b 0.75) and corpus statistics:
SQLite through FTS5 over its whole index, PostgreSQL in SQL over all
authorized passages. Rarer terms weigh more, repeated terms saturate, and
long passages are discounted relative to the average passage, so a short
exact passage outranks a long repetitive one.

The PostgreSQL statement starts from the authorized passages and reduces the
stored lexemes of each one, once, to the candidate words it contains. A
passage written without lexemes, by an earlier version, is parsed from its
text instead. The statement has no text-search predicate and the passages
have no text index: it needs only the B-tree lookups of the granted notes and
their passages, which YugabyteDB YSQL also provides. The statement text is
constant, and after a few executions a pooled connection may reuse a generic
plan that knows neither the grants nor the words. That plan reads the same
tables through the same keys as a custom one: it never reads other tenants'
matches, and its cost grows with the number of authorized passages, not with
the matches in the whole database. Each granted note is looked up through its
unique key in a subquery run for each grant. A join would let a generic plan,
which assumes a hundred grants whatever their number, scan the whole note
table of a smaller vault instead.
Reading stored lexemes instead of parsing every authorized passage on each
recall makes it five to nine times faster (see the measurements below).
Storing and reading them needs a `tsvector` column, `to_tsvector`,
`translate`, `setweight`, `ts_filter` and `coalesce`, and the lookup a
`LATERAL` subquery with `LIMIT`, all of which YugabyteDB YSQL inherits from
PostgreSQL.

The query is embedded once, and only when at least one authorized passage has
a vector for the configured embedding key. Otherwise the provider is neither
called nor awaited and the recall returns the full-text results.
PostgreSQL uses pgvector's exact cosine operator when the extension is
installed and accessible. Vectors use portable real arrays so hosts can
enable the extension later. Without the extension, small
filtered sets use exact cosine comparison up to `scan_limit` passages and
524,288 aggregate components. Larger sets fall back to full-text ranking.
SQLite uses the same bounded fallback. A missing vector, invalid embedding,
or provider timeout preserves lexical results. Cancellation and permission
failures propagate. Capture provider health and retry scheduling in the host.

Other document adapters retain their native single-space lexical recall and
revision checks. That recall considers twelve terms. The reader asks it at
most three times per recall, each time about the next twelve candidates, in
priority order, that could still be among the first 24 found in an authorized
passage, and reads the granted notes it returns. Candidates already found in
the passages read need no question, and the reader stops early once no
candidate is open, so a note that holds words from deep inside the query never
ends the search before the words that precede them. Only candidates found in
those passages are used, up to 24 in priority order. Without corpus
statistics, matching passages are ranked by the number of distinct query terms
they contain, then by the same BM25 formula over the passages of the recalled
notes. Semantic indexing is available through the SQL adapter.

The native recalls and the note reads behind them only rank. They record no
exposure in the admitted turn, so notes outside the grants that the native
recall returns, and granted notes that do not match, never become turn
provenance. As with the SQL adapter, exposure is recorded for exactly the
notes whose passages the recall returns.

## Upgrading a PostgreSQL vault from an earlier preview

Earlier previews created an expression GIN index, `oa_vault_passage_search`,
that ranking no longer reads, and stored no lexemes. In its provisioning
transaction `initialize()` drops that index, adds the nullable `lexemes`
column without a default, which changes only the catalog, and stores the
lexemes of every passage that has none with one `UPDATE … WHERE lexemes IS
NULL`. Running it again repeats only that `UPDATE`, which then changes nothing
and reads the table once: 0.2 s for 66,200 passages on a local PostgreSQL 17.
It alters the table only while the column is missing. Processes that run
`initialize()` at once, also after the index was dropped beforehand, add the
column once: the others wait for the first transaction to commit and skip the
column. With vault.6, each of them that had also found the column missing
failed with `column "lexemes" of relation "oa_vault_passages" already exists`.
The first run parses every passage once. For those 66,200 passages it took
8 to 10 s. It wrote a new version of every row, the table grew from 121 MB of
heap and a 25 MB index to 190 MB of heap and 80 MB of out-of-line lexemes
until `VACUUM` made the old versions reusable, and `VACUUM FULL` brought the
whole table, with its lexemes and indexes, to 164 MB. The cost grows with the passages,
120 to 150 µs each on that machine, so a vault of a million passages needs a
few minutes. The transaction holds an exclusive lock on the passage table from
the index drop until it commits, so recalls and writes wait for it. On a large
vault, either run `initialize()` in a maintenance window or prepare the table
beforehand without that lock: drop the index concurrently, add the column and
store the lexemes in short transactions, for example by ranges of `id`:

```sql
DROP INDEX CONCURRENTLY IF EXISTS oa_vault_passage_search;
ALTER TABLE oa_vault_passages ADD COLUMN IF NOT EXISTS lexemes tsvector;
UPDATE oa_vault_passages
SET lexemes = to_tsvector('simple', translate(search_text, 'ς', 'σ'))
WHERE id > :low AND id <= :high AND lexemes IS NULL;
```

`initialize()` then finds nothing left to change. It, or at least the `ALTER
TABLE` above, must complete before any process of this version recalls or
writes. Recall reads `p.lexemes` and passage writes store it, so on a
database that an earlier preview provisioned both fail, with `column
p.lexemes does not exist` and `column "lexemes" of relation
"oa_vault_passages" does not exist`. Processes of an earlier preview may
keep running before and after the upgrade: they neither read nor write the
column, so their writes leave it empty. Do not run their `initialize()`
afterwards: it would create the unused index again. Their passages are still
ranked correctly, from their text and at the earlier cost, until the next
`initialize()` stores their lexemes. Ranked results are the same with or
without stored lexemes. A vault that vault.6 provisioned already has the
column, and vault.7 changes no schema.

## Qualification

Run `python -m pytest tests/public/test_vault_retrieval.py tests/public/test_document_vault.py`.
Set `OPENAGENT_TEST_POSTGRES_URL` to an isolated asynchronous SQLAlchemy
PostgreSQL URL to include the second backend. Exercise separate UTF-8
databases with and without pgvector, one whose default collation uses ICU and
one whose `LC_CTYPE` is `C`. In the last, the four tests that need letters
beyond ASCII lowercased skip with that reason, and the rest run. The suite
uses deterministic embeddings and covers cross-space and cross-tenant access,
block filtering, stale revisions, provider timeouts, bounded fallback,
erasure, rebuild, transactional publication, lexical ranking, multilingual
function words, lowercasing of `ß` and of lowercase and all-caps Greek with a
final sigma on every backend, explicit search for `İ` and for words spelled
as in the note on every database, explicit search with tags, comments and
block markers in the query, the `initialize()` warnings on a database that
lowercases only ASCII or some capitals unlike Python, term selection within
the authorized passages, the PostgreSQL plan for other tenants' matches and
its identity under custom and generic plans, the stored PostgreSQL lexemes,
the upgrade of a vault from an earlier preview, four concurrent
`initialize()` calls that each find the column missing, SQLite work that does
not grow with matches times grants, the single-space reader's term order,
native recall bound and exposure, and skipping the query embedding without
vectors.
`tests/public/test_mongodb_storage.py` checks MongoDB search with `ß` and a
final sigma when `OPENAGENT_TEST_MONGODB_URI` names a disposable replica set.
With `pymongo` installed and no server,
`tests/public/test_mongodb_vault_runtime_compatibility.py` checks that the
MongoDB adapter imports with a runtime from before `lexical_form`, which its
`openagent-core==1.2.0b1` requirement admits.

`benchmarks/vault_lexical_plans.py` measures recall on one pooled connection:
on PostgreSQL with forced custom plans, forced generic plans and the automatic
mode, which may switch to a generic plan from the sixth execution, and on
SQLite with `--sqlite`. Its corpus holds 66,200 passages in four tenants. One
recall reads the 22,000 passages of 1,000 granted notes, the other the 200
passages of 10. Five sets of twelve questions ask twelve words drawn with
Zipf weights, as in ordinary prose; eight rare and four absent words; twelve
absent words; and 120 or 20 words drawn uniformly from the 8,000 most common,
a tenth of them absent. It also times writing the passages of 1,000 notes.
`docs/evidence/vault-lexical-ranking-2026-12-15.json` records, for vault.4,
vault.5 and vault.6, the median and the maximum of the sixth to twelfth
executions on a local PostgreSQL 17 and SQLite 3.50, on a machine shared with
other work. This version, vault.7, changes explicit search, adds the
`initialize()` warnings and lets concurrent `initialize()` calls add the
`lexemes` column, and keeps the recall statements of vault.6. Run on a new
cluster together with vault.6, a first build of vault.7, from commit
`c8930a47`, ranked the same passages as vault.6 in all 360 PostgreSQL and 120
SQLite recalls, at the same latency. The final build, run on another new
cluster in two rounds alternating with that first build, ranked the same
passages as it in all of them in both rounds, at the same latency. The file
records both runs.

On PostgreSQL vault.6 took 170 to 180 ms for the Zipf-weighted
questions over 22,000 passages in every mode, 135 to 150 ms for the selective
ones, 130 to 135 ms for absent words and 165 to 260 ms for the uniform ones.
Over 200 passages it took 2 to 4 ms. It ranked the same passages as vault.5
in all 360 recalls. vault.5 parsed every authorized passage on each recall
and took 1.0 to 1.4 s over 22,000 passages and 11 to 30 ms over 200 in every
mode. The twelve-word statement of vault.4, with a
text-search predicate, depended on the words and the plan. Zipf-weighted
questions took 1.67 s with custom plans and 4.8 to 5.3 s once the plan was
generic, with executions of up to 6.8 s. Selective and absent words took
116 ms and 20 ms with generic plans but about 1 s with custom ones. An
unreleased statement with a text-search predicate and 64 candidate words took
25.9 s for 120-word questions once the automatic mode switched to a generic
plan.

On SQLite vault.6 took 73 ms for the Zipf-weighted questions over
22,000 passages, 47 ms for the selective ones and 59 to 64 ms for the uniform
ones. vault.4 and vault.5 joined every match to the grants and took 5.4 to
6.7 s, 78 to 96 ms and 1.2 to 2.7 s. FTS5 still finds the matches of every
tenant: over 200 passages common words took 23 to 80 ms, as with vault.5,
against 7 to 28 ms for the twelve terms of vault.4.

Writing the passages of 1,000 notes of 22 sections took a median of 3.2 s
on PostgreSQL with stored lexemes and 4.8 s with the earlier GIN index over
five alternating runs, and about 2.2 s on SQLite. The cost of a PostgreSQL
recall still grows with its authorized passages, each of which is read once.
