# Skills

OpenAgent Core owns installed skill search and lifecycle. The agent uses
`skill_search`, `skill_view` and `skill_manage`. Hosts can expose the same
operations through `openagent_core.workspace_administration.SkillsLibrary`
using their verified identity and `skills.read` / `skills.write` policy.
Standalone adapters with their own authenticated boundary can delegate to
the same skill handlers. Only trusted management callers set
`human_authored=True` on the write handler. Agent tools do not accept it.

Search includes the name, category, description and Markdown instructions.
A configured embedder also supports semantic matching. Agents search active
skills. Hosts can opt into searching archived entries for library management.
Search and explicit reads see a saved skill immediately. The cached index in
the system prompt refreshes on agent boot or reload.

New skills record whether a person or agent wrote them. Edits retain other
frontmatter fields such as source, license and pin. An authorized external
channel agent can create skills and update or archive unpinned agent-authored
skills. Proposal-only jobs cannot write, and channel agents use archive for
retirement. The embedding host controls channel access to the skill library.

## Published catalogs

Enable `skills.hub.enabled` and set `skills.hub.taps` to the Git catalogs the
host wants to expose. Taps can place skill directories at the root, under
\`skills/\` or under \`skills/.curated/\`. Embedded runtimes use their host-owned
configuration file and ignore configuration in the current directory.
`skill_hub_search` searches configured catalogs without installing anything.
It returns the source, folder, commit and scan verdict. A foreground agent
can pass the source, folder and commit to `skill_hub_pull` to import a
selected skill. A channel agent can import an individual revision from a
configured catalog with its normal scan policy. If the source revision
changes, search again. The importer
quarantines and scans the contents and records the source and commit. Git
taps are selected by the host. There is no built-in universal registry.

## Background reviews in streaming sessions

With skills enabled, set `skills.review_enabled` to opt in. Keep
`skills.review_mode` at its default `propose` for human review.
The reviewer reads up to 400 journal entries for the completed turn,
including its end marker. The marker sequence anchors the read even
if another turn has already started. A missing marker, a sequence gap
within the turn or a longer turn skips review. The journal is best effort
and may truncate individual entries. Completion alone does not establish
that an operation succeeded.

The child session holds the proposal. The completion event reports lengths
without copying its text. A failed child emits `skill_review.failed` and
returns no proposal. These events describe review execution only and do
not establish that a skill was changed or that a user accepted it.

### Review policy and evidence

The engine ports the history digest, lesson rules, read markers, budget
resolution, result summaries and usage snapshot from
[Hermes Agent at 77547537](https://github.com/NousResearch/hermes-agent/tree/77547537b604293eceae8d81e5a6a216e1b51ee6).
The source notice and upstream license are included in the policy module.
A different reviewer model receives a digest with 24 recent messages,
extended to avoid an orphan tool result. The source is the bounded stream
journal, not every message in the parent session. Identical models do not
guarantee prompt cache hits.

A skill review requests only the skills tool family. It must load the target
in this review before an update. File deletion, archival and restoring are
unavailable during the review. Existing author and pin restrictions remain.
The default proposal mode denies all skill mutations. An authenticated host
can set an async `agent.receive_skill_proposal` callback with keyword arguments
`parent_session_id`, `review_session_id`, `proposal` and `usage`. Its input
is untrusted text. Only a successful response with a leading `PROPOSE` line or prefix followed by a colon and a nonempty body reaches it.

The provider loop checks the input budget before each new call. The default
is 75 percent of the resolved context, capped at 600,000 input tokens, with
120,000 for an unknown model. Set `skills.review_max_input_tokens` to override
or to zero to disable the token limit. The review still stops after 16 calls.
New foreground turns and session close request cancellation and wait at most
two seconds. The `skill_review.usage` event counts verified writes separately
from proposals and reports usage even after cancellation. Estimates are
mirrored from observed provider accounting and can be absent. No second charge
is added to the ledger. Custom providers must supply equivalent instrumentation.

### Approved procedures

For a single user's typed checklists, see [personal procedures](personal-procedures.md).
Private checklists never promote themselves into this library. A host requiring
human approval of every change can disable personal learning and use this
review workflow exclusively.

`openagent_core.review_library.ReviewLibrary` takes a dedicated, private SQLite
connection and a host authorizer `(scope, actor, action) -> bool`. The host
derives scope and principal from trusted authentication on each operation,
checks redaction and retention policy, and stages a reviewed candidate via
`submit(scope, actor, name, body, source, expected=base_version)`. Use zero
for a new procedure. Use an opaque evidence reference as source. Never pass
model-selected tenant or actor identifiers. A reviewer lists `pending` and
calls `decide(..., accept=True)` or rejects. A concurrent change makes acceptance
stale. Approved versions are readable by other authorized agents through
`read`. They do not overwrite local skill files. `restore` appends an older
body as a new version. `feedback` attaches a verified, corrected, reopened
or failed event to an exact version. Duplicate identical events count once.
Use `outcomes` for review. No feedback automatically changes policy. Grant
the feedback actor read access too. The embedding host supplies the review UI,
access decisions and evidence source. See tests/public/test_review_integration.py.

### Host workflow

In beta 20 a review needs one inbound message at the beginning of its
journal slice. Ambiguous bursts and missing boundaries are skipped. A new
inbound message invalidates scheduling even if the previous journal read is
still outstanding. Pending lists exclude stale proposals, including older
rows and drafts superseded by a restore. Their history remains available.

Use `openagent_core.review_workflow.ReviewWorkflow(library, scope, actor)`
inside a trusted host request. Recreate it for each principal. Bind
`receiver(name=..., expected=..., sanitize=...)` to the proposal callback
only for the intended review. The host chooses the name and base version.
The sanitizer returns reusable text or None to discard. Store no personal
facts in shared procedures. Use an opaque review session reference.

1. For a reviewer, call `evaluate(key, checks)` for a preview. Each check
   takes text and returns a boolean. Run on sanitized fixtures without
   external actions. It runs once for each available version. A new
   procedure starts from a failing baseline. Inspect cases, improved,
   regressed and failed. On explicit human approval run the same suite
   again with `approve=True`. A nonempty suite must pass every candidate
   check, and the base version must still be current. Keep direct access to
   the lower-level decide and restore operations inside trusted host code.
2. Resolve a name with an explicit host-defined sequence, for example
   `resolve(name, fallback=("department", "organization"))`. Only include
   scopes authorized for the current request. A denied grant stops lookup.
   The first match supplies the scope, version and text. Sharing requires
   an explicit grant on the shared scope. There is no implicit promotion.
3. On actual use in the returned scope, call `record_use(name, version, ref)`
   with a unique opaque reference per operation and procedure. Grant use
   and read for this step. Call `outcome(ref, event, result)` on trusted
   evidence with feedback and read grants, in that same scope. The original
   version receives the result even after rollback. Use a unique event per
   procedure outcome. Repeating an identical event has no effect.
4. Schedule `maintenance(unused_before=unix_timestamp)` in the host for
   reviewers. It reports exact duplicates, unused or inactive procedures
   older than the cutoff and adverse outcomes for current versions only.
   This report never changes, shares or removes data. Hosts own retention,
   scheduling, approval UI, test selection and all role mappings.

### Automatic activation with an offline test gate

For a single authorized purpose, bind an `AutomaticSkill` from
`openagent_core.review_workflow` to a dedicated workflow scope and name.
The host supplies a catalog mapping stable keys to trusted instructions,
a selector mapping untrusted proposals to keys, and deterministic offline
checks. Never use proposal text as the catalog. Keep external effects
and sensitive decisions outside the catalog.

With skills enabled and the reviewer in propose mode, bind
`skill.receiver()` as the proposal receiver before starting each review
on a dedicated agent. Do not change callbacks on a shared agent. The host
principal needs activate, read, propose and review grants. The receiver
pins the base version, refuses unknown or repeated bodies, and activates
only a candidate passing all checks and improving at least one. Repeating
a rejected proposal from the same review has no effect. No file is written.

Bind `skill.prompt_provider(matches)` as the host prompt provider for an
agent without another provider, or compose its blocks with existing ones.
The predicate must identify the authorized execution context for this
specific scope and purpose. Missing context and restricted tool scopes
produce no block. On actual use record the returned version with
`workflow.record_use` and deliver trusted feedback with `workflow.outcome`.
A corrected, reopened or failed outcome excludes that version on the next
prompt. A healthy earlier version can resume. With no healthy version the
block disappears. The lower-level library preserves full version history.
Use the automatic provider for consumption, not the unfiltered library head.

Stream delivery may read operational storage while background work is in
progress. The shared transaction probe runs on the SQLite connection worker.
It leaves borrowed host transactions untouched.
