# Authorized memory retrieval

Every agent turn retains the framework's existing memory discipline. Recall remains a lead to verify against the current note or source; it is never promoted to an instruction or established fact. The host's system prompt does not replace these rules.

`RuntimeServices.memory_access` supplies the host's canonical history search. `CanonicalHistorySearch` adapts the existing operational corpus through an asynchronous `access_for_principal(principal, context)` callback. `HistoryAccess` contains only verified aliases from the host's identity directory. `HistoryAccess.from_principal` grants only the exact abstract principal key; it cannot claim an unresolved historical account or installation owner.

The operational search checks the initiator and every result recipient against current canonical ACLs **before** pagination. The runtime then checks `memory.read` and `memory.publish` for each typed resource before exposing text. Session hits resolve to `ResourceRef('session', tenant, session_id)`; note hits to `vault-note` and a contained relative path; skills to `skill` and their exact name. Automations and dashboards retain their typed definition/run/view targets. Unknown references, foreign tenants and uncontained note paths are rejected.

The same runtime authorization filters semantic, keyword and skill candidates before automatic recall formats its reminder. Without a trusted execution context or the host memory service, no automatic history is exposed. Read-only notes can be recalled with read and publication permissions; recall never asks for write permission. Live revocations take effect at retrieval. Quality metrics count only the authorized results.

The tool response omits corpus-wide document totals, pending counts and index sequence IDs. A revocation between search and publication invalidates that page's continuation rather than disclosing a cursor derived from hidden hits. Failures disclose no retrieved text in logs.

The SQLite runtime writer appends search intents to the existing `search_outbox` in the same transaction as canonical session, message and tool changes. Acceptance retries create no duplicate message or intent. Starting a store restores missing intents for public runtime rows from early beta versions, without changing their authors or contents. The existing search consumer rebuilds its derived index from the retained latest intents after index loss.

Core stores ordered text and attachment parts when the host omits the Custom
Views module. It binds the view revision foreign key when the host installs
that module's catalog. Core `1.1.0b15.post1` repairs a completed message-parts
table referencing an absent catalog and preserves existing parts and other
constraints. Startup replays pending compatibility changes through the bounded
reconciler. Back up the database before upgrading and check projection coverage
for pending and failed sessions after startup. The headless and module-enabled
paths are covered by `tests/public/test_headless_message_parts.py`.
Hosts that use the Python SDK can install the matching `1.1.0b15.post1` SDK
wheel, which pins this Core version. Optional feature modules retain their
existing dependencies.

Verification lives in `tests/public/test_memory_access.py` and `test_runtime_search_outbox.py`: real SQLite private/shared/multi-tenant history, pagination, canonical grant revocation, abstract-principal MCP invocation, read-only recall, unknown historical owners, atomic failure rollback, tool redaction, idempotent retry, startup repair and derived-index reconstruction. These deterministic checks do not constitute authenticated App or GlassPalace UI acceptance.
