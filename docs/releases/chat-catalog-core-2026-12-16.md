# Core beta 144 compatibility update

`openagent-core==1.1.0b144+chatcatalog.2` keeps the account-specific chat catalog
and provider selection of `chat-catalog-core-beta144-20261202`. It uses the
existing beta 144 SQLite adapter and operational schema.

- [Session resources](../session-history.md#lifetime-of-cached-model-sessions)
  are bounded at 32 idle entries per router. Active calls retain their handles.
  Expiration releases provider clients without deleting transcripts.
- [Operational search](../operational-maintenance.md) reuses the outcome of
  each batch while draining a backlog. It compares exact chunk identifiers
  directly against FTS5 content keys and prioritizes new canonical writes.
- [Transcript retention](../session-retention.md) processes one transcript at
  a time and skips unchanged revisions when the full journal is available.
  Expiry and active-work checks still apply on every pass.
- [Subscription streams](../subscriptions.md) release their file descriptor
  on the reading thread after cancellation. Credential writes validate the
  staged file before replacement.

Use this build together with `openagent-framework==1.1.9b93+chatcatalog.2`
for a standalone gateway that calls the incremental maintenance service.

## Local qualification on 16 December 2026

The packaged wheel passed 107 regression tests and 13 subtests, including
32 retention cases and a 40-stream overlap test. Two local builds produced
the same SHA-256 digest.

`37ca4de69ba8dca828811c895eb91e6d56a9ce2442a427cf016e2c5ad104856f`

The [session fixture](../../benchmarks/routed_sessions.py) used one warm-up
session and 192 independent sessions on Python 3.11. The comparison build
used the previous chat catalog with the subscription descriptor fix from
`fdde5e8d`. Both builds resumed the original session with its prior context.

| Measurement after 192 sessions | Previous | This build |
| --- | ---: | ---: |
| Reachable providers | 193 | 32 |
| Live Python allocations after collection, KiB | 49,766 | 8,811 |
| Process RSS in a separate run without tracing, KiB | 246,848 | 157,328 |

The model was a local scripted fixture. RSS varies with operating system
memory pressure and allocator behavior. These measurements cover this
workload only.
