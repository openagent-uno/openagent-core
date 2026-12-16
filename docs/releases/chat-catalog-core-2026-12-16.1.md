# Core beta 144 compatibility refresh

Use `openagent-core==1.1.0b144+chatcatalog.3` with
`openagent-framework==1.1.9b93+chatcatalog.3`. This pair keeps the
[previous catalog, search and retention changes](chat-catalog-core-2026-12-16.md).

- The runtime releases each tenant and session mutex once its last holder
  or waiter leaves, including cancellation during handoff.
- Compaction and bound event delivery use separate pools of short-lived
  locks. The agent retains at most 128 recent response model labels.
  [Durable history](../session-history.md) remains available after eviction.

## Local qualification

The release wheels passed 154 Core tests and 13 subtests. Two isolated
builds of each package produced identical bytes. The Core SHA-256 digest is
`67501412dbb73ee503cb32d284132029cba7bc4223612076e38a0bee7db27f4a`.

The [SQLite fixture](../../benchmarks/routed_sessions.py) used Python 3.11
and a scripted model response. Each process warmed up before starting a
distinct session for each turn. Both versions recovered the first session
with its prior context after 640 turns.

| Live Python allocations after collection | Revision 2 | Revision 3 |
| --- | ---: | ---: |
| At 160 sessions | 8,775 KiB | 8,723 KiB |
| At 640 sessions | 9,091 KiB | 8,750 KiB |
| Change over the last 480 sessions | +316 KiB | +27 KiB |

Both versions retained 32 idle providers at each sample. These figures
describe the traced Python objects in this workload. Total process memory
also depends on native allocations and the operating system.
