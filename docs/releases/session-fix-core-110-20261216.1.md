# Core 1.1.0+sessionfix.1

This compatibility wheel updates only the runtime of an existing Core 1.1.0
installation. Keep all other distributions and the agent data directory in
place. Pin the full local version and verify the wheel digest before restarting
the service. A version check for the public release alone cannot distinguish
the two builds.

- Stream cancellation keeps descriptor cleanup on the reader thread. See
  [subscription lifetime](../subscriptions.md).
- Model routing evicts idle sessions beyond the last 32 and retains active
  calls and streams. Compaction and event locks live as long as their users.
  Eviction leaves durable [session history](../session-history.md) intact.
- [Transcript retention](../session-retention.md) reads one transcript at a
  time and skips unchanged revisions on stores with the journal bridge.
  Expiry checks continue on every pass. No manual schema migration is needed.

## Verification

A local run with the installed wheel passed 158 public tests and 13 subtests
covering subscription cancellation, routing, lock lifetime, retention, search
and history. A local gateway using a scripted provider accepted a turn, restarted,
authenticated the returning user and restored both sides of the previous exchange.
On the same 192-session SQLite benchmark, the final count of cached providers
fell from 193 to 32. Both builds resumed the first session.

The historical compaction fixtures have 11 existing failures on both builds.
Ten reference modules moved out of the runtime. One expects the normalized
transcript to lose the original messages after compaction. The public history
tests require preserving them.

To roll back, reinstall the prior verified runtime wheel and restart with the
same configuration and storage. The derived retention table can remain in place.
