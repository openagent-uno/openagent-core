# Runs accepted but not started survive their runtime

A run is accepted (`queued`), then started (`running`), then finished. When
its runtime closes, or is lost and its store recovers at the next start, the
two unfinished states mean different things:

| State when the runtime stopped | Outcome | Effects | Again under the same key |
| --- | --- | --- | --- |
| `queued` (accepted, never started) | `cancelled` with `{"reason": "withdrawn_before_start", "effects": "none", "retry_allowed": true}` | none: nothing ran | yes, once: the same request and authority are admitted again and run |
| `running` | `interrupted` (`runtime_closed`, or `runtime_restarted` with `effects: "unknown"`) | unknown | no: never replayed; the host reports it as interrupted |

`contracts.WITHDRAWN_BEFORE_START` is that output and
`contracts.RUN_WITHDRAWAL_CONTRACT` (1) names the behaviour. A store opts in
with `readmit_withdrawn(run_id, request_digest)`: it returns the run to
`queued` only if it ended withdrawn and the request digest is the same, and
records `run.readmitted`. `Runtime.submit` of the same request under the same
key then starts it like a new admission; another request under that key is
refused (`IdempotencyConflict`). A store without the method keeps the
withdrawn outcome and the run is not admitted again.

The SQLite and PostgreSQL stores implement both the withdrawal at recovery
and the readmission. In PostgreSQL the recovery runs when a worker's lease
expired: its runs that never started end withdrawn, its started runs
interrupted. The readmission makes the run the readmitting worker's, so the
lost worker, fenced by its expired lease, can never advance it.

A host that moves or restarts an installation can therefore resubmit what it
had accepted with the same identity: the work accepted and never started runs
exactly once at the destination, and work that had started is reported
interrupted without being replayed.

The durable operation runner does this by itself for its own segments (1.2.16).
A segment that was admitted and never started runs again under the same
identity, uses no further segment of the policy and is reported as `running`,
never as a cancelled operation. Its replay shows
`run.operation.segment.cancelled`. A cancellation by a person still wins, and
an expired or revoked grant still stops the operation. Earlier releases ended
the whole operation as `cancelled` in this case.

Tests: `tests/public/test_operation_signals.py` (durable segments),
`tests/public/test_run_withdrawal.py` (close with a run executing and
one waiting; a lost runtime; another request under a withdrawn key) and, with
a disposable PostgreSQL, `tests/public/test_postgres_runtime.py`
(`test_a_lost_workers_never_started_run_is_withdrawn_and_admitted_again_by_another`).
