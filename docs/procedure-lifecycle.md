# Contextual personal procedures

This development version extends [personal procedures](personal-procedures.md).
It keeps typed steps in the private engine memory database. It requires the
[personal learning grants](personal-learning.md#host-contract). Hosts that
disable personal learning or deny these grants do not opt in implicitly.
The version of the management interface is independent of the wheel version.

## Selection and corrections

Teach a general method with `Per i report raccogli i dati e prepara una tabella`.
Ask for `Prepara il report vendite` in another conversation, then correct it
with `No, prima controlla i totali e poi evidenzia le differenze`. The sales
variant now has its own two steps. Marketing still uses the general table.
A self-contained instruction such as `For sales reports check totals and
highlight the changes` can establish that variant directly.

The built-in qualifiers cover sales, marketing, weekly and monthly reports
and premium support. They use closed identifiers such as `reports:sales`.
Two competing qualifiers prompt for clarification. A request that mixes
different topics selects no checklist. A paused or suspended variant blocks
fallback to a more general procedure. Temporary overrides remain local.

For additional isolation, the host may include exactly one
`openagent.procedure-context:<opaque-id>` entry in the authenticated
`ExecutionContext.scopes` tuple. Derive the value from a verified project
or customer binding. Never use a raw client-supplied scope. It must be
nonblank and at most 200 characters. A digest partitions procedure records.
There is no fallback across partitions. Language and other scalar preferences
retain their original scope. The global learning pause covers all procedure
partitions of the same personal scope. Erasure of procedures applies to the
selected partition. Hosts must enumerate their own partitions for account-wide
erasure and purge the originating sessions under their retention policy.

## Conditions and limits

A numbered instruction can include checks, stopping conditions, an
alternative path and an approval boundary.

~~~text
Per i ticket:
1. Leggi la conversazione precedente.
2. Controlla se il cliente ha già ricevuto risposta.
3. Se ha già ricevuto risposta, fermati.
4. Se mancano informazioni, richiedile.
5. Altrimenti prepara una bozza.
6. Attendi l'approvazione prima di inviarla.
~~~

A subsequent `Per i clienti premium controlla anche lo storico dei pagamenti`
after a ticket turn adds a check before the draft on that variant only.
The check confers no data access. The earlier dependency on history is
preserved. Deleting the source session invalidates dependent amendments.

The built-in recognizer accepts bounded, complete instructions in English
or Italian. Checklists do not run code. A host that needs deterministic
branch selection supplies a trusted `EngineExtensions.procedure_facts`
callback. It receives the context and selected task key and returns a
mapping of independently observed booleans. It has a two-second deadline.
A missing or non-boolean value does not pass a condition.

| Step | Evidence to continue | Other outcome |
| --- | --- | --- |
| `unanswered` after `history` | `answered=False` | An existing reply stops a new draft. Unavailable history is reported as unknown. |
| `clarify` | `missing=False` | Request the missing input. |
| `stop_failed` after `test` | `tests_passed=True` | Stop on a failed or unavailable check. |
| `confirm` | `approved=True` | Stop for confirmation. A draft can still be prepared when confirmation is its final boundary. |

`Procedure.decide(facts)` returns the ordered prefix through the first
unmet check and the reason, or all steps and `None`. With a resolver, a
blocking result returns a direct notice before model generation. The host
must be able to evaluate these facts at admission. Without a resolver the
model receives the conditional checklist as guidance. In both cases,
conditional drafts and the reply check restrict capability dispatch to
explicitly attested read pairs in `procedure_tools` with no declared effects.
This restriction narrows existing grants. The host owns enforcement on
all other surfaces, including outbound messaging and tools that bypass
the capability catalog. Never use a checklist or a fact as a grant.

## What becomes automatic

- Standing instructions and explicit corrections take effect immediately.
- Only a committed successful run is eligible for inferred learning. A
  failed, cancelled or denied run contributes no inferred example. The local
  observer is best effort, has a three-second budget and never replays work.
  Its failure leaves the committed result intact. A different worker can
  observe a terminal run before local feedback processing has finished.
- A successful request with steps but no independent outcome can produce a
  review draft. A typed extractor proposal follows the same rule.
- Two matching, verified examples with distinct stable event IDs can
  establish a new method. A different method for an occupied slot needs
  review. Two complete matching sequences of approved read tools also
  qualify. Use a host verifier when several attempts represent one job.
- Pre-upgrade candidates without evidence do not count toward promotion.
  Existing active procedures remain available as legacy revisions.
  Upgrade all writers together. Earlier engines do not understand variants.

A host can provide `EngineExtensions.procedure_outcome(context, run_id, plan)`
as an async function. It must return a `ProcedureOutcome` or `None` within
two seconds. Use a stable reference to the independently checked work,
including across retries. A model's answer is not proof. Alternatively the
host can submit [verified demonstrations](personal-procedures.md#host-integration)
directly. A host can report later feedback for an exact active version.

~~~python
from openagent_core.learning.personal_procedures import PersonalProcedures
from openagent_core.learning.procedure_feedback import ProcedureOutcome, record_outcome

library = PersonalProcedures(agent, runtime)
views = await library.list(context)
# Keep the revision selected when the work actually used this method.
await record_outcome(agent, runtime, context, task, revision,
                     ProcedureOutcome(event_id, "verified"))
~~~

`verified` means the method worked. `method_error` requires a failure
attributable to the method. Use `unrelated` for service interruptions and
`unknown` when no result was measured. Counts cover up to 32 recent
entries per revision. A prompt use without an outcome is recorded as
unknown. Matching references count once within the retained window.
Corrections are associated with the replaced version. Duplicate identical
plans share a slot. Automatic maintenance suspends an inferred verified
method after three consecutive attributed failures. Unrelated or unknown
results do not count. A verified result or resumption resets the streak.
Pinned methods stay active. Inactivity of 90 days is a review signal only.

## Learning from an existing source

`Impara da questa conversazione` or `Learn from this conversation` reviews
an eligible private sequence anchored to the last task, up to eight turns.
Core rereads the original requests under replay authorization. It accepts
recognized instructions or verified serial reads. It rejects ambiguous,
incomplete or failed traces. The in-memory references do not survive restart.
No additional model is selected by Core.

`Impara dal documento <id>` or `Learn from document <id>` asks the host's
async `EngineExtensions.procedure_document(context, id)` for a guide. Use a
32-character lowercase hexadecimal handle. The host must authorize the
current principal on every read and return text of at most 64,000 characters
or `None` on revocation. Keep this callback fast and read-only. Source
checks run again before publication. Core retains the handle and digest.
A changed or inaccessible source prevents recall until a new version is
reviewed. A short numbered guide can use the built-in parser. For other
documents the optional trusted `procedure_extractor` receives the text
only on this explicit path and must return a complete typed procedure.
Respect the source's processing policy, including any external inference.
A document always requires review. Free-form shared procedures remain in
the separate [review workflow](skills.md#approved-procedures).

## Controls and settings integration

| Italian | English |
| --- | --- |
| Mostra le mie procedure | Show my procedures |
| Mostra le procedure proposte | Show proposed procedures |
| Approva procedura &lt;revisione&gt; | Approve procedure &lt;revision&gt; |
| Rifiuta procedura &lt;revisione&gt; | Reject procedure &lt;revision&gt; |
| Sospendi la procedura per i report vendite | Pause the procedure for sales reports |
| Riattiva la procedura per i report vendite | Resume the procedure for sales reports |
| Proteggi la procedura per i report vendite | Pin the procedure for sales reports |
| Annulla la procedura per i report vendite | Undo the procedure for sales reports |
| Dimentica la procedura per i report vendite | Forget the procedure for sales reports |

The proposal preview shows the previous and proposed steps with decision
commands for that exact revision. Rejection suppresses the same inferred
plan until replaced or forgotten. A new accepted revision invalidates stale
reviews. An undo issues a fresh revision to fence delayed results.

`PersonalProcedures.version == 2` exposes the same decisions to authenticated
settings surfaces. Use `await library.list(context, proposals=True)` for
drafts. Each active view gives the task, origin, state, revision, created
time, current and prior plan and corresponding recent health when available.
Call `await library.change(context, task, action, expected=revision)` with
`approve`, `reject`, `paused`, `active`, `pinned`, `undo` or `forget`.
Use `await library.clear(context)` to erase the partition. No model tool,
HTTP route or product UI is installed. Adopt the matching Core and storage
builds, grant the private resource explicitly, and avoid submitting the same
source through an existing independent learner.

See the [local qualification](qualification/procedure-lifecycle.md).

## Separating teaching from execution

Set `EngineExtensions(acknowledge_procedure_edits=True)` to respond to
a recognized explicit instruction or correction with the saved steps.
This turn invokes neither the model nor a tool and earns no outcome credit.
A subsequent request still runs under its own permissions. The default
keeps existing embedded hosts' execution behavior.
