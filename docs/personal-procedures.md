# Learning a personal procedure

On an authorized private turn, Core can remember how one user wants a
particular kind of work done. A procedure is an ordered checklist of two
to ten distinct steps. It can include a stop condition. The agent sees the
checklist on matching future requests, including in other conversations
and after a restart. A checklist cannot start a job or grant permission.
Checks, approval gates and tool policies remain the host's responsibility.
Use [verified goals](session-goal.md) to require independent evidence.

## Teaching through conversation

The following example works with the built-in Italian recognizer.

> Quando correggi un bug, prima riproduci il problema, poi individua la causa, correggilo, esegui i test e se falliscono, fermati.

On a later request such as `Correggi questo bug`, the prompt contains
the following ordered guidance.

1. Reproduce the issue safely
2. Identify the root cause
3. Prepare a minimal fix within the authorized scope
4. Run relevant authorized tests
5. If tests fail, stop and report failures

A separate example uses a checklist with a condition on its inputs.

> For reports always collect the data, if data is missing, ask me, then check totals and summarize.

An explicit standing instruction or correction applies immediately.
A regular request such as `Prepare a report: collect data, verify the sources,
then make a table` can produce a private draft after a successful turn.
Repeating a request, or having the model say it worked, never establishes
that a method has been verified. Automatic adoption needs two independent,
matching verified results. An explicit confirmation after a successful
example in the same conversation can establish the user's preference
immediately. The built-in recognizer uses no extra inference.

See [context, conditions and feedback](procedure-lifecycle.md) for the V2
management API and its integration with the runtime.

A successful turn can be followed by a correction in the same conversation.
For example, after a report ending with a table, `No, verifica i totali prima
di preparare la tabella` inserts the totals check or moves it before the
table. To replace the sequence, say `No, prima verifica i totali, poi
evidenzia le differenze`. Feedback references the prior successful run and
the procedure revision visible then. Concurrent edits fence stale feedback.
To add a last step, say `Aggiungi anche le fonti alla fine`.
The executor keeps at most 256 recent references. After a restart, teach
a complete sequence or run a fresh example before referring to it.

| Italian control | English control | Effect |
| --- | --- | --- |
| Mostra le mie procedure | Show my procedures | Display the active steps directly, without inference |
| Annulla la procedura per i report | Undo the procedure for reports | Undo the latest change to that checklist |
| Dimentica la procedura per i report | Forget the procedure for reports | Erase all versions and candidates for that task |
| Dimentica le mie procedure | Forget my procedures | Erase the user's procedure history in this scope |
| Disattiva l'apprendimento | Pause personal learning | Pause automatic recall and learning of both preferences and procedures |
| Riattiva l'apprendimento | Resume personal learning | Resume both |

The preference-only erase control and the procedure-only erase control are
separate. Explicit inspection and deletion remain available while paused.
Deleting a source conversation through `MemoryDB.purge_session` also
invalidates a checklist derived from it, including an amendment in another
conversation or a promotion supported by two conversations.

## Recognition and limits

The vocabulary in `openagent_core.learning.procedure_signals` covers reports,
code, bugs, comparisons, exports, summaries, meetings, support, invoices,
research and reviews. The built-in recognizer accepts short English and
Italian instructions, including a heading followed by a continuous numbered
list. It requires a recognized sequence and rejects unknown steps as a unit.
It skips quoted examples, commands, attachments, steering, obvious temporary
instructions, arbitrary multiline content and inputs over 900 characters.
A question can recall the matching checklist without teaching a new one.
Ambiguous topics do not select a saved checklist. Classification is heuristic.
Individual one-off instructions always take precedence over stored guidance.

Core stores closed task and step identifiers, opaque revisions, hashed
event references and source session links. Each task and variant retains at most one
verified candidate, one review draft, one rejected plan, one active revision
and one predecessor. A rejected plan suppresses automatic re-proposal of
the same steps. Amending a checklist
preserves the source links, up to 32 conversations. Restating the full
sequence starts a fresh lineage. A guide retains an opaque handle and a content digest for live access checks.
The learning tables contain no tool names,
arguments, result bodies, model completions, pasted prompts or free-form
user instructions. Ordinary run history follows the host's retention policy.
Reusable free-form instructions for other people go through the separate
[review workflow](skills.md#approved-procedures).

## Host integration

Use the [personal learning policy](personal-learning.md#host-contract)
for the authenticated `personal_defaults` resource. Core requires read and
publish grants for reuse, checks them again at publication, and requires
write for a change. The scope includes identity authority, tenant, user,
agent and catalog partition. Hosts can also supply an authenticated
procedure context to isolate project or customer workflows. Group, delegated, restricted-tool, child and
deferred work cannot consume private procedures. Use
`agent.config["personal_learning"] = False` for proposal-only deployments.

A host may allow feedback on an actual tool sequence. Bind exact, trusted
read-only source and tool pairs to supported step IDs.

```python
from openagent_core.extensions import EngineExtensions

extensions = EngineExtensions(procedure_tools={
    ("records", "lookup"): "search",
    ("records", "details"): "read",
})
```

With this mapping, `Perfetto, fai sempre così` after a successful private
request can adopt the observed steps. The previous request must have a
recognized task. Core reauthorizes run history and replay. It requires a
complete event page of at most 256 entries, at most 32 sequential calls,
matching invocation and completion bindings, empty declared effects and
affirmative structured success. Repeated adjacent reads collapse into
one step. Two independent executions of the same attested read sequence
can also establish a method. Missing receipts, overlapping calls, unknown
bindings and errors discard the demonstration. Never bind a tool based on its name alone.
The host must attest that its source performs only safe reads and that
the result contract reflects actual success. No tools are replayed.

For independently verified user actions outside chat, call the host API
once per successful demonstration using a stable event ID. A retry of the
same candidate does not count as another confirmation.

```python
from openagent_core.learning.procedures import Procedure, observe_procedure

await observe_procedure(
    agent, runtime, context, event_id,
    Procedure("invoices", ("read", "deduplicate", "totals")),
)
```

A trusted asynchronous `EngineExtensions.procedure_extractor(context, text)`
can recognize alternative phrasing on eligible user turns with one known
topic. It has two seconds and returns a matching typed `Procedure` or
`None`. Its proposals require corroboration. It receives private text and
must respect the host's processing policy. No external classifier is enabled
by default.

For an authorized management surface, `ProcedureStore(agent.memory_db)` in
`openagent_core.learning.procedure_store` exposes `read(ctx)`, conditional
`undo(ctx, task, expected=revision)` and `forget(ctx, task)`. It is a trusted
storage interface. Enforce the same authentication and grants before use.
The current revision changes on undo, so earlier feedback cannot silently
edit a restored procedure.


## Verification

See [V2 qualification](qualification/procedure-lifecycle.md) and the
[initial package and migration checks](qualification/personal-procedures.md).
