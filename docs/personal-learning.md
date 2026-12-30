# Personal learning in Core

This unreleased engine feature learns a small number of private settings across
conversations. See [personal procedures](personal-procedures.md) for private multi-step
checklists under the same authorization and pause controls. The existing
vault and [reviewed procedures](skills.md) remain
the place for long-form knowledge and reusable instructions.

## User experience

When the host allows personal memory, `AgentExecutor` examines the original
user message before ordinary inference. It recognizes short English and Italian
requests and corrections. No extra inference runs by default.

| Input | Effect |
| --- | --- |
| `Preferisco risposte brevi in italiano` | Save language and length immediately. |
| `Rispondimi in inglese` | A second independent request confirms the new choice. |
| `No, in inglese` | Replace the language immediately. |
| `Stavolta rispondi in italiano` | Leave the stored setting alone and suppress a conflicting language hint now. |
| `Nei report includi sempre le fonti` | Include the preference only for requests about reports. |
| `Quando scrivi codice, esegui sempre i test` | Suggest relevant authorized tests on code requests. |
| `Perfetto, fai sempre così` | Recognize a Markdown table or bullet list in the previous successful answer in this private session. |
| `Mostra le mie preferenze` / `Show my preferences` | List the saved keys and choices directly. |
| `Disattiva l'apprendimento` / `Pause personal learning` | Stop both learning and automatic recall for this user. |
| `Riattiva l'apprendimento` / `Resume personal learning` | Resume using saved settings. |
| `Dimentica le mie preferenze` / `Forget my preferences` | Erase confirmed, candidate and previous preferences. Procedures have a separate erase control. A pause stays in effect. |

The controls above are exact phrases on ordinary admitted turns. An embedding
can intercept commands or operations before they reach the executor. A direct
`Agent.run` call without a runtime identity cannot use personal learning.

The finite vocabulary in `openagent_core.learning.preferences.OPTIONS` covers
language, length, layout, tone, units, emoji, evidence, validation, reports and
file formats. A preference can apply generally or to reports, comparisons,
code, summaries or exports. More specific settings win. Natural language
classification is heuristic. Quoted examples, obvious one-off requests,
attachments, commands, multiline messages and long messages are excluded from
automatic classification. A model may disregard a hint. No preference supplies
a tool permission, a destination or arbitrary prompt text.

## Host contract

Use an engine with `MemoryDB` and an authenticated `ExecutionContext`.
The author, initiator, authority and sole recipient must be the same user.
The principal includes identity authority and tenant. The scope also includes
agent and catalog partition. Delegated, deferred, child and shared runs never
read or write these choices. Set `agent.config["personal_learning"] = False`
to turn off the whole feature, including the direct controls.

The host must explicitly support `ResourceRef("personal_defaults", tenant,
scope_digest)` in its memory policy. Hosts that reject unknown resources will
continue to reject this one until integrated. After authenticating the caller,
checking the agent and applying product policy, a host can use this branch
inside its authorizer.

```python
from openagent_core.learning.preferences import permits_preference_access

if resource.kind == "personal_defaults":
    return permits_preference_access(context, action, resource, audience=audience)
```

Core requires `memory.read` and `memory.publish` before recall and checks them
again during publication. Saving a choice requires `memory.write`. A denied
write leaves authorized reads available. The helpers do not widen membership
of a session, grant installation access or publish choices to a shared vault.

To learn from non-chat selections, supply an authenticated choice and the
stable ID of the actual user event. A retry of that event cannot count as a
second confirmation. Use `explicit=True` only for a deliberate saved default.

```python
from openagent_core.learning.preferences import Observation, observe_choice

await observe_choice(agent, runtime, context, event_id,
                     Observation("files", "csv", task="exports"))
```

An optional trusted `EngineExtensions(preference_extractor=...)` async callback
accepts `(context, text)` for unmatched eligible turns. It has a two-second
budget and returns a short sequence of typed `Observation` values. Invalid
keys and values are rejected. The callback sees private user text and must
comply with the host's data processing rules.

## Inspection, correction and retention

`PreferenceStore(agent.memory_db)` is a trusted storage interface. Bind it
only after the same authenticated private scope and memory policy checks.
`read(ctx)` returns active values. `revisions(ctx)` returns a previous value
and a revision token for each current setting. Pass that token to
`undo(ctx, slot, expected=token)` for a conditional single-setting undo.
`forget(ctx, slot)` removes one setting and its history.

The settings table retains at most one candidate, one confirmed setting
and one previous value per scope and slot, with an originating session ID
and hashed event reference. Purging that session removes its rows. Pausing
retains a scope digest separately. The executor holds up to 256 recent run
references in memory for explicit format feedback. It checks access to the
prior answer afresh. After restart the user needs a new example to refer to.
The extractor stores no transcript, output body or tool arguments. Normal
conversation retention and database backups follow the host's own policies.

Core tests in `tests/public/test_personal_learning.py` use synthetic users,
the runtime, SQLite, the actual engine prompt and a deterministic model.
They exercise cross-session recall, concurrent users, revocation, pausing,
purge, feedback, event retries and stale undo. They do not measure real
model adherence or assess a particular deployment.
