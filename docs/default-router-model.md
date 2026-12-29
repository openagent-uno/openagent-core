# Default router model

A session without a model pin starts on the **default router**: the model
whose `models.is_classifier` flag is set (the column name predates this
meaning; no classifier call exists). Without one, the first enabled language
model in catalog order (provider name, framework, model) is used.

The engine passes the execution's full audience to the host for `model.list`
before reading the catalog and for `model.use` when resolving a pin or
checking an automatic route. A delegated run uses its own session and
inherits the parent's audience. The host can deny a model before inference.

Automatic routing passes the allowed tools to language models by default.
Discovery may list only `chat` in a model's capabilities. Such rows are
eligible for tool turns as both the primary model and a backup. Enabled
state, budget, required input modalities and host authorization still
determine which routes can run. This also applies to previously stored
catalog entries.

## Delegated observations and unavailable members

The coordinator sees the input modalities of catalog members. A delegated
member receives the task and original attachments in a fresh session. Give
it the verified target and relevant context explicitly. Earlier tool previews
belong to the parent.

The runtime checks active model cooldowns before delegating. A failed
member returns a public error code and a message from Core's allowlist.
The coordinator receives no provider diagnostics. In one parent run, the
same failed task cannot start another child on the same member. A model or
account availability failure also excludes that member for different tasks
in the run. With cooldowns enabled, a cached team remembers an explicit
`model_unavailable` refusal for two minutes in the same execution context.
Changing the catalog rebuilds the team. A blocked request has
`dispatched: false`. A dispatched child
may already have taken actions. Check effects before continuing.

The source test in `tests/public/test_team_model_catalog_delegation.py`
uses the runtime and a scripted provider to verify one failed child, a safe
reason visible to the coordinator and no repeated dispatch.

## Invariant

- At most one model carries the flag. Setting it on one model clears it on
  every other model in the same write.
- Only an enabled language model of an enabled provider can carry it.
  Disabling the model, or its provider, clears the flag; re-enabling does not
  restore it.
- `MemoryDB.set_model_is_classifier(id, True)` and an explicit
  `is_classifier: true` in `update_model_fields` refuse an ineligible model
  with `ValueError`. Bulk upserts store the flag only when the model is
  eligible.

SQLite triggers on `models` and `providers` enforce this in the statement
that writes, so the rule also holds for other writers of the same database
(the model-manager MCP, host SQL).

## Repair of existing state

Opening the database repairs state written by earlier releases: flags on
disabled models, on models of disabled providers, on non-language models and
duplicates are cleared. The row kept is the one the dispatcher already routed
to — the first eligible flagged model in catalog order — so the repair never
changes which model a deployment uses. A repair logs one warning naming the
kept and cleared model ids. A consistent database is not written to.

## Reading the effective default

`ProviderModelAdmin.default_model(context)` (`model.read`) returns the
public model row the runner starts unpinned sessions on, plus `reason`:
`"router_flag"` for the stored default, `"first_enabled"` when none is set, or
`None` when no language model is enabled. `MemoryDB.get_default_router()` is
the storage-level equivalent. Budget exclusions and session pins are applied
per turn and are not part of this answer.
