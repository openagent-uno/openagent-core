# External model catalog

Model discovery and pricing can consult a public cross-vendor catalog,
`https://openrouter.ai/api/v1/models`, that no configured provider row names:

- `models.discovery.list_provider_models` falls back to it when a provider has
  no key, or when the provider's own model list fails or is empty;
- pricing lookups prime it in the background on a cache miss;
- `models.catalog.warm_pricing_cache` awaits it at startup when a host calls it.

A host that must contact only the endpoints it configured can forbid these
requests. Examples are an installation without Internet access and one whose
models all run on its own machines. Set this in the instance environment that
the host passes to `RuntimeSettings`:

```
OPENAGENT_EXTERNAL_MODEL_CATALOG=off
```

`off`, `0`, `false`, `no` and `disabled` forbid the catalog, in any letter
case. Any other value, or no value, keeps the existing behaviour. The public
helper is `openagent_core.configuration.external_model_catalog_allowed()`.

## What changes when it is off

| Path | Behaviour |
| --- | --- |
| Discovery fallback | Returns an empty list and logs `discovery.external_catalog_disabled`. |
| Background pricing prime | Schedules no task. |
| `warm_pricing_cache()` | Returns `False` without a request. |
| Pricing and context-window lookups | Use what the model row and the built-in tables declare. A model with no declared price reports no cost. |

Discovery through a configured provider is unaffected. A provider row with a
`base_url` is still asked for its own `/models`, with its own key. A provider
row that names OpenRouter itself is a configured provider and keeps working.

The switch covers this catalog only. It does not restrict provider endpoints,
MCP servers, tools or any other request a host configured.

## Declaring what the catalog would have supplied

A host that serves its own models should declare their facts on the model row
instead of relying on a lookup:

- `metadata.context`: the context window in tokens. The runtime publishes it
  on the model object, where compaction reads it first.
- `metadata.capabilities`: for example `["chat", "tools"]`. A model without
  `tools` is not chosen as an automatic backup for a request that needs them.
- `metadata.input_modalities`: for example `["text"]`.

## Verification

`tests/public/test_external_model_catalog.py` replaces the catalog URL with a
loopback fixture that counts requests. It checks that the default still
contacts the catalog once, that `off` produces zero requests on all three
paths, that a configured provider's own endpoint is still discovered, and that
a failing configured endpoint does not fall back to the catalog.

These tests were written with this change and must be run in a Core
development environment (`python -m pytest tests/public/test_external_model_catalog.py`).
They do not cover a packaged release or a consumer's installation.
