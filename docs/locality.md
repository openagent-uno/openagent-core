# Model locality and unknown outcomes

An agent can be told where its models may run. A catalog row states it in its
metadata:

```json
{"model": "small-instruct-q4", "metadata": {"locality": "local"}}
```

`locality: "local"` means inference stays inside the deployment's own
perimeter. Nothing is inferred from a `base_url`: a private address can be a
proxy to a remote vendor.

## Policy

The host chooses the policy for a runtime with environment variables, read
once per process:

| Variable | Meaning |
| --- | --- |
| `OPENAGENT_LOCALITY` | `any`, `local_only` or `prefer_local` |
| `OPENAGENT_LOCALITY_RESERVES` | comma-separated runtime ids allowed with `prefer_local` |
| `OPENAGENT_LOCALITY_ENDPOINTS` | comma-separated base URLs the host declares local |

Without `OPENAGENT_LOCALITY`, configuration may set it with
`set_locality_policy(raw)`, where `raw` is `{"mode": …, "reserves": […]}`. A
policy set by the host environment is **locked** for the life of the process:
configuration can neither widen nor replace it.

| Mode | Roster and fallback chains |
| --- | --- |
| `any` (default) | unchanged |
| `local_only` | only rows with `locality: "local"`; when none can answer, the turn fails with the provider's error |
| `prefer_local` | local rows plus the runtime ids listed in `reserves`; no other model is used as a fallback, even with `fallback_priority` |

An unknown mode is treated as `local_only`: a typo never widens where data may
go. The policy applies after the standby lane of `routing.local_fallback` and
to automatic catalog recovery as well.

## Enforcement (contract 1)

Filtering the roster and the fallback chains is routing. The guarantee is
enforced where a request leaves the runtime, for every request:

- **Model attempts.** `provider_admission` checks each attempt, synchronous or
  streaming, retries and fallbacks included, against the policy in force at
  that moment. It covers a session pinned to another model, workflow
  overrides, team members, the router model, a model built from a bare string
  and a model built before the policy changed.
- **Audio.** Transcription and speech rows are filtered the same way. Under a
  policy, transcription never falls back to an `OPENAI_API_KEY` from the
  environment.
- **Embeddings.** The embedding endpoint must be a host-declared local
  endpoint. Any process that forwards `OPENAGENT_EMBEDDING_*` to a
  subprocess must forward `OPENAGENT_LOCALITY*` too.
- **Images and video.** Typed catalog routes (`catalog_routes`, used for
  images, transcription and speech) keep only allowed rows. The builtin
  `media-gen` server ignores an `OPENAGENT_IMAGE_BASE_URL` that is not local,
  never falls back to `OPENAI_API_KEY`, selects catalog rows with the same
  rule, and refuses video generation, whose only backend is remote.
- **Builtin subprocesses.** Every builtin MCP subprocess receives
  `OPENAGENT_LOCALITY`, `OPENAGENT_LOCALITY_RESERVES` and
  `OPENAGENT_LOCALITY_ENDPOINTS` from the runtime, so the policy holds there.

The policy covers the destinations of model providers (chat, vision,
transcription, speech, images, embeddings). Tools that reach other services
(web search, connectors, MCP servers configured by the operator) follow their
own policy; the locality policy does not decide where a tool sends data.

A request may go to:

1. a host-declared local endpoint: the request's base URL equals one of
   `OPENAGENT_LOCALITY_ENDPOINTS`, or lies below it on the same path. When the
   host declares endpoints, a row's metadata alone is not enough. An agent
   able to edit its own catalog therefore cannot declare a remote row local;
2. when the host declared no endpoints, a row whose catalog metadata says
   `locality: "local"`, for the endpoint it was built for;
3. with `prefer_local`, a model whose runtime id is a named reserve.

A session pinned to a model the policy does not allow (or an explicit
override) is refused with the same error when its turn starts: it is never
answered by another allowed model, and never fails as a generic error.

Anything else fails before any byte is sent with `ModelProviderError`, status
403, code `locality_refused`. It is not retried and it is logged as
`router.locality_refused`. An endpoint declaration that cannot be parsed
counts no endpoint as local.

## Attestation

`openagent_core.models.locality.attestation()` returns what the process
enforces:

```json
{"contract": 1, "mode": "local_only", "reserves": [], "source": "environment",
 "hostLocked": true, "localEndpoints": 1,
 "enforcement": ["model_attempts", "audio", "embeddings", "images", "subprocesses"]}
```

A host relies on a restrictive policy only when the runtime it starts
attests `contract >= 1` and the mode it asked for. Earlier versions have no
`attestation()` and ignore the variables: a host must not treat a policy as
active on them.

## Public error codes

A failed run carries one of `core/public_errors.PUBLIC_MESSAGES`' codes,
classified from the original exception and kept across the runner's error
events (`additional_data.public_code`). Three are specific to this page:

| Code | When | Retry offered |
| --- | --- | --- |
| `locality_refused` | the model's destination is not allowed | no |
| `outcome_unknown` | the provider's code was `request_outcome_unknown` | no |
| `provider_unavailable` | the model's server answered 503 (out of capacity, starting); nothing was processed | yes |

With `prefer_local`, a local model without capacity (503, nothing admitted)
falls back to the named reserves only; with `local_only` the turn fails with
`provider_unavailable` and nothing is sent elsewhere.

## Unknown outcomes

A provider error whose code is `request_outcome_unknown` means the upstream
accepted the request and did not finish it. The same work may be running, so
it is never replayed on a fallback model, whatever the policy. OpenAI-compatible
errors keep the code of their body on `ModelProviderError.code`. Servers that
send this code should also send `x-should-retry: false`, which the OpenAI SDK
honours, so the client does not repeat the request either.

Tests: `tests/public/test_locality_policy.py`,
`tests/public/test_locality_enforcement.py`,
`tests/public/test_public_errors_locality.py`.
