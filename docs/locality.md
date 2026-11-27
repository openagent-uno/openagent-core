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

The host chooses the policy for a runtime with the environment variables
`OPENAGENT_LOCALITY` (`any`, `local_only`, `prefer_local`) and
`OPENAGENT_LOCALITY_RESERVES` (comma-separated runtime ids), read when the
dispatcher is built, or at any time with `set_locality_policy(raw)`, where
`raw` is `{"mode": …, "reserves": […]}`:

| Mode | Roster and fallback chains |
| --- | --- |
| `any` (default) | unchanged |
| `local_only` | only rows with `locality: "local"`; when none can answer, the turn fails with the provider's error |
| `prefer_local` | local rows plus the runtime ids listed in `reserves`; no other model is used as a fallback, even with `fallback_priority` |

An unknown mode is treated as `local_only`: a typo never widens where data may
go. The policy applies after the standby lane of `routing.local_fallback` and
to automatic catalog recovery as well.

## Unknown outcomes

A provider error whose code is `request_outcome_unknown` means the upstream
accepted the request and did not finish it. The same work may be running, so
it is never replayed on a fallback model, whatever the policy. OpenAI-compatible
errors keep the code of their body on `ModelProviderError.code`. Servers that
send this code should also send `x-should-retry: false`, which the OpenAI SDK
honours, so the client does not repeat the request either.

Tests: `tests/public/test_locality_policy.py`.
