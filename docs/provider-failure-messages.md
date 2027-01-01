# Provider failure messages

A failed run carries a stable public code from
`openagent_core.core.public_errors`; hosts and channel bridges show
`PUBLIC_MESSAGES[code]` and never the provider's diagnostic. The durable run
record stores `error_code` and `error_public` next to `error_type`.

| Code | Cause | Retry helps? |
| --- | --- | --- |
| `credit_exhausted` | HTTP 402, "insufficient balance", "payment required", "credit balance is too low" | No: recharge the provider account or choose another model |
| `quota_exhausted` | Usage quota or allowance exhausted (`insufficient_quota`, usage limit) | Not until the quota resets |
| `request_too_large` | HTTP 413 or a request-body size limit of the model endpoint | No: shorten the conversation, drop attachments or choose another model |
| `context_length` | The model's context window is exceeded | No |
| `rate_limit` | Temporary request-rate limit (HTTP 429) | Yes, after the interval |
| `incomplete_after_tools` | Tool activity ended without a final answer and a safe synthesis was unavailable or failed | No. Check completed actions before continuing |
| `output_limit` | The model stopped at its output limit before a reply or an action was complete | No: ask for a shorter result or raise the output limit |
| `computer_unavailable` | The run's task computer could not be reached or started (`computer_tasks.ComputerUnavailable`): its node does not answer, or no placement could start. Not a model provider failure | Yes, once the machine is back; the run failed before any model call |

An exception that carries an allowlisted `public_code` attribute is
classified by it before its cause is read. The run binding of
`TaskComputerBroker.run_binding` raises `ComputerUnavailable` (code
`computer_unavailable`) when the host's `select` or `relocate` policy, provisioning or
attaching the run's computer fails with `CapabilityUnavailable`, so a connection timeout to a lost node is not reported as the model
provider timing out, and model fallback does not apply.

HTTP 402 and 413 are recognised by status code whatever exception wraps
them, including a rate-limit error raised by a retry layer, and by the
equivalent wording when the status survives only in the text.

`NON_RETRYABLE_CODES`, `is_retryable(code)` and `RunErrorClass.retryable`
tell a host whether to offer a retry. The agent and team runners also honor
this classification before starting another run attempt, including when a
host has configured multiple attempts.

## Output cut off during a tool call

A token limit or a content filter can stop generation inside the arguments of a
tool call. Some SDKs close the partial JSON, so a cut call can look valid while
fields are missing.

- When the provider reports a cut, or the last call ends inside its JSON, Core
  executes no call of that message. An earlier call in the same message is
  not executed either.
- For a recoverable cut, each rejected call receives a "NOT executed"
  result without its partial arguments. The model can propose a new batch.
  Three consecutive cut messages end the run with `output_limit`. A hard
  stop, such as a filter, can end it earlier.
- A provider's explicit output-token stop can also trigger a
  [tool-free continuation](final-answer.md#when-a-model-reaches-its-output-limit)
  of an empty or partial text answer. An unclassified stop alone cannot
  trigger an increase. A blocked continuation, exhausted attempts or an
  explicit output cap produces an error instead of attesting a partial reply.

Run `python -m pytest -q tests/public/test_truncated_tool_calls.py tests/public/test_output_recovery.py`.
