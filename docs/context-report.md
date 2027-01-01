# Context report

`openagent_core.core.context_report.build_context_report(agent, session_id)`
returns the complete context-window report for synchronous callers. Async hosts
use `await build_context_report_async(agent, session_id)` from the same module.
The report, token estimates, model-window lookup, recorded billing metrics and
empty/error behavior are identical. History is never truncated for reporting.

The async contract runs database reads and transcript tokenization through the
shared persistence worker. Runtime and execution ContextVars reach that worker;
cancellation drains admitted work before returning ownership to the caller.
It caches neither the report nor authorization. A host must recheck access
after awaiting a report and before publishing it. `SessionInspection` performs
both checks, and session commands and live stream reports use the async builder.

Catalog refresh on a cold static/fallback lookup remains a background task on
the host's event loop. The initial report uses the current catalog and retains
the existing fallback window; refresh does not delay that report. Catalog
response JSON decoding remains owned by the model discovery implementation.

A stream session measures after `TurnComplete` in a task of its own, so the
next message never waits for the measurement of the previous turn; see
[Turn latency](turn-latency.md#the-turn-ends-at-its-completion-frame).

Regression coverage is in `tests/public/test_async_context_report.py`: complete
report parity and freshness, event-loop availability, runtime context, worker
cancellation, empty/error fallbacks, lazy refresh and post-read authorization.

## Token vocabulary on a host without outbound access

Token counts use the `tiktoken` encoding of the model. The first use of an
encoding reads its vocabulary from the cache directory (`TIKTOKEN_CACHE_DIR`,
else the temporary directory) and downloads it when the cache lacks it. The
download has no time limit of its own, so the loader bounds it:

- one load is waited for at most 8 seconds from its start; counts that arrive
  together share it, and a count that finds an older load still hanging does
  not wait;
- when the load fails or does not answer in time, counts are estimated from
  the text length (four characters per token) and one warning names
  `TIKTOKEN_CACHE_DIR`;
- the vocabulary is asked for again after 10 minutes, never by every count,
  and never while an earlier download still hangs;
- a download that ends after the wait is used by the next count;
- a missing `tiktoken` package is reported once per model and is not retried.

The report therefore always returns, with estimated figures when the
vocabulary is absent. Compaction sizes a fold for a model window, so without
a tokenizer it uses its dense ratio (two characters per token) instead of
that estimate, as it did when the load raised; and it asks whether a model
has a tokenizer of its own by name, without loading a vocabulary. An image or host that must count exactly without
outbound access stores the vocabulary at build time and sets
`TIKTOKEN_CACHE_DIR` to that directory. Regression coverage:
`tests/public/test_tokenizer_unavailable.py`.
