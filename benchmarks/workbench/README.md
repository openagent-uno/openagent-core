# Workbench

Thirty synthetic tasks per seed across nine generated datasets. They cover
arithmetic, filtering, reconciliation, temporal reasoning, dependency graphs,
triage, config changes and scheduling. Data repeats across tasks. New seeds
hold out input values only. This suite measures neither general autonomy nor
the quality of user-facing explanations.

Run on a disposable Linux Docker host as UID 1000 with a local OpenAI-compatible
model. Pin and record image digests, model revision, server flags and optional
sampling overrides. Provide CLI images named `race-pi` (pi), `race-hermes-pyc`
(hermes), and an IMAGE containing the product's openagent-task-run. Each must
support bash, a writable /home/node, Python 3 and the invocation in run.py.
For isolated, preview and transform use a product image containing the isolated task
adapter and set AGENT_PYTHON to the Python interpreter in that environment.
The product adapter requires a disposable guest with explicit shell authority.
Do not mount secrets. The recorder receives synthetic prompts and saves raw
requests and completions. Never point it at private traffic.

```sh
export RACE_ROOT="$PWD/evidence" RACE_MODEL="local-model"
export IMAGE=full-agent ISOLATED_IMAGE=isolated-agent PREVIEW_IMAGE=isolated-agent
export TRANSFORM_IMAGE=isolated-agent AGENT_PYTHON=python3
mkdir -p "$RACE_ROOT/rec-out"
docker network create --internal vx-isolated
docker run -d --name bench-recorder --user 1000:1000 \
  --add-host host.docker.internal:host-gateway \
  -e UP=host.docker.internal:8099 -e MODEL="$RACE_MODEL" \
  -v "$RACE_ROOT/rec-out:/rec" -v "$PWD/recorder.py:/recorder.py:ro" \
  python:3.12-slim python /recorder.py
docker network connect --alias recorder vx-isolated bench-recorder
python3 -m unittest test_grading
for seed in 471 839 1447; do
  python3 series.py "$seed" pi hermes openagent isolated preview transform || break
done
python3 report.py "$RACE_ROOT/runs" 471,839,1447 transform preview pi hermes openagent isolated
docker rm -f bench-recorder
docker network rm vx-isolated
```

The runner rotates agents by task. Each job gets a fresh process, 120 seconds,
the same message and a writable work directory. The engine is shared and can
cache prefixes. The preview variant authorizes an automatic read of the first
512 bytes. Transform reads up to 1 MiB, presents a bounded structural sample, and provides a Python transformation tool. Count this local read separately from model tool calls. No expected
answer is passed to the product. Only two regular files may remain in /work.
Input bytes, JSON type, keys, values and array order must match. Object order
is irrelevant and equivalent JSON numbers compare equal. Timeouts and failed
processes count as misses. The report refuses missing results and rechecks
file outcomes. Use a fresh evidence root for every image revision. The
runner resumes completed jobs in that root. Keep partial runs separately.

For a speed claim, compare paired wall times on joint successes, report all
misses and repeat with fresh inputs. Separate server startup, model time,
background review and end-to-end user latency. This suite alone cannot
establish a lead on interactive chat, code changes or long-running tasks.

For a separate low-reasoning series on a compatible server, use a fresh
evidence directory and set the recorder environment variable
`FORCE={"chat_template_kwargs":{"enable_thinking":false},"temperature":0}`
for **every** participant. Set `RACE_DIRECT=1` for the runner to request that
same template setting in the preview and transform adapters. Check actual
reasoning token counters in receipts. Never compare a tuned participant
against a control running under a different reasoning policy.

## Additional families and artifact-only mode

Set `WORKBENCH_EXTENDED=1` for the runner, series and report processes
to select eight additional families. Use a fresh evidence root per suite.
These cover grouped inventory, half-open intervals, per-item rounding,
quoted messages, frequency ties, multiset subtraction, overnight spans
and missing observations. Records vary by seed. The prompts and grading
rules do not. Inspect failures where the intended scalar shape was implicit.
The evaluator treats a scalar wrapped in an object as an incorrect shape.

The `routed` adapter uses `ROUTED_IMAGE`, a product with automatic
isolated task selection and artifact-only delivery. The host supplies
authorized input and output filenames. No semantic validator or expected
answer is passed to the agent. The external checker grades the full file.
A host receipt replaces the model's final prose. Never compare the time
with the ordinary authenticated chat path as if those services were equal.
