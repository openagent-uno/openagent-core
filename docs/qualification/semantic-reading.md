# Private multi-document reading in Core 1.2.15

## What the trials measure

Two local Qwen3 models answered synthetic Italian and English questions.
Each pair used the same question, file contents, read permissions, dependency
graph, model weights, generation settings and maximum of 17 calls. Both sides
read each source once through a registered tool backed by a temporary file.
The order of the systems alternated. Greedy generation allowed 216 tokens
per call with thinking disabled. The count includes reviews and retries.

OpenAgent took the normal private chat route. It retained the authorized
originals through synthesis. [Hermes Kanban](https://github.com/NousResearch/hermes-agent/tree/d8778557d325ba4ad5c7da02ec9717c7e7b72e66)
ran its own SQLite board, dispatch, requests for changes, review and
completion. The dispatcher used the same supplied MLX worker as in the
[earlier comparison](https://github.com/openagent-uno/openagent/blob/361bd6680668f2d99b7a5a00dcb44a78361b9c0f/docs/qualification/document-reasoning.md).
Its final task received checked branch results. The strategies differ in
prompts, evidence retained and verification. This comparison cannot isolate
scheduler performance or predict the performance of default Hermes workers,
other model families, or either product as a whole.

The exact score requires a result ready for review in OpenAgent or done
in Hermes, equal to the expected string after trimming outer whitespace.
Blocked and unfinished attempts count against accuracy. The permissive
check counts any completed answer containing the expected token, ignoring
case. It can count contradictory statements and lists of options as hits.

* The 15 development questions include eight reading cases and seven
  questions from the prior document trial with no deterministic solution
  in Core. These informed prompt and retry design.
* The [14 additional cases](semantic-reading-cases.json) were set aside
  before development. The runtime files were frozen before scoring these
  new trials. The questions include corrections, ownership, translation,
  conflicting instructions and a four-document substitution chain. They
  are small, hand-written examples. The two models see the same questions.
* Nine separately scored document cases have deterministic checks. They
  are excluded from the semantic score. A regression test asserts that
  all 14 additional cases still require a model decision.

## Results

| Set | Model | Core 1.2.13 | Core 1.2.15 | Hermes |
| --- | --- | --- | --- | --- |
| Additional | 1.7B | 4/14 | 7/14 | 2/14 |
| Additional | 4B | 10/14 | 12/14 | 9/14 |
| Additional | Both | 14/28 | 19/28 | 11/28 |
| Development | 1.7B | 6/15 | 9/15 | 0/15 |
| Development | 4B | 12/15 | 12/15 | 12/15 |
| Development | Both | 18/30 | 21/30 | 12/30 |
| Semantic total | 1.7B | 10/29 | 16/29 | 2/29 |
| Semantic total | 4B | 22/29 | 24/29 | 21/29 |
| Semantic total | Both | 32/58 | 40/58 | 23/58 |
| Calculated | Both | 18/18 | 18/18 | 7/18 |
| All closed questions | Both | 50/76 | 58/76 | 30/76 |

The next table excludes the calculated questions. The two subsets
are listed separately so that the effect of tuning is visible.

| Set | System | Exact | Other answer | Unfinished | Contains token | Calls | Reads | Input tokens | Output tokens |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Additional | Core 1.2.13 | 14 | 8 | 6 | 14 | 204 | 68 | 31022 | 1460 |
| Additional | Core 1.2.15 | 19 | 6 | 3 | 19 | 208 | 68 | 30127 | 4142 |
| Additional | Hermes | 11 | 15 | 2 | 14 | 200 | 68 | 52140 | 2456 |
| Development | Core 1.2.13 | 18 | 7 | 5 | 18 | 190 | 70 | 27295 | 845 |
| Development | Core 1.2.15 | 21 | 6 | 3 | 22 | 200 | 70 | 27875 | 3207 |
| Development | Hermes | 12 | 18 | 0 | 20 | 204 | 70 | 50388 | 1969 |

Of the 28 additional pairs, both strategies were exact on 10, only
Core 1.2.15 on 9, only Hermes on 1 and neither on 8.
Outcomes by model are correlated. Treat these as descriptive counts.

On the new questions Core 1.2.15 used eight more model calls than the
Hermes configuration. It consumed fewer input tokens and generated more
output tokens. Do not infer price or latency from the call count alone.

The 4B model solved the new ownership and substitution questions. It
withheld the workshop location and the parcel identifier. The smaller
model still chose the wrong person in two staffing or permission cases,
misread a proposal as confirmation and struggled with indirect references.
Both views can converge on the same error. A retry can recover a missing
answer, but cannot repair a wrong first-round consensus.

There were also regressions on development questions. The 4B model
previously solved the split-status and policy questions. It now withheld
the former and returned an incorrect person on the latter. The 1.7B
model withheld a previously correct answer about a superseded decision.
These losses are included in the tables.

The final changes to the open explanation path followed the short-answer
runs. They changed citation handling only for open questions. Open answers
are excluded from all numbers above. Their assessment requires checking
the explanation and references against the full documents.

## Reproduction

Use the engine and SQLite dependencies. Run the following tests from
the Core root with Python 3.11.

```sh
python -m pytest -q tests/public/{test_private_teams,test_document_reasoning,test_semantic_reading,test_semantic_reading_corpus,test_workroom}.py
```

For inference use MLX 0.33.0 and mlx-lm 0.32.2. The two model revisions
are Qwen3-1.7B-4bit at `3b1b1768f8f8cf8351c712464f906e86c2b8269e`
and Qwen3-4B-Instruct-2507-4bit at `50d427756c6b1b2fe0c0a10f67fbda1fc8e82c1b`.
The Hermes interpreter used Python 3.14.2 in a separate environment.
Use a trusted checkout at the Hermes commit linked above.

Put the [paired experiment scripts](https://github.com/openagent-uno/openagent/tree/361bd6680668f2d99b7a5a00dcb44a78361b9c0f/scripts)
on PYTHONPATH. Set MODEL, HERMES_CHECKOUT and HERMES_PYTHON to absolute paths.
Repeat for each model with fresh output paths. The scorer rejects missing
pairs, unexpected reads, graph changes and inconsistent outcomes. The JSONL
outputs contain synthetic inputs and complete model traces.

```sh
python - "$MODEL" "$HERMES_CHECKOUT" "$HERMES_PYTHON" "$MODEL.private.jsonl" <<'PY'
import argparse, asyncio, hashlib, json, sys
from pathlib import Path
import compare_private_teams as trial
from score_private_teams import score

raw = Path("docs/qualification/semantic-reading-cases.json").read_bytes()
assert hashlib.sha256(raw).hexdigest() == "0022af568660f267bb9495b022e61d5430b511e2b5e9fc0cf8de6bbc99022c53"
trial.CASES = json.loads(raw)
model, hermes, python, output = map(Path, sys.argv[1:])
opts = argparse.Namespace(model=model, hermes=hermes, python=python,
                          output=output, case=None, documents=False, reading=False)
asyncio.run(trial.main(opts))
print(json.dumps(score(output, trial.CASES), indent=2))
PY
python -m compare_private_teams "$MODEL" "$HERMES_CHECKOUT" "$HERMES_PYTHON" "$MODEL.reading.jsonl" --reading
python -m compare_private_teams "$MODEL" "$HERMES_CHECKOUT" "$HERMES_PYTHON" "$MODEL.documents.jsonl" --documents
python -m score_private_teams --reading "$MODEL.reading.jsonl"
python -m score_private_teams --documents "$MODEL.documents.jsonl"
```

The previous reading implementation used the published Core 1.2.13
wheels. Core 1.2.14 changed the handling of missing answers after tools.
See the [release notes](../releases/v1.2.15.md) for the limits of
agreement, evidence references and filename checks.
