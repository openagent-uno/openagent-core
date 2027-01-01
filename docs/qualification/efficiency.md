# Efficiency in Core 1.2.17

This report compares Core 1.2.17 with 1.2.16 on the same local models. It counts
model calls and tokens, and reads every answer. All data is synthetic. The
[results file](efficiency.json) contains each task, the counts and the answers.

Run the same comparison against any OpenAI-compatible server:

```sh
python benchmarks/efficiency.py run after.jsonl --url http://127.0.0.1:8000/v1
python benchmarks/efficiency.py compare before.jsonl after.jsonl
```

The script uses the real tool loop, private team, result pages and recap. A
second checkout on `PYTHONPATH` gives the numbers of an earlier version.

## Long private documents

Qwen3 4B answered 24 questions about files of 100 to 128 lines. They come from
the [1.2.16 trials](verified-work.md) and were not used to design this change.

| 24 questions | 1.2.16 | 1.2.17 | Change |
| --- | --- | --- | --- |
| Model calls | 257 | 217 | -16% |
| Tokens, input and output | 236,486 | 173,218 | -27% |

22 answers are identical. In the other two, 1.2.17 answers correctly where
1.2.16 withheld the answer, and drops a sentence that contradicted the rest.
Three questions stay withheld in both versions. Three answers miss the expected
facts in both versions.

The eight document tasks of the benchmark were all answered correctly by both
versions. Input fell from 50,181 to 37,991 tokens (-24%) and calls from 76 to
66. The Mac needed 196 instead of 221 seconds for them and the recap.

Qwen3 1.7B also used 24% fewer input tokens, but answered at most one of the eight
tasks correctly. It is too small for this work in either version.

## Exact names after compaction

One conversation of forty turns mentions twelve exact names once each. After
compaction the model has to repeat them.

| Model | 1.2.16 | 1.2.17 |
| --- | --- | --- |
| Qwen3 1.7B | 7 of 12 | 12 of 12 |
| Qwen3 4B | 12 of 12 | 12 of 12 |

A model that already writes complete summaries gains nothing. The list then
stays empty and costs nothing.


## Lists read through tools

Qwen3 8B answered four questions about a list, three times each. The answer
needs one call for every shop or parcel, for example "What is the total weight
of all fragile parcels?".

| 12 runs | 1.2.16 | 1.2.17 |
| --- | --- | --- |
| Correct answers | 1 | 12 |
| Model calls | 158 | 85 |
| Input tokens | 474,421 | 226,188 |

These four questions were used while the change was designed, so the numbers
show the best case. The next section uses other questions.

## Questions that were not used for the design

Five short questions about invoices, working hours and bus lines, in English and
Italian. Qwen3 8B answered each one twice, Qwen3 4B once.

| Model | 1.2.16 correct | 1.2.17 correct | Calls | Input tokens |
| --- | --- | --- | --- | --- |
| Qwen3 8B | 5 of 10 | 7 of 10 | 68 to 54 | 162,552 to 129,003 (-21%) |
| Qwen3 4B | 0 of 5 | 2 of 5 | 18 to 30 | 39,252 to 80,948 |

The gain is smaller here. Neither version found the largest invoice with either
model. The 4B uses more tokens because it gives up later.

## Long texts

A tool returns a text of more than 50,000 characters, and the answer is one line
far from the beginning. Qwen3 8B, 1.2.17, three runs each:

| Text | Correct |
| --- | --- |
| Log of a failed job | 3 of 3 |
| Workshop manual | 3 of 3 |
| Recipe collection, not used for the design | 3 of 3 |
| Contract | 3 of 3 |
| Register of visits, question in Italian | 0 of 3 |

The contract was first answered wrongly three times. The model searched for
"notice period", the contract says "days of notice", and the empty reply looked
like proof. The search now falls back to the words of the phrase. In the
register task the model never opened the register. It found the tool and
answered without calling it.

There is no comparison with 1.2.16 on this model. That version sends 50,000
characters at once, and the test server ran out of memory. By design it also
removes the middle of the text, where these answers are.

## Code mode

The four list questions again, with `run_python` enabled and Qwen3 8B:

| 12 runs | 1.2.16 | 1.2.17 |
| --- | --- | --- |
| Correct answers | 0 | 8 |
| Model calls | 101 | 125 |
| Input tokens | 286,068 | 423,770 |

Scripts now work more often, mostly because the tool name the model knows also
exists inside the script. But the same model answers all 12 without scripts, and
with half the tokens. Keep code mode off for small models. Larger models were
not measured.

## Limits

- All runs use small local models with synthetic data, at temperature 0. Three
  runs at temperature 0 are almost the same run, not three independent ones.
- The Codex changes, which are the shared cache key and parallel calls, are
  covered by tests of the request. They were not measured with a live
  subscription, so this report claims no saving for them.
- The list and code mode runs were made shortly before the last changes, which
  only affect long texts and calls that use a tool name as its reference.
- Seconds depend on the one machine used. Calls and tokens compare better.
