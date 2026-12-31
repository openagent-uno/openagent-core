# Verified work in Core 1.2.16

This report covers cut-off tool calls, long private documents, answer checks,
durable events and sources after compaction. All models ran locally on
synthetic data.

## Open questions about private documents

### Method

Two sets of 17 questions in English and Italian were written before any answer
to them existed. Each set has eight questions about two or three short files,
three about one short file and six with a file of 100 to 128 lines. The answers
need an exception, a later correction, a substitution, a limit or missing
information. The [case file](verified-work-answers.json) contains every
question, document and answer with its grade.

Three systems answered each question once, with greedy generation and up to 400
tokens per call:

- **Core 1.2.16**, the normal private chat route.
- **Core 1.2.15**, the same route in the previous release.
- **Model alone**, one call with the complete documents and no checks.

One reader, an AI agent that also wrote the questions, graded all 204 answers.
The grades were not blind.

| Grade | Meaning |
| --- | --- |
| Right | Correct conclusion without a false statement |
| Flawed | Correct conclusion with a contradiction or a false detail, or no clear conclusion |
| Wrong | Wrong conclusion |
| Withheld | "Analysis incomplete" instead of an answer |

### Results

| Model | System | Right | Flawed | Wrong | Withheld |
| --- | --- | --- | --- | --- | --- |
| Qwen3-4B | Core 1.2.16 | 20 | 4 | 1 | 9 |
| Qwen3-4B | Core 1.2.15 | 16 | 3 | 0 | 15 |
| Qwen3-4B | Model alone | 23 | 7 | 4 | 0 |
| Qwen3-1.7B | Core 1.2.16 | 9 | 6 | 6 | 13 |
| Qwen3-1.7B | Core 1.2.15 | 7 | 4 | 5 | 18 |
| Qwen3-1.7B | Model alone | 16 | 8 | 10 | 0 |

These counts belong to the code before the corrections described below.

- **The 4B model benefits.** Of the answers that 1.2.16 delivered, 20 of 25 were
  right, against 23 of 34 for the model alone. The price is nine questions
  without an answer.
- **The 1.7B model does not.** It delivered 9 right answers out of 21, a similar
  share to the model alone, and withheld 13. A model of this size often approves
  its own wrong conclusion. Use a larger model for these questions.
- **Long files are new.** Core 1.2.15 answered none of the 12 questions with a
  long file. With the 4B model, 1.2.16 answered seven right and one wrong.
- **Short files became stricter.** With the 4B model, 1.2.16 had 13 right answers
  on the 22 short questions and 1.2.15 had 16.
- **More calls.** The median time with the 4B model was 7 seconds for short files
  and 28 for long files. The model alone needed 2 and 8.

The wrong 4B answer read "can carry 14 people" as "carries exactly 14". Two
flawed answers started with the opposite of their own conclusion.

### Corrections after reading the answers

Reading the withheld answers showed errors in the new checks. Each now has a
test with independent fixtures:

- After the first set: a citation placed after the full stop was assigned to
  the next sentence, and "half" written as 0.5 was refused.
- After the second set: two numbers in different clauses were compared, a bare
  "No." needed its own passage, and a file name used as the subject of a sentence
  was read as a citation.

A repeated run with the final code and the 4B model gave 23 right, 3 flawed,
1 wrong and 7 withheld. No right answer was lost. These sets are no longer
independent for this code, so treat the second run as a regression test only.

### Limits

The questions are short and synthetic. The sample is small, and both models
belong to one family. The results do not predict the performance of other
models. Hermes was not part of this comparison. The
[previous report](semantic-reading.md) describes its results on closed questions.

## Other checks with the real models

| Check | Observed result |
| --- | --- |
| Tool call cut at 60 tokens, both models | `output_limit`, no tool executed |
| The same call with 700 tokens, both models | The tool ran once |
| Durable operation, 4B: restart after two parallel completions, then the same event three times at once | One `delivered`, two `duplicate`, one write, no completion repeated |
| Two compactions with access denied in between, both models | The second summary request and its recap contained no denied text |
| Path of a folded source, 4B | Exact path with the source notice, UNKNOWN without it |
| Path of a folded source, 1.7B | UNKNOWN in both cases |

## Reproduction

The recorded trials used MLX 0.33.0 and mlx-lm 0.32.2 with Qwen3-1.7B-4bit at
`3b1b1768f8f8cf8351c712464f906e86c2b8269e` and Qwen3-4B-Instruct-2507-4bit at
`50d427756c6b1b2fe0c0a10f67fbda1fc8e82c1b`, with thinking disabled. In the case
file a long document is stored as its number of lines, a label and the lines that
differ from the filler. Line `i` of the filler, counted from zero, is entry
`i % 5` with `n = i + 1`.

The deterministic behavior has CPU tests without a model:

```sh
python -m pytest -q tests/public/{test_claim_support,test_long_documents,test_private_teams,test_operation_signals,test_source_references,test_truncated_tool_calls}.py
```

`test_operation_signals.py` also runs on PostgreSQL when
`OPENAGENT_TEST_POSTGRES_DSN` names a disposable database.
