# Efficiency in Core 1.2.17

This report compares Core 1.2.17 with 1.2.16 on the same local models. It counts
model calls and tokens, and reads every answer. All data is synthetic. The
[results file](efficiency.json) contains each task, the counts and the answers.

The section [Core 1.2.20](#core-1220) adds a later comparison: 1.2.20 against
1.2.17 and against two other agents, on larger jobs.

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

## Core 1.2.20

Core 1.2.20 was measured on five larger jobs with shell work: a sales summary
from three files, a bug to fix against written rules, the cause of an outage in
logs, 16 settings files to move to a new format, and 36 messages to sort. A
script outside the agent grades each result. The model is a local 35B model on
one GPU. Each job starts a new conversation with an empty memory.

### Against Core 1.2.17

Four of the jobs also ran on 1.2.17, once. The 1.2.20 numbers are the median of
three runs.

| Four jobs | 1.2.17 | 1.2.20 | Change |
| --- | --- | --- | --- |
| Seconds of model time | 275 | 119 | -57% |
| Model calls | 37 | 28 | -24% |
| Input tokens the model had to read again | 203,022 | 53,741 | -74% |
| Output tokens | 17,928 | 10,961 | -39% |

In 1.2.17 the provider read 35% to 50% of each request again, because the start
of the request changed during the conversation. In 1.2.20 it reads the first
request once, and after that only what is new.

### Against two other agents

The same jobs, model and grading ran with
[Pi 1.12.0](https://github.com/earendil-works/pi) and
[Hermes Agent at d8778557](https://github.com/NousResearch/hermes-agent/tree/d8778557d325ba4ad5c7da02ec9717c7e7b72e66),
both with their default settings.

| Median seconds of model time | Core 1.2.20 | Pi | Hermes |
| --- | --- | --- | --- |
| Sales summary | 28 | 19 | 38 |
| Bug fix | 43 | 37 | 60 |
| Outage | 26 | 18 | 28 |
| Settings | 22 | 15 | 32 |
| Messages | 28 | 16 | 28 |
| Sum | 147 | 105 | 186 |
| Runs for each job | 3 | 3 to 6 | 3 |
| Tokens in the first request | 9,600 | 1,500 | 10,800 |

Core is faster than Hermes on four jobs and equal on one. Pi is faster than
Core on every job. Two things explain the difference:

- The first request. Pi sends four tools and a short prompt. Core describes
  memory, schedules, delegation and the other capabilities, and the engine
  used here reads all of it at the start of every new conversation. That costs
  about 5 seconds for each job. An engine that keeps the common start of
  different conversations does not pay this again.
- Memory. Core looks for earlier notes and writes one before it answers, which
  takes 4 to 8 seconds for each job. Pi keeps nothing.

Without these two, Core needs 12.7, 42.4, 18.9, 10.9 and 13.9 seconds for the
five jobs, and Pi 16.1, 33.9, 16.1, 12.7 and 14.6.

Results: Core 1.2.20 solved 22 of 24 graded runs, Pi 15 of 16 and Hermes 9 of
10. Each missed run is a mistake of the model in the work itself, such as an
exchange rate used in the wrong direction.

### A conversation of five messages

Five questions about the same files, one after the other, in one conversation.
The fourth message asks the agent to remember a preference.

| Seconds of model time until each answer | Sum | Calls |
| --- | --- | --- |
| Core 1.2.20, first run: 30, 8, 7, 19, 2 | 65 | 23 |
| Core 1.2.20, second run: 16, 5, 7, 5, 1 | 35 | 13 |
| Core 1.2.20, third run: 17, 3, 5, 6, 1 | 31 | 14 |
| Pi, four runs: 6 to 11, 2 to 6, 3 to 5, 2 to 5, 1 to 2 | 14 to 27 | 9 to 12 |

After the first request, the provider read 2% to 3% of Core's input again. A
turn that asks the model twice used to make it read the conversation again
from that turn on; see
[the release notes](../releases/v1.2.20.md#a-turn-with-two-requests-stays-complete).

Memory takes 9 to 24 of Core's seconds, in 3 to 9 calls, and the first
request 8. The rest is as fast as Pi. Core saves before it answers, so the user
waits for these calls.

### Limits of this comparison

- One model, one machine, few runs. The same job varies by a factor of two from
  run to run, and other work on the machine changed some times.
- The five jobs were also used to find the changes of this release. They are
  not a neutral test of it.
- Seconds are the time the model server needed. Starting the agent is not
  included.
- Most runs were made before the changes of Core 1.2.19 were merged. Those
  changes act only when a model reaches its output limit, which did not happen
  here. Three jobs and the third conversation ran again after the merge.

## Fixed costs of a turn

Core 1.2.21 removes waits that are not the model's.
[Turn latency](../turn-latency.md) describes each of them. They were measured
on the complete standalone stack (server, gateway and command-line client)
with a scripted model that answers at once, so every second is the
framework's own.

| Three messages of one chat, seconds for each | 1.2.20 | 1.2.21 |
| --- | --- | --- |
| First | 7.5 | 2.7 |
| Second | 7.0 | 2.4 |
| Third | 3.4 | 3.3 |

About 2.3 seconds of each message are the command-line client: it starts,
connects, and closes its connection again for every message. Of these, 0.3
load the program, 0.3 to 0.5 create the network node, 0.4 to 1.0 connect and
0.2 to 2.0 close the node again. A client that stays connected pays them once.

| Where the time went | 1.2.20 | 1.2.21 |
| --- | --- | --- |
| Wait before a typed message is dispatched | 0.5 | 0.2, or 0.02 for a client that sends complete messages |
| First turn of a process: modules loaded while the user waits | 3.8 | 0, loaded by the warm-up after the start |
| Second message: wait for the context measurement of the first | up to 3.5 | 0 |
| Server time of a later message | about 0.6 | about 0.6 |

The warm-up needs 7.9 seconds of worker time after the start, most of it to
load a tokenizer into a new container.

### The same five jobs with a real model

The five jobs of [Core 1.2.20](#core-1220) ran again on the same local 35B
model. Each job starts a new server for one message and stops it afterwards,
so the seconds outside the model include that start.

| Median of a job | 1.2.20 | 1.2.21 | Pi | Hermes |
| --- | --- | --- | --- | --- |
| Seconds from start to end | 56 | 47 | 21 | 56 |
| Seconds of model time | 30.5 | 30 | 19 | 32 |
| Seconds outside the model | 24 | 17 | 2 | 22 |
| Runs | 15 | 10 | 15 | 15 |
| Runs with every check passed | 12 | 10 | 14 | 15 |

The model does the same work in both versions. The seven seconds are the
first-turn loading, which now overlaps the start of the server, and the
context measurement, for which a one-message client no longer waits.

### A chat of five messages with a real model

One server, five messages of one conversation, each sent by a new
command-line client. Two rounds on the same local 35B model; both values are
shown.

| A chat of five messages | 1.2.20 | 1.2.21 | Pi | Hermes |
| --- | --- | --- | --- | --- |
| Seconds from start to end | 62, 64 | 61, 60 | 18, 18 | 65, 91 |
| Seconds of model time | 31, 33 | 37, 37 | 15, 13 | 19, 23 |
| Seconds outside the model | 31, 31 | 24, 23 | 3, 5 | 46, 68 |
| Model calls | 18, 17 | 19, 20 | 11, 9 | 10, 11 |

Outside the model the release saves seven seconds of a chat. In these rounds
the model made one or two more calls on 1.2.21, so the chat ends at about the
same time. The calls beyond Pi's are the memory reads and writes of the
conversation; the seconds outside the model are the start of the server and
one client start for each message.

### What a message still waits for

- A job that starts its own server needs 16 seconds with the scripted model:
  8.4 until the gateway accepts a connection, about 3 for each of the two
  client commands that follow, and 1.7 to stop. An installation that is
  already running does not pay them.
- Authorization takes about 0.25 of the 0.6 seconds of server time. A turn
  without tools asks 43 to 48 times, and each check opens a connection to the
  session store and looks up the device. This release does not change it.
- The first request of a new conversation has 9,600 tokens. The engine used
  here reads them again whenever another agent used the model in between,
  which costs about 4 seconds for each job above.

## Core 1.2.22

Core 1.2.22 changes the start of a process, not a turn. Measured on the
complete standalone stack with a scripted model, one start per run.

| Start of a server with four subprocess MCP servers | 1.2.21 | 1.2.22 |
| --- | --- | --- |
| Seconds to start the four servers | 2.6 | 1.8 |
| Of these, pauses between two starts | 0.75 | 0 |

The servers still start one after the other; their own start times (0.4 to
0.6 seconds each) are unchanged.

A start that registers its provider and uses it at once failed in one of three
measured starts on 1.2.21, with the read described in
[catalog concurrency](../model-catalog-concurrency.md#reading-back-what-was-just-written).
None of the 14 starts measured with the fix failed: four with the scripted
model and ten with the local 35B model. The regression test reproduces the
failure on every run without the fix.

The bound on the vocabulary load was not timed on a host without outbound
access; it is covered by tests with a loader that never answers.

## Core 1.2.25

Core 1.2.25 answers a session turn first and leaves its memory to a
[review](../memory-review.md) that runs when the agent is idle. Measured on
the complete standalone stack with the local 35B model, the five jobs of
[Core 1.2.20](#core-1220), each in a conversation of its own.

### Five jobs through one running server

| Seconds from message to answer | orders | migrate | inbox | logs | bugfix |
| --- | --- | --- | --- | --- | --- |
| 1.2.22, memory saved inside the turn (two rounds) | 23.3, 31.4 | 21.7, 19.3 | 24.8, 22.2 | 22.9, 23.2 | 33.4, 80.6 |
| 1.2.25, 45 seconds between two jobs | 18.9 | 16.8 | 21.3 | 24.5 | 46.5 |
| 1.2.25, 30 seconds between two jobs | 27.5 | 22.8 | 22.4 | 29.1 | 51.9 |
| 1.2.25, 8 seconds between two jobs | 26.7 | 19.0 | 22.5 | 24.6 | 59.9 |

With 45 seconds between two jobs a review ran after every answer and had
ended before the next job: three model requests and 10.4 to 12.3 seconds of
model time each. Its first request reads about 9,200 tokens that this engine
does not reuse, which is 6 to 7 of those seconds.

With 30 seconds the review of one job was still running when the next job
started: it starts after 15 idle seconds and took 12 to 20 seconds in this
round. A request on another conversation does not stop a running review, so
the two shared the model and the job waited 3 to 5 seconds longer. With 8
seconds the agent was never idle for 15 seconds and no review started; the
turns stay open for a later one.

Every job passed every check, except `bugfix` in the round with 8 seconds
(2 of 13) and `orders` in the first 1.2.22 round (6 of 9). The rounds are one
run each, and `bugfix` varies by a factor of two between runs of one version,
so the table shows that the answer no longer waits for the saving, not a
difference per job.

### One process for each job

A job that starts its own server and stops it afterwards gets the marker of
a review too, and the server stops before the review runs. Nothing is saved
in such a run; a disposable run that keeps no vault loses nothing by that,
and one that keeps a vault saves when its user writes next
([memory-review.md](../memory-review.md#limits)).

| Seconds from start to end (two rounds) | orders | bugfix | logs | migrate | inbox |
| --- | --- | --- | --- | --- | --- |
| 1.2.22 | 32, 36 | 67, 45 | 32, 38 | 25, 27 | 32, 30 |
| 1.2.25 | 25, 33 | 38, 83 | 28, 25 | 21, 24 | 29, 27 |
| Pi, same hour as 1.2.25 | 19, 16 | 49, 29 | 27, 20 | 12, 14 | 16, 17 |

Checks failed in these rounds: `orders` 6 of 9 in the second round of 1.2.25
and of Pi, and `bugfix` 2 of 13 in the first round of 1.2.22. Seven to nine
seconds of each 1.2.25 job are outside the model (start, stop and the
client); four to five more are the first request of 9,700 tokens against
1,450 for Pi.

## Limits

- All runs use small local models with synthetic data, at temperature 0. Three
  runs at temperature 0 are almost the same run, not three independent ones.
- The Codex changes, which are the shared cache key and parallel calls, are
  covered by tests of the request. They were not measured with a live
  subscription, so this report claims no saving for them.
- The list and code mode runs were made shortly before the last changes, which
  only affect long texts and calls that use a tool name as its reference.
- Seconds depend on the one machine used. Calls and tokens compare better.

## Core 1.2.26

On a Windows RTX 3090 running a local 35B model under Seppia 0.9.0,
two synthetic task requests had the same tools and system rules but
different session contexts. Splitting the system text into two system
messages gave zero cached tokens on the second request. Repeating the
first identical request hit 9,680 tokens.

A separate one-token request with only the stable system prefix, the tools
and a synthetic user message primed the engine. With the original roles and
the session-specific tail restored, both probes then hit 8,240 tokens
out of 9,697 and 9,736 respectively. These probes used a common test
label and a one-token output cap. The cold prime took 21.72 seconds and
the probes took 4.08 and 2.91 seconds. Engine load varied during this
experiment. These times measure a cache mechanism, not end-to-end speed.
The warmup itself costs an extra request. See the [opt-in setting](../releases/v1.2.26.md).

A real server trial also exercised the registered memory child. Its
first system message fell from 24,878 to 14,451 characters, with the
same nine tool definitions. Foreground messages kept their original
27,468 characters. Generation, vault writes and host rules still cost
time. These measurements do not establish an overall advantage over
another agent.

### Five jobs with a local 35B model, 2 January 2027

Wall seconds to an answer. One run per column. OpenAgent used the 1.2.26
runtime with a running server, a fresh conversation per job and prefix
warming enabled. The engine already held a prefix from earlier trials.
Pi and Hermes started a new process per job. All used the same recorder,
model, synthetic inputs and result checks. These start conditions and the
small sample limit comparisons.

| Job | OpenAgent, 32 s gaps | OpenAgent, no gaps | Pi | Hermes |
| --- | ---: | ---: | ---: | ---: |
| orders | 16.6 | 15.0 | 19 | 48 |
| migrate | 15.6 | 13.8 | 12 | 40 |
| inbox | 16.9 | 17.8 | 16 | 43 |
| logs | 33.5 | 18.0 | 27 | 79 |
| bugfix | 57.0 | 34.8 | 36 | 249 |
| Solved | 4/5 | 5/5 | 5/5 | 5/5 |

The first run lost three country totals by deducting refunds in their
original currency after converting the order amount to euros. The no-gap
run passed all checks. Its server exited before the idle review, so it
did no deferred saving. The spaced run had one warmup, five initial
requests with 8,240 cached tokens each, and 10.7 to 16.4 seconds of
review inference per job after the answer. Results vary substantially,
especially on code generation. Hermes generated 27,623 output tokens on
the bugfix alone. No overall speed or accuracy ranking follows from this.

### Recall after interruption

On the same engine, one conversation supplied a synthetic project code.
Another asked an unrelated question 16.5 seconds after the first answer.
A third asked for the code after a further 65 seconds. On 1.2.26 the review
restarted and wrote the right Markdown but all three keyword searches
returned zero hits. The model answered UNKNOWN. The same three conversations
with the 1.2.27 file index change returned the exact code in 4.2 seconds.
The regression test also checks an edit and a deletion against a warm
index. It failed on 1.2.26 and passed with the change.

## Core 1.2.28

[Workbench](../../benchmarks/workbench/README.md) runs 30 synthetic JSON jobs
per seed. It checks the files outside a disposable container. These jobs
measure structured transformations. They do not measure conversational
recall, code repair or the truth of a free-form explanation.

In the development run (seed 471, one local 35B service on Windows, WSL
containers), Pi and Hermes each solved 29/30, with median process wall
times of 4.894 and 18.334 seconds. The former inverted a conversion and
wrapped a number in an object. The latter stopped a streak seven rows early.
The isolated product adapter with an explicit 512-byte preview solved
30/30 in a median 6.512 seconds. It won 8 of 29 paired times against Pi
and all 29 against Hermes. It had a median four model calls against three
and four respectively. This was a separate pass on the same host. It
used an ephemeral engine and shell authority in a disposable guest. It
did not start a durable server or provide personal memory. The prompt was
tuned on the development data. These are exploratory timings from source
images, with shared engine cache and per-client generation defaults.

A separate full-server run encountered an interrupted WSL environment.
Complete files were retained and partial records separated before resuming.
The full server made the same conversion error as Pi. A shell exit status
or valid JSON alone does not verify units. Where a host knows the required
invariants, it can now supply a verifier before releasing an ephemeral result.
No reference answer or grading callback is supplied in Workbench.
