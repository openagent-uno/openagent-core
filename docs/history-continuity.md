# Conversation order after a provider change

A provider session is a mirror of the turn history. The SQLite runtime also
records accepted requests separately. When opening a provider session in the
active execution scope, the reader uses visible human inputs from that same
tenant, authority, agent and session. The last 2,000 finished admissions can
anchor request order and identify stopped turns. The reader excludes the
current request and pre-accept cancellations. The index lives on the open
session only and is never serialized into the provider envelope.

Older recovery runs sometimes put copies of enriched requests ahead of the
conversation. The reader matches these witnesses one occurrence at a time,
before applying the requested history window. Only a marked recovery can be
suppressed. Repeated direct turns remain distinct. An otherwise missing
question in a mixed recovery can take its original admission position.
Without that anchor the reader uses the recovery order and available times.
Only known reminder and continuation framing is removed, with an exact check
against the authored text when an admission is available. The read does not
rewrite the source session, execute a tool or change an outcome.

The model view can fill a missing reply from completed user-only envelopes
or after fully paired tool groups. It preserves the stored text, including
indentation, omitting only narration already present. Compaction recaps never
supply missing turns. If the last tool group is incomplete, the model sees
matched results and a warning to verify effects before repeating an action.
Reading history neither attests completion nor changes the stored turn.
The compactor uses the reconciled text while retaining the original source
IDs and digest for its write guard. Transcript and fork operate on visible
messages and preserve the selected message ID. A hidden or unresolved
boundary fails closed.

## Legacy event journal

An inbound transport event is a witness of receipt, before authorization and
dispatch. New witnesses carry that distinction. They do not prove admission.
Canonical sessions never rebuild provider runs from transport text.

Older sessions without an admission ledger may repair paired conversational
gaps at a safe turn boundary. The reader respects the last verified recap,
reserves matching question and answer pairs before matching by question,
and places complete gaps between their neighbors. It may fill the missing
answer of a completed turn with a matching question. Unpaired responses,
new ingress witnesses and tool chatter cannot establish a turn. A bounded
character budget and a compare-and-swap protect concurrent work. The
original event sequence numbers remain attached to inserted groups.

## Local checks

Run `python -m pytest -q tests/public/test_history_continuity.py` from the
repository root. These tests use disposable SQLite databases and inspect
the provider request format without contacting a remote model.

## Interrupted groups

If a parallel tool group is interrupted, only calls with one matching result
in that group enter the next request. Duplicate IDs and unrelated results are
excluded. A partial group carries an uncertainty note. An observed result
can itself describe an error, and an absent result is never synthesized.
The original requests and tool records remain unchanged. The strict prefix
helper still stops before an incomplete group. Run
`tests/public/test_partial_tool_history.py` for the provider-format cases.

## Cancellation checkpoint

Some older sessions contain an empty provider record still marked `RUNNING`
after a confirmed stop. Some retain a request envelope but no messages.
The model reader may show the original plain user message and a warning
that tool effects need verification. If a text envelope remains, the whole
message must match it or its final paragraph exactly. This requires a
visible, non-inferred request with the same run, session and authority and
a terminal cancellation, interruption or timeout. A retained recap, managed
history, redaction or missing provider record prevents reconstruction. The
reader never copies a pending answer or invents tool results. The stored
record remains untouched. See the stopped placeholder cases in
[`test_history_continuity.py`](../tests/public/test_history_continuity.py).

The runner captures matched results and any streamed answer before assigning
a cancellation diagnostic. It marks an interrupted turn separately from the
legacy provider storage status. The next request receives a warning if an
answer stopped midstream. Cooperative cancellation saves before yielding the
terminal event, so a reader can stop at that event. A cancelled task drains the
normal session writer, including its storage and media policy, and propagates
the cancellation.

`tests/public/test_provider_switch_after_stop.py` executes a local tool,
switches models after a normal result, a provider exception, a cooperative
stop or task cancellation, and checks the next provider payload after
reopening SQLite. Both the individual and team runners use this test.

## Generated context and attached documents

A provider may receive several prefixes before the user input. Background
task updates and memory recall can precede a periodic vault checkpoint and a
continuation. A turn of a stream session that is reviewed after the answer
carries the marker of [memory-review.md](memory-review.md) in the place of the
checkpoint. Replay recognizes the complete checkpoint template and that marker
using the same source as their producer. It removes framing only up to the exact admitted
text. An independent input field or a matched journal occurrence can supply
that evidence for older turns. A matching occurrence cannot be spent twice.
Unverified reminder-looking text remains intact.

Text framing is separate from document handling. Inline attachment references,
extracted previews and other media parts remain in the provider request.
Removing a prefix does not grant access to an attachment. The session copy
stored on disk stays unchanged. `tests/public/test_history_reminders.py`
covers stacked prefixes, literal user text, media and reopened sessions.

## Bursts after an interruption

Some older streams admitted the continuation wrapper itself. A replay can
recover the correction when the immediately preceding stopped turn remains
present and reproduces the complete wrapper. For unwrapped buffered input,
the reader also requires a journal witness of the new text. The result is a
temporary model view. The admission record and original session stay intact.

Consecutive legacy messages can represent a single admitted burst. The reader
joins up to 16 witnesses using the original paragraph separator and requires
the entire joined text to match. It keeps existing answers, individual turns,
unmatched repetitions and ambiguous fragments. It never splits a user message
into several turns based on blank lines.

When the same question occurs on both sides of a compaction, a recent journal
witness matching a retained turn does not reopen a folded occurrence. The
older admission remains available in the operational history.

## Sources after compaction (1.2.16)

A summary can mention a file, but it does not say that a precise version was
read. Compaction records up to 24 pointers beside the recap: the source name,
the exact tool, whether the call changed it, a digest of the result and the
time. It never records source text or other arguments. A name with a line
break, a query string or user information is not recorded.

- Only a successful call through a catalog tool creates a pointer.
- Every later compaction checks that the current identity can still discover
  and call that tool, before and after the summary call. Otherwise the pointer
  is dropped, and a new grant does not bring it back.
- A pointer expires 72 hours after the source was seen. Another compaction does
  not extend it. The notice is generated when the history is replayed, so an
  expired pointer disappears without a rewrite.
- Privacy erasure of the folded runs also erases the pointers.

The notice tells the model to read the source again before it relies on a
detail. It grants no access.

### Exact names (1.2.17)

A recap keeps the meaning and often loses a string that nobody can rephrase: a
path, an order number, an error code. Core compares the folded conversation
with the recap and lists up to 24 names that the recap left out, each with a
few words around it. Code copies them. No model call is involved.

- What a person or the assistant said comes before tool output, and the latest
  mention comes first.
- A line that looks like it holds a credential is left out completely. The
  filter can also drop a harmless line. It cannot recognize every secret.
- The list comes from the text that is still readable after the checks below,
  and its lines are linked to sources like all other recap lines.

### When access ends

A recap can repeat what a source said. Each pointer also lists the recap lines
that may come from its source. If the host authorizer denies the source, the
next compaction does two things before the summary model sees any text:

1. It replaces the original results of that source with a short notice.
2. It removes the listed lines from the previous recap and says that details
   were removed.

A denial that arrives during the summary call has the same effect on the new
recap. A failed check, for example an unavailable tool server, is not a denial.
The pointer is dropped and no text is removed.

Limits:

- The change takes effect at the next compaction. Until then the history that
  is not compacted, and the current recap, stay as they were.
- Lines are linked only while the pointer exists. After its expiry, or after an
  outage dropped it, a later denial cannot find them.
- A line that shares words with a denied source can be removed even when the
  user wrote the same fact. What the user or the assistant said in messages
  that are not compacted is not bound to a source.

Run `python -m pytest -q tests/public/test_source_references.py`.
