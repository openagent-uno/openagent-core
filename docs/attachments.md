# Attachment admission, previews and original references

An admitted attachment is not a promise that a configured model can interpret
its binary format. Core accepts any syntactically valid MIME type, including
`application/octet-stream`. The host still owns upload admission, size limits,
authentication, retention, path authorization and the available readers/tools.
Core neither registers a filesystem tool nor expands an execution grant.

The model dispatcher preserves original `File` objects and host IDs/paths. It
prepares a separate provider payload:

- Local UTF-8 text, PDF and XLSX can receive a bounded text preview. XLSX detection
  uses its MIME or `.xlsx` filename, including generic MIME uploads.
- A declared native document model may receive a PDF directly. Generic `file`
  capability is not treated as permission to send arbitrary binary formats to
  a provider. XLSX is locally previewed even for such models.
- Other formats (`.docx`, archives, unknown binaries, and unsupported previews)
  receive an `attachment_reference` with filename, MIME, opaque host ID, supplied
  local path and size when available. The original bytes are not inlined or
  removed. Remote URL credentials/signatures are never copied into this block,
  and fallback extraction does not fetch URLs.
- Image/audio/video prefer an enabled natively compatible model. The optional
  video preview described below can use a compatible image model. Other
  unsupported inputs become original references, so the conversation can continue.

A reference is untrusted input metadata and grants no access. The agent can
inspect it only through capabilities actually registered and authorized by the
host. A content-only or remote attachment may have just an opaque ID; Core does
not fabricate a readable path. When a suitable reader is absent the model must
state that limitation or request an appropriate capability, without claiming
that it read the binary. A host must retain originals for the authorized tool's
lifetime; this routing change does not extend a temporary file's lifetime.

## Optional video frame previews

An embedding host with trusted, maintained FFmpeg and FFprobe binaries can
enable visual video previews through the public engine interface:

```python
from openagent_core.engine import FfmpegVideoFrameExtractor, ModelDispatcher

dispatcher = ModelDispatcher(
    providers_config=providers_config,
    video_frame_extractor=FfmpegVideoFrameExtractor(
        ffmpeg="/usr/bin/ffmpeg",
        ffprobe="/usr/bin/ffprobe",
    ),
)
```

The dispatcher first considers models declared compatible with the original
media. If none can handle the turn, an eligible image model can receive up to
three chronological JPEG samples per video, appended after the original still
images. References name the original attachment and identify each sample by
image index and approximate timestamp. Sampling covers visual content only,
with gaps between frames. Audio and dialogue in the video are unavailable to
this fallback. The original remains in host storage and in attachment history.

The preview accepts the first two video attachments per turn, each an admitted
inline `video/mp4` of at most 8 MiB and 120 seconds. Input frames are limited to
4,194,304 pixels and previews to 384 pixels on their longest side. Decoding is
serialized per extractor and time-bounded. It uses a private temporary file,
disables external data references and never follows caller-provided URLs or
paths. Unreadable or out-of-bounds input remains available by reference. This
setting does not admit uploads or grant new file access, and a host may enforce
stricter limits or disable the extractor.

### Visual previews of MCP tool results

Catalog-backed models apply their own input modalities to media returned by
tools during a run. A text-only responder receives the tool receipt and a
notice identifying unavailable previews on the corresponding tool message.
That notice is never attributed to the user. For a missing image, use an
authorized text or accessibility observation. If a delegated member supports
image input, give it the exact verified target for a fresh observation.
A compatible responder receives
the supported previews. This applies when a backup takes over the turn.
The tool executes once and its result retains the original media for delivery.

An authenticated engine host can also opt into in-turn visual previews of
videos returned by an authorized MCP tool. Bind the same public extractor in
the host's `RuntimeServices` before starting the runtime:

```python
services.registry.bind("media.tool_video_frame_extractor", extractor)
```

Here `extractor` is a `FfmpegVideoFrameExtractor` configured with trusted
local binaries, as in the previous example. Enable this binding when the
agent's tool-use models can receive images. The binding applies to this
runtime, and the current model handles the preview.

The host can pass `sample_positions` to the extractor to increase temporal
coverage for short clips. Supply one to twelve strictly increasing fractions
of the video duration in `[0, 1)`. The default samples at 0%, 45% and 85%.
The existing extraction deadline and byte limits still apply. Results report
only the samples that decoded successfully. A brief event can occur between
samples, so a preview alone does not establish that an event happened.

Starting with Core `1.1.0b59`, hosts can set `frame_edge` from 2 to 768 pixels. The default
longest edge is 384 pixels. FFmpeg preserves the aspect ratio and the preview
retains its existing JPEG byte and decode-time bounds.

The tool must return a standard MCP embedded `resource` with MIME type
`video/mp4` and inline base64 `blob` bytes. The discovery tool projects up to
two embedded videos per result using the extractor's existing bounds. It
provides chronological JPEGs and their approximate timestamps to the current
model conversation, without embedding the original video or audio in the
model-facing message. The canonical MCP result envelope stays intact,
including the embedded bytes, under the normal tool-result retention policy. An
unsupported, unsuccessful or invalid result is reported without claiming
that its video was seen.

MCP resource links and embedded resource URIs remain references. The host
owns tool and asset permissions, and the preview uses only bytes already
authorized as part of the current tool result.
The provider request test exercises a real MP4 through authorized discovery
and the OpenAI-compatible tool loop against a local fixture transport.

## Inline video for OpenAI-compatible providers

A model's native inputs come from `input_modalities` in its metadata. A
`vision` entry in the model's `capabilities` also counts as image input, so a
row registered with a text-only declaration next to the provider's own
`vision` capability still receives images natively. Without metadata, every
Claude generation from 3 onward defaults to text, image and file input, also
behind an OpenAI-compatible proxy.

`metadata.input_modalities_source` records where the declaration came from:
`provider` (the provider's model catalog declared it), `default` (inferred
from the model family) or `manual` (a person set it). Registering a model
reads the provider's declaration. `ProviderModelAdmin.refresh_capabilities`
re-reads it for every language model of a provider, for example after a
sign-in or a new endpoint, and never changes a `manual` declaration or a
model the provider does not list. Setting `input_modalities` through
`update_model` without a source marks it `manual`; the source `auto` hands
it back to the provider.

A provider configuration may declare `video_input_format: input_video` when
its OpenAI-compatible chat endpoint accepts `input_video.data` as base64.
Declare `video` in the corresponding model's `input_modalities` so the
dispatcher can select it. The formatter sends inline bytes with the original
text and image parts and refuses video URLs and filesystem paths. Hosts own
admission and supply resolved, bounded bytes. Verify the model, projector and
decoder at the configured endpoint before advertising video to users. Existing
provider configurations retain their original input behavior.

`tests/public/test_openai_video_input.py` covers provider opt-in, mixed
text/image/video, external-reference rejection, default behavior and an
actual SDK request against a controlled endpoint. Live decoder and model
acceptance is endpoint-specific.

## XLSX safety and bounds

The local reader uses the Python standard library, with no workbook engine,
macro interpreter, formula evaluator, external resource loader or archive
extraction. It reads sheet names, cell coordinates, shared/inline/rich strings,
numeric/boolean/error values and cached formula results across worksheets.
Uncached formulas are marked explicitly and never evaluated. Cached results can
be stale. Styles, charts, images and macro code are not executed or interpreted.

Limits are 10 MiB compressed source, 512 ZIP members, 32 MiB expanded total,
8 MiB per XML part, 200x expansion ratio for parts over 1 MiB, XML depth 64 and
200,000 XML nodes per part, 32 sheets and 20,000 cells. ZIP traversal, duplicate
paths, symlinks, encryption, invalid relationships and XML DTD/entities are
rejected. Only internal worksheet relationships are followed within the archive.

Preview output is limited to 100,000 characters per file and 200,000 per turn.
Truncation is marked; callers can use their authorized tools on the original.
An invalid/corrupt/oversized workbook gets an explicit `rejected_xlsx` reference
with a bounded static reason, not a silent success or whole-turn failure.
Generic archives are never opened automatically. Metadata includes at most 128
references per modality/batch and bounds names and host reference strings;
additional originals remain with the host and the model is told to request a
smaller batch or a host listing.

## Regression evidence

`tests/public/test_generic_attachments.py` uses two real synthetic XLSX files,
both proper and generic MIME, multiple model routes, multi-sheet/shared-string
values, corrupt/hostile ZIP/XML cases, authorized original-path metadata and
actual dispatcher generate/stream captures. The captures prove provider payload
routing without claiming live provider or product installer acceptance. XLSX
fixtures contain only synthetic customer labels and values.

With FFmpeg and FFprobe installed, the same suite generates a synthetic MP4 and
verifies that the dispatcher delivers the actual red, green and blue frames at
ordered timestamps. It also checks native video priority, opt-in routing,
size and type limits, and reference-only behavior for paths and URLs.

Delegation session IDs are also independent of arbitrary model labels and
nesting depth. A bounded root display prefix plus parent/model digest and UUID
keeps IDs under 128 ASCII bytes. Exact parent, model routing and authority remain
in their existing durable metadata and authorization flow; IDs grant no scope.

## Public conversation presentation

`SessionInspection.transcript(context, session_id, limit=20)` returns additive
ordered `parts`: text parts and path-free attachment parts for both roles.
`attachments` remains the compatibility list. Exact tenant/session/run linkage
selects the original admitted input, including literal `attachment_reference`
or memory-checkpoint text written by the person. Provider previews, prompts and
machine context are never recovered by stripping strings. Runtime-owned run IDs
and the deterministic legacy projection IDs retain their separate provenance;
message roles and provider IDs (when present) fence the correspondence.

A host file stays an opaque `file_id`/`id`, with safe filename/MIME/size if
provided. It is not a CAS artifact. Only the host's current authorized snapshot
or content resolver can open it. CAS refs retain `artifact_id`, link, filename,
MIME and size; current session links and availability are rechecked on reads.
Public responses never contain local paths, binary bodies or caller URLs.
Canonical mixed text/file order is preserved. Without a canonical capability,
a legacy local path does not become a downloadable public attachment.

SQLite message pages also recover files from previously saved native Runtime
turns. The original admission identifies user uploads. The successful terminal
frame identifies files the assistant delivered. Recovery checks the current
session link, availability and source permissions on each read. It skips a
malformed source or a message, admission envelope or terminal frame over 2 MiB.
Other messages on the same page retain their order. A client requesting
an interleaved timeline receives the canonical message when a text-only segment
would hide a file.

Hosts with sandbox readers may explicitly register an
`openagent_core.artifacts.AttachmentPublisher` as the runtime service
`attachments.publisher`. Its async `publish(context, path)` must authorize the
current context, use the host-selected reader and return the session-linked ref
from `ArtifactRepository.upload`. Core does not discover a device by tool name
or grant filesystem access. For ordinary path-based sends, `send_file_to_user` uses
this publisher. Without it, Runtime reports the capability unavailable before
examining the path. Standalone Stream callers outside Runtime keep their
existing delivery contract.

Engine resolves delivered markers only against already-published CAS bytes in
the same tenant/session, adds output links and records ordered public parts in
the existing terminal journal. MIME and the session link preserve the original
filename/media type even when the compatibility marker uses a content hash.
An unavailable file adds a static notice while retaining valid answer text;
revoked session publication still denies the entire publication. Stream retains
its existing canonical part persistence. Both public paths use the same reader.

The built-in `attachments` tools also support originals already linked to the
current session. `find_session_attachments(query)` returns up to twenty matches
by filename, ordered by recent session linkage. `resend_session_attachment(artifact_id)`
prepares a delivery marker for that same stored object. The agent includes the
marker in its final answer, and the engine emits the existing canonical
attachment reference. Discovery and preparation need authenticated session read
access and preparation also needs run publication authority. Publication checks
the tool and session policy again and links only an available artifact in the
same tenant and session. The existing authorized content resolver serves and
validates the original bytes. Search and preparation expose no filesystem
paths and require no sandbox access, duplicate artifact or client upload.

In a turn that has read protected document revisions, SQLite lookup and resend
are limited to original user inputs. The current admitted request supplies its
attachment references immediately. An earlier visible user message can supply
its normalized input link, or the references from its own admission when the
author matches. Both paths require an available object and an input link in the
same tenant and conversation. The original audience, delegations and current
source grants are checked again when the engine selects the attachment for the
final answer. Delivery reuses the original object and link. Search stops after
twenty-one authorized matches and returns twenty with a truncation flag.

When an admitted input contains only its artifact ID, search and resend use
the name recorded on the conversation's input links at admission. Conflicting
names for identical bytes leave the artifact ID as its display name.

This verification requires the runtime's own canonical SQLite database.
Embedded hosts without verifiable input provenance get no matches or delivery
marker through this path.

### Choosing a delivery mode

Decide what the user should receive before choosing a tool. Automatic document
recall can make a turn depend on protected sources even when the user has
only asked for a file.

| Requested result | Tool call | Required authority |
| --- | --- | --- |
| The original bytes | `find_session_attachments(query)` then `resend_session_attachment(artifact_id)` | Current session read and publication rights. Protected turns also require an eligible original input. |
| A new short text export | `send_file_to_user(filename="counts.csv", text="item,count\nblue,7\n")` | A content publisher for ordinary turns or an authorized document sink for protected turns. |
| An archive, binary or larger export | `send_file_to_user(path=absolute_path)` | An authorized file reader. Protected turns require an isolated reader on the document sink. |

Keep path and inline arguments separate. A failed call that supplies an
`output_directory` is a staging instruction. Write the new export there in
the same turn, then call the tool with the resulting path. Keep that location
out of public messages and history. If authorization fails, stop. Switching
to a different publisher would bypass the source checks.

Include the exact returned marker in the final answer. Only a selected
attachment in the authorized answer is ready for rendering. See
[omitted markers and bounded correction](final-answer.md#prepared-files-omitted-by-the-final-answer)
for how an attested answer can be corrected without rerunning the export.

### Generated files in a protected document turn

For a new text file, use `send_file_to_user(filename="report.md", text=body)`.
The tool accepts a plain `.txt`, `.md`, `.csv` or `.json` filename and up to
512 KiB of UTF-8 text. It rejects mixed path and text arguments. Ordinary
turns use the host's `ContentAttachmentPublisher.publish_content` and verify
the returned size and digest.

An application host can also explicitly enable `send_file_to_user` in private,
interactive document-dependent turns. Register a `DocumentAttachmentSink`
with the existing SQLite repository on the runtime's canonical database.
Use the concrete `DocumentAttachmentSink` and `ArtifactRepository` types.
The repository must share the executor's memory database instance and
resolve to the session store's database file. A second connection to the
same filename is insufficient.

```python
from openagent_core.artifacts import DocumentAttachmentSink
from openagent_core.document_attachments import read_staged_document_file

registry.bind(DocumentAttachmentSink, DocumentAttachmentSink(
    repository=repository, authorize=authorize,
    read_file=read_staged_document_file,  # optional, omit for inline text only
))
```

The async `authorize(context)` must verify the live authenticated application
origin and reject channels and other origins by raising `PermissionError`.
Successful checks return `None`. The authenticated author must be the
initiator, authority and sole recipient. Without `read_file`, the host enables only
inline text generation. With the optional local reader, a rejected path
returns an `output_directory` in the tool result. Generate the file directly
in this ephemeral per-turn directory and retry with its absolute path. The reader
accepts a regular file up to 32 MiB directly inside the scratch directory
and rejects links. Other hosts can supply a reader with equivalent isolation
returning `(bytes, display_name, mime_type)`. Core checks the host, admitted
run, private audience and publication grants before and after reading. Delegated, deferred, child and connector-protected
turns cannot use this path. A generic publisher alone cannot opt in.

Core writes a session output link and the current document source receipts
in one database transaction. The tool returns a public reference and an
opaque `[FILE:artifact:…]` marker. The engine verifies the link, content
digest, current execution and source grants again before delivery. A copied
marker from a previous turn or a bare file path grants no access. Repeated
delivery of the same bytes under the same name reuses the session output
link. The file never becomes an admitted user input through this operation.
See [memory access](memory-access.md#sqlite-attachments) for revocation and
`test_document_session_attachments.py` for executable examples.

Deterministic regressions in `test_workspace_administration.py` and
`test_engine_executor.py` exercise a real Stream turn with prepared provider
text, and AgentExecutor through the standard delivery tool, an explicitly
selected publisher, real CAS upload, live/history read and current ACL checks.
These tests do not claim a real provider, browser preview or product acceptance.

When the authenticated request ID matches the observed runtime admission, the stream associates ordered
message parts and attachments with the visible message in that exact tenant,
session and run. Replaying a completed turn can therefore reuse its existing
message even after another turn has appended to the same session. Legacy
streams without a runtime execution context use the session sequence captured
before dispatch. Both paths check current access before writing associations.
