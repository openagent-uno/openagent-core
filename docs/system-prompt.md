# System prompt

Every run (chat, delegated work, workflows, scheduled tasks and events) gets one
system prompt, built by `Agent._combined_system_prompt` with
`openagent_core.prompts.PromptComposer`. This page describes how it is put
together, the order of its parts, its size budget and how to add to it.

## Structure

The prompt has two halves, split by `<openagent-turn-context>`
(`split_prompt` is the shared provider boundary):

1. **Stable prefix**, cached by providers. It holds, in this order:
   - the always-on **framework** rules (`core.identity`, `core.principles`,
     `core.reporting`) from `prompts/rules.json`;
   - the **module** blocks of the modules the host enabled: rule ids a
     descriptor selects from `rules.json` (`prompt_rule_ids`, or
     `rule_blocks(...)` in the module's `start`) and `PromptBlock`s a module
     package defines itself (for example `module.sessions.history`);
   - the **host** blocks: product defaults, the agent's own persona
     (`host.system`) and the calendar date (`host.calendar`).
2. **Dynamic tail**, never cached as prefix: the turn context JSON (session id,
   execution context without the ids of the single run, skills index, host
   context), then the
   `<capabilities>` map rendered by `capability_map.render_for_turn` from the
   turn's authorized catalog, then the `<session-goal>` block when a goal is
   active.

The tail comes before the conversation, so it must stay the same from one turn to
the next unless something the model needs has changed: providers read a stored
transcript from their cache only when everything before it is identical. Do not
add run ids, times or counters. Put what belongs to one message in that message.
Model runtimes are still built for each run and never shared between runs.

The current user directs the turn within its authorized scope. A request to
stop or answer without tools takes precedence over continuing earlier work.
Quoted and forwarded material, attachments and tool results supply evidence.
Only the host supplies permissions.

Each composition records receipts (`id`, `revision`, `provenance`, `sha256`)
in the run journal (`run.prompt`); receipts never contain prompt text.

## Order: by purpose, not by module

Framework and module blocks are sorted by `(section, priority, id)`. The
sections, in order (`prompts.SECTION_ORDER`):

| Section | What it holds | Current blocks |
| --- | --- | --- |
| `identity` | What the agent is and how framework and host rules relate | `core.identity` |
| `principles` | Evidence, provenance, authority, act-then-report | `core.principles` |
| `tools` | How discovery and the capability map work; choosing shell, the agent's browser or screen control on a computer; MCP sources | `core.tools`, `core.computers`, `module.mcp` |
| `routing` | Which capability owns which job; managers; federated search; model pinning | `core.managers`, `module.search.federation`, `module.models` |
| `memory` | The vault: where memory lives, read/save rules, quality, end-of-turn check | `module.vault.storage`, `.discipline`, `.quality`, `.checklist` |
| `history` | Sessions, the current conversation, runs | `module.sessions.history` |
| `automation` | Schedules, workflows, inbound events | `module.scheduler`, `module.workflows`, `module.events` |
| `delegation` | Sub-tasks, team leaders, one-level depth | `module.delegation` |
| `files` | Inline text, existing files, staged binaries and resending chat attachments | `module.attachments` |
| `skills` | Playbooks (the index itself is in the turn context) | none yet |
| `communication` | How to report the outcome | `core.reporting` |

Blocks with no section, or a section this runtime does not know, keep their
input order after all sectioned blocks. Host blocks always come last, in the
order the host supplied them, whatever section they declare. Because the order
does not depend on module start order, the stable prefix (and its cache key)
is the same for the same set of blocks.

## Execution context (1.2.20)

The turn context names the user once when the author, the initiator, the authority
and the only audience are the same. Empty fields are left out. When they differ,
all four appear, so the model can tell the people apart.

## Notes for one turn (1.2.20)

The start of a request should stay the same during a conversation. If it changes,
the provider reads the whole conversation again. In a personal workspace the
memory checkpoint used to be at the end of the system prompt, in turns 1, 3, 6 and
so on. It now stands in front of the user message of its turn, and stays there in
later turns. The stored text of that message is still only what the user wrote, so
preferences, history and search do not see the note. `turn_note.add_note` is the
way to add such text. A message that is not plain text leaves the note in the
system prompt.

The note has a start and an end mark. Text that a team adds behind it, such as
the role of a member or the summary of the session, stays in the system prompt.
A run can ask the model again in the same turn, for example after a shell command
has finished. Only the first request of the turn carries the note
(`turn_note.without_note`). Compaction counts a stored note, because the model
reads it again in every later turn.

A turn of a stream session that a memory review covers
([memory-review.md](memory-review.md)) carries a one-line marker in the place
of the checkpoint, in every such turn: `[Memory review: …]`. The memory rules
(`module.vault.discipline`, revision 4) name it: with the marker the run
answers first and leaves the memory of the turn to the review that is due
after the final message. The rule says what that review reads, what it cannot
see, which the run saves itself, and that it is not certain: when none
follows, and that after a stop of the agent it comes at the earliest when the
user writes again. Every other run keeps the checkpoint described here, and
the rule to save by default.

## Budget

Framework plus every module block must stay within **18,000 characters**
(about 4.5k tokens at four characters per token). Single blocks stay within
2,400 characters, the memory section within 4,800 and the tools section within
4,800 (3,200 until 1.1.0b110 added `core.computers`). A host whose agents have no computer tools leaves that rule out with the tool-discovery module option `computers_guidance: false` (tool-discovery 1.1.0b4). `tests/prompts/test_prompt_lint.py` enforces this. In 1.1.0b100 the
composed framework and modules went from 33,819 to about 14,900 characters.

The prompt carries routing rules and non-negotiables. Detail that matters only
when a tool is used (search syntax, note format, folder conventions,
maintenance steps) belongs in that tool's description, where the model reads
it at the point of use.

## Writing rules

- **Agnostic.** No product, client or channel names, no other agents' tool
  names, no references to internal design documents.
- **True.** Name sources by their current id in backticks (`schedules`, not
  `scheduler`); name tools only if they exist. Do not describe runtime
  behavior that is not shipped. The lint test checks source names against
  `capability_map.SOURCE_SUMMARIES` and module descriptors; the legacy
  `prompt_tool_names` suite checks tool names against the real registrations.
- **Consistent.** One rule in one place. The framework says how tools,
  evidence and authority work; a module block says when to use its source and
  what never to do with it. Host blocks set policy (for example how much to
  delegate) and must not contradict framework rules.
- **Short.** Lead with when to use the capability, then the rules that change
  behavior. Prefer one sentence per rule.

## Adding a block

1. **A framework or module rule shipped by core:** add an entry to
   `packages/runtime/src/openagent_core/prompts/rules.json` with `id`,
   `revision`, `text`, `provenance`, `section` and `priority`, and select it
   from the module descriptor (`prompt_rule_ids`). Only `core.identity`,
   `core.principles` and `core.reporting` are always on.
2. **A block a module package owns:** define
   `PromptBlock(id, revision, text, provenance, section=..., priority=...)` in
   the package and contribute it through `additional_prompt_blocks` or the
   module's `ModuleContribution.prompt_blocks`. Contribute it only when the
   module's `agent_tools` surface is enabled.
3. **A host block:** pass `PromptBlock`s through a `HostPromptProvider` or
   `_host_prompt_blocks`. Host ids cannot start with `core.` or `module.`.
   Per-turn data goes through a `HostContextProvider`, never into a block.

Choose the section by purpose and a priority that places the block among its
neighbours (existing blocks use 0, 10, 20, ...). Bump the block's `revision`
whenever its text changes. Placeholders such as `{{OPENAGENT_VAULT_PATH}}` are
substituted by the agent at composition time.

Then run `tests/prompts` (composition, receipts, cache boundary, verbatim
memory guard, lint and budget) and `python tests/parity/run_legacy.py`
(tool names). Changing the memory wording also means re-anchoring
`tests/fixtures/prompts/framework-v1.1.0b100.txt` in the same reviewed change.

## Device guidance

When the authorized catalog contains both window tools, the capability map
prefers a background observation and action on the verified window and process.
For a dedicated browser with tab discovery and page reading, it recommends
page references first. These hints never enable tools, grant device access
or replace a host description.

The agent host and a connected device have distinct identities even if the
host name resembles the person's device. Preserve the intended target through
delegation and resolve identifiers there. A login redirect in an isolated
browser provides no evidence about the user's browser profile. Prefer
background work and ask before taking focus.

Keep passwords out of narration, saved notes and final replies. Direct the
person to the appropriate sign-in surface without echoing credentials.
