# Capability host

Optional engine-free discovery and execution host. Construction receives explicit paths and capabilities, does not create files, and installs no built-in tools. Plugin loading is disabled unless the host product enables it. Per-principal durable idempotency, admission/revocation barriers, leases and lossless results retain the existing implementation.

Extracted from openagent-host-tools af6ad6871d4d1208874bf79735710d089f59b959. Public tool value types are provided by the independent openagent-tool-protocol package; there is no dependency on the runtime or concrete tools.

The stdio adapter reads complete bounded MCP catalogs and refreshes them on
`notifications/tools/list_changed`, bound to the same child process. Failed
refreshes remove stale definitions and publish an unavailable state. See
[the unreleased source contract and qualification](../../docs/mcp-catalog-refresh.md).

## On-demand processes

`MCPStdioServer(..., idle_timeout=seconds)` stops a ready child after that many
seconds without a call or resource read. The catalog read at the last start stays
published, so hosts keep offering the tools to the model while no process runs.
The next call starts the child again under the same spawn lock (one process for
concurrent callers), repeats `initialize` and `tools/list`, and reports a state
change only if the catalog differs. A call that is still running holds the
process; every call or read restarts the idle period. An idle stop is an expected
exit: it consumes no restart budget and does not unpublish the catalog. A failed
on-demand start publishes the server as unavailable and hands it to the ordinary
bounded restart supervisor. `idle_stopped` reports the state. The default,
`None`, keeps the child up for the adapter's lifetime.

A child that owns other processes (for example a browser) must stop them on
`SIGTERM`; the adapter terminates only its direct child and kills it after three
seconds.

## Local edit history

A trusted desktop host may enroll a dedicated workspace for local file edits.
Use a private state directory outside the workspace. Explicitly exclude
secrets, private data and any file the operator does not want copied.

```python
from openagent_capability_host import CapabilityHost, FileHistory

history = FileHistory(root, include=lambda p: p.suffix in {".txt", ".md"}, keep=32)
host = CapabilityHost(paths=paths, servers=servers, file_history=history)
# After a successful, authorized call with a checkpoint receipt
key = result.meta["openagent/checkpoint"]
relative_path, before, current = await history.preview(host, principal, key)
# Only after explicit operator confirmation
await history.restore(host, principal, key)
```

Only registered local `filesystem.write_file`, `filesystem.edit_file`,
`editor.edit` and `editor.apply_patch` mutations participate. Enrollment
rejects paths outside the workspace or inclusion policy, dot files, symlinks,
hard links and oversized inputs. The default capture bound is 2 MiB.
Other providers, shell commands and dry runs have no checkpoints. An
unchanged file has no receipt. A write that succeeds but cannot be sealed
returns `openagent/checkpoint_unavailable`. Retrying a completed mutation
can repeat its effects.

The internal SQLite database stores original bytes, paths, principal and
post-edit digests, with at most `keep` sealed entries and one pending capture.
Protect the state directory and backups accordingly. Preview and restore
are trusted operator APIs. Never expose them or the saved bytes to a model.
Both require current consent, provider access, principal identity and the
post-edit content. Restore replaces the file atomically or removes a new file.
It rechecks for conflicting edits immediately before replacement. Coordinate
other processes editing the workspace, since an external writer can race
the final filesystem operation. Ownership, ACLs and extended attributes are
outside this byte-level undo contract.

`tests/test_file_history.py` exercises the real optional filesystem and editor
providers, retention, invalid paths, consent, conflicting writes, replay and
restart. Those provider tests require the corresponding Tools packages.
