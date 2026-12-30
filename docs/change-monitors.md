# Change-only scheduled work

A host can attach a read-only probe to the ID of an existing authorized
scheduled task. Bind the same monitor again after a restart. Its reference
observation lives in the agent database.

```python
from openagent_core.extensions import EngineExtensions
from openagent_core.task_monitor import TaskMonitor

async def read(context):
    # The host verifies current access and returns a small JSON projection.
    rows = await source.open_items(context)
    return {"items": [{"id": row.id, "state": row.state} for row in rows]}

extensions = EngineExtensions(task_monitors={
    task_id: TaskMonitor(read, fields=("items",), unordered=("items",), version="1")
})
```

The callback runs inside the existing scheduler admission. As with goal
checks, the capability catalog refuses tools with declared effects during
the probe. The host must still enforce read-only behavior for external
adapters and tools that lack effect metadata. Standalone
schedulers without a runtime supply `None` and need an explicitly authorized
local source. A source must raise on failed reads. An empty list means the
source was successfully observed and contained no items. The read has a
ten-second timeout. Select up to 32 fields with at most 1 MiB of canonical
JSON per field. Unordered lists retain duplicates and ignore reordering.

The first sample runs the task. Unchanged samples and overlapping observers
produce a skipped run. Only the names of changed fields enter the prompt.
Configure the task to fetch details through its authorized tools. The
database stores field digests and a definition digest. A changed destination,
prompt, model, execution policy, owner context or monitor version resets the
baseline. Increment `version` if the data source or projection changes.

A SQLite trigger advances the baseline in the same commit that marks the
task run successful. A failed read, cancellation, pause or failed execution
preserves the prior successful baseline. Deleting the task deletes its
observation. Manual runs, webhook payloads and dry runs bypass the monitor.
A task's success is the host's responsibility. If a separate service delivers
a notification later, the host still needs delivery receipts and idempotency
for that service.

`tests/public/test_task_monitor.py` exercises the sequence A, A, read error,
A, B, B across a database reopen. It expects two agent calls, one read error
and three skips. Other cases cover concurrent schedulers, manual execution,
cancellation, failed downstream work, paused goals and changed definitions.
