# Optional remote capabilities

Core defines contracts, not a device or account topology. A host may run with
zero clients, one or many clients, zero or many human principals, or non-human
principals. None of the adapters below is installed implicitly. The host owns
identity, current authorization, audience, enrollment and transport.

## Remote MCP sources

`openagent_core.remote_mcp.RemoteMcpRegistry(catalog, transport)` accepts a host
transport exposing `catalog(context, selectors)`, `call(context, scope, name,
arguments)` and `read(context, scope, uri)`. Catalog rows contain neutral
`host_id`, `generation`, `server`, `version`, `catalog_digest` and `tools` fields.
`resource_protocol: "mcp-app-resources/1"` is required only for resource reads.
Catalog limits are 256 sources, 512 tools/source, 4096 tools total and 2 MiB.

Call `await registry.synchronize(context)` before discovery. Its returned
snapshot can be used with `registry.discovery_scope(context, topology)` to avoid
repeating the full topology read for each source. Calls and resource reads
always revalidate the exact host, generation, server, catalog and principal /
session / audience before execution and before returning results. An incomplete
catalog retains previously known sources without making them executable. A
transport that returns `None` or raises an `OSError` can recover the same
references after the exact authorized topology returns. During the outage,
discovery exposes no executable tools or resource URIs. The host may authorize
`tool.discover_source_status` for the exact source and its current audience.
A transport `PermissionError` or authoritative removal revokes the binding.
An interrupted call is never sent a second time. Tool metadata and declared resource
URIs never authorize access or select a different source. Sources are bounded to
4096 registrations; hosts should bound the lifetime of their catalog instances.

Tool references keep the same public identity across model and app surfaces.
The MCP adapter resolves standard guest tool names within the exact originating
source, preserving established discovery and workflow names.

A tool row may also declare its effect, in the wire form of the tool
protocol's manifest: `classification` is `read_only`, `idempotent` or
`mutating`, and `classification_by_argument` maps one string argument's values
to a classification for tools that mix reads and changes. Core reads them
with `openagent_core.computer_tasks.invocation_class(tool, arguments)`. The
most restrictive matching rule applies, and anything missing or malformed
counts as mutating. The registry itself ignores these fields. A
[task computer broker](#what-a-principal-without-ordinary-use-can-reach)
uses them to decide what a principal without ordinary use may invoke.

A transport may implement `stream(context, scope, name, options)` as an
asynchronous iterator of media packets. A source then serves
`CapabilityCatalog.stream_tool` for its declared tools through that same exact
transport. Without it the source has no live media.

## Optional engine adapters

`ToolInventoryContext` exposes a bounded current tool result through an ephemeral
execution scope. The host selects the source/tool, context key, normalizer,
instructions and list key; Core interprets no domain identities. Discovery
is scoped to the selected source and checks its current authorization and
principal context before invoking the inventory tool. Deferred work
receives no interactive inventory. `AgentExecutor` accepts optional
`request_scope`, `command_handler` and `require_final_answer` arguments. The
request scope yields the resolved request; commands return a handled answer or
`None`. The original execution loop remains the sole engine implementation.

## Optional media

`CapabilityCatalog.stream_tool(tool_ref, options, context)` streams bounded JSON
packets from one exact optional executor. Core knows no video codec, desktop,
Electron, network protocol or user count. Authorization is checked before start
and before every published packet; catalog replacement, definition mutation and
lease revocation close the iterator. Closing it releases the producer. Sources
requiring canonical result/invocation provenance are denied until they provide a
streaming privacy publisher. A stream cannot substitute another executor.

`MCPPool.register_media_executor(server_name, executor)` is a trusted host API.
An executor provides `metadata(tool_name)` and an async `stream_tool` iterator.
Replacing it invalidates existing references. The host must qualify its transport
before registration. Ordinary MCP sources and no-client runtimes require no
media executor. `SessionInspection.participants` returns saved visible human
authors across the exact authorized session, independently of transcript pages;
authorship is descriptive and grants no membership or access.

### Live desktop in an authorized session

`ComputerInteraction.stream(context, tool_ref, options, source_id=...)`
opens media for an exact app-visible desktop. The host authenticates the
human viewer, resolves the session and chooses the source from its current
assignment. Core requires `run.execute` for the session as well as the
producer's `tool.call` and `tool.publish` permissions and registration. It
checks the active viewer and producer before sending each packet. While
a packet read is pending it checks them again every two seconds, including
the exact registration and descriptor. Revocation, cancellation and
iterator close clean up the producer. A replacement registration is a new
source that requires fresh discovery and a new view.

Use the optional `NativeDesktopMedia` from `openagent-device-tools` with a
trusted binary and host-selected environment. On headless X11, start the
producer in the assigned workload with exactly its `DISPLAY` and
`XAUTHORITY`. Register it against that workload's desktop tool and grant
only the current capability lease. Stream requests may supply
`display_id`, `fps` and `max_duration_seconds`. The producer validates their
bounds. Command paths, environment and the source selector belong to the host.

```python
from contextlib import aclosing
from openagent_core.computer_interaction import ComputerInteraction

desktop = ComputerInteraction(runtime)
async with aclosing(desktop.stream(
    verified_context, tool_ref, {"fps": 15}, source_id=assigned_source_id,
)) as packets:
    async for packet in packets:
        await transport.send(packet)
```

Keep the reader active while serving a view. A transport owns backpressure,
disconnect detection and explicit iterator closure, including when the viewer
pauses without requesting further packets. The native producer restarts its
bounded encoder cycle on the same command and display. Renew host grants for
that exact registration only. A revoked grant or a different generation
requires reopening with a fresh context. The encoded packets can travel over
a host-authenticated transport without writing a video to disk. See the
[isolated Linux producer qualification](qualification/session-scoped-desktop-stream-2026-11-24.json).

## Task computers in embedded hosts

`openagent_core.computer_tasks.TaskComputerBroker` connects the existing
remote MCP registry to a host-provisioned machine. Importing the broker requires
SQLAlchemy asyncio and the driver for the host's SQLite or PostgreSQL engine.
An embedded API or worker can run on a read-only filesystem. Files, browser
profiles, shell processes and the capability host's state belong on the assigned
machine. The machine can reconnect while the runtime runs on another worker.

A `ComputerTask(project, task, base_version)` identifies an immutable starting
version. The allocation key includes the computer's logical owner, with its
identity authority and tenant, the agent, project and task. The owner is the
authenticated initiator unless trusted host code names another principal of
the same tenant, as described under
[owned computers](#owned-computers-and-delegated-access). Reusing the same task with a
different base fails. Supply a stable task for a persistent personal computer.
Supply distinct task IDs for parallel isolated workspaces forked from a project
version. The provider owns volume snapshots, writable overlays, browser profiles,
OS isolation, resource limits, cleanup and any explicit merge back into a project.

The host composes a broker with its async SQL engine, authorizer, provisioner,
and normal registered-device transport. The provider implements
`ensure(allocation)` and `connection(allocation, machine_id)`. Use the durable
`allocation.key` as the infrastructure idempotency key. Concurrent requests and
lost provisioning responses can invoke `ensure` again. Return the same unique
machine ID, preserve its data and never run a task on the API host. An interrupt
may leave infrastructure provisioned before its SQL receipt is written. The
provider reconciles it by allocation key. Destruction requires separate provider policy.

`connection` authenticates the machine's enrollment and returns
`ComputerConnection(machine_id, host_id, generation, expires_at)`. The host ID
remains bound to one allocation. Each new connection gets a strictly increasing
generation. The attested Unix expiration must fall within the configured
maximum lease duration. Refresh before expiry with `attach`. After expiry or
disconnect, the provider must attest a new generation. Call `disconnected(lease)`
when an exact registration is lost. Delayed disconnects cannot detach a successor.
`revoke(context, task)` permanently closes that allocation, including a pending
reservation.

```python
broker = TaskComputerBroker(engine, authorizer, provider, remote_transport,
                            delegations=live_delegations)
await broker.initialize()  # host provisioning
await broker.provision(verified_context, task)
lease = await broker.attach(verified_context, task)
async with broker.tools(runtime.capabilities, verified_context, lease) as bound:
    run = await runtime.submit(request, bound)
    result = await runtime.wait(run.run_id, bound)
```

Mount the tools before submitting the turn. Keep the mount until the run
finishes. Within that execution, the capability catalog contains only the
assigned target's registrations. Local worker tools, other connected machines
and references from other tasks are unavailable, including after disconnect.
The run's invocation receipts identify the enrolled host, connection generation
and catalog partition used for every device call.
Overlapping mounts of the same execution share their registrations. The final
mount releases them. An offline target or incomplete initial catalog prevents
admission. Any host command handlers that bypass the catalog remain the host's
responsibility.

A host that serves runs through an HTTP gateway, where `submit` answers
before the run executes, registers the broker's run binding instead. Each
run then uses the computer its host policy assigns, mounted from just before
the executor starts until it ends:

```python
registry.bind(RunContextBinding, broker.run_binding(runtime.capabilities, select))
# select(request, verified_context) -> ComputerTask | None, host policy
```

`RunContextBinding` is the runtime's generic hook: `bind(request, context)`
is entered around the executor and yields the context it sees. It must keep
the verified tenant, session and initiator; the run sees the capability
catalog as it is once the binding's sources are mounted. The broker's binding
provisions (idempotent), attaches under the run's own context and mounts the
target's sources as `tools` does; a run for which `select` returns None has
none of them. An optional `relocate(request, context, task, lease)` returns
a transfer ID when the current placement must move before the run uses it
(its node drains): the binding transfers under the run's context and attaches
the new placement. While a run is bound, its catalog holds only the
computer's sources, so a host assigns computers to the runs that need them.

Grant `computer.provision`, `computer.attach`, `computer.use`, `computer.publish`
and `computer.revoke` against the scoped `computer-task` resource as needed.
Separately authorize `computer.base.read` on `computer-project-version` using
the JSON pair `[project, base_version]` and the explicit result audience. This
permission is checked when cloning the base and whenever the derived machine
is used.
Use a fresh authenticated context on every entry. A deferred turn additionally
requires a verifiable live delegation and carries no interactive device lease.
A context's catalog partition selects the assignment and generation, and
the broker rechecks the live assignment, audience and policy on each call.
The device edge must call `await broker.admit_target(context, host_id,
generation)` at admission using its authenticated enrollment, then dispatch via
its normal per-principal capability host with its own consent, cancellation and
idempotency barriers. Preserve exact host, generation, server and catalog
digest across the transport. Revocation blocks new admissions and suppresses
late results. Calls already admitted by a target may have performed a mutation
and must be reconciled before retry.

The public broker suite exercises independent users and parallel tasks, lease
expiry, revocation, reattachment and a default worker tool on SQLite and
PostgreSQL. The optional device qualification uses two local capability hosts,
real filesystem/shell providers, two dedicated Chrome sidecars and a local
cookie page. It restarts both hosts, then checks each user's file, shell output
and browser cookie through new generations. It uses a deterministic model
boundary and fixture infrastructure on one OS account. A deployment qualifies
its own VM isolation, certified transport, cancellation and snapshot provider.

### Owned computers and delegated access

These contracts first shipped in [Core beta 187](releases/v1.1.0-beta.187.md).
The [compatibility notes](#compatibility-of-the-ownership-candidate) cover existing
hosts and the boundaries each deployment must qualify.

A host can give a computer an owner other than whoever happens to start a
turn. Name the owner in the task:

```python
agent = PrincipalRef(authority, tenant, agent_id, "agent")
desk = ComputerTask("workspace", "desk", base_version, owner=agent)
```

Every caller of the same agent that passes this task reaches the same
allocation, machine and disk, whichever session or initiating principal the
call comes from. Use the agent's own principal for a computer that belongs to
the agent. Use a member's principal for a computer that the member lends; it
stays theirs. The owner
must belong to the caller's tenant. Only host code builds a task. The viewer
gateway's task resolver is the place to name the owner for an opaque alias. A
request body can never select one.

The owner acts under the host authorizer alone, exactly as an initiator does
on its own computer today. Any other principal also needs a durable grant:

```python
from openagent_core.computer_tasks import COMPUTER_CONTROL, COMPUTER_OPERATE

await broker.grant_access(admin_context, desk, member, COMPUTER_OPERATE, session_id=room)
await broker.grant_access(admin_context, desk, guest, COMPUTER_CONTROL, session_id=room,
                          expires_at=deadline)
await broker.revoke_access(admin_context, desk, guest, session_id=room)
entries = await broker.access(admin_context, desk)
```

The host authorizes `computer.access.grant`, `computer.access.revoke` and
`computer.access.read` on the `computer-task` resource for the caller of these
methods. A grant cannot carry those three actions, so access management is
never delegated through a grant. The grantee must belong to the same tenant.

A grant names the broker actions it admits. `COMPUTER_ACTIONS` is the full
set. Four presets cover the common cases.

| Preset | Actions | Typical holder |
| --- | --- | --- |
| `COMPUTER_OPERATE` | provision, attach, use, publish, checkpoint | A principal whose turns run on the computer |
| `COMPUTER_VIEW` | viewer capture, publish | A person watching the desktop |
| `COMPUTER_CONTROL` | the view actions and viewer input | A person who may also type and click |
| `COMPUTER_READ` | read, publish | A person or service that may read what the machine exposes |

A grant is an additional condition. The broker first asks the host authorizer
about the exact action, as before, and then requires the grant to name it. A
host policy that refuses a caller still refuses it when a grant exists.

#### What a principal without ordinary use can reach

Four actions let a principal reach a computer, and they are not equivalent.

| Action | Admits |
| --- | --- |
| `computer.use` | Ordinary execution of every tool the machine exposes, subject to `tool.call` policy |
| `computer.read` | Only invocations that a reviewed server declares read-only for their exact arguments |
| `computer.viewer.capture` | Only the desktop's screen capture and its live media |
| `computer.viewer.input` | Only the desktop's pointer and keyboard actions |

The logical owner needs `computer.use`, as before. A delegated principal is
admitted when its grant names at least one of the four and host policy
approves that same action. A grant with only `computer.publish` reaches
nothing. Narrow `computer.read` to one server with `computer.read:<server>`
or to one tool with `computer.read:<server>/<tool>`.

The broker decides at dispatch, for every call, resource read and media
stream that enters the machine through the capability catalog. It does not
rely on which tools a client was shown or which route it used.

- **Reviewed servers.** Pass `reviewed_servers` when constructing the broker:
  the names of the machine servers whose declared tool effects the host has
  reviewed, typically those built into its sealed image. A server's own claim
  proves nothing until the host names it. With no reviewed server, a principal
  without ordinary use reaches nothing.
- **Reads.** A call passes under `computer.read` when the tool's row on a
  reviewed server classifies those exact arguments as `read_only`. The row is
  the one pinned by the catalog digest of the caller's reference. An interface
  resource is a read of its whole server.
- **Desktop.** Capture is the desktop tool's `get_screenshot` when its row
  declares that read-only. Input is one of the pointer and keyboard actions of
  the [direct desktop contract](#direct-desktop-interaction). Arguments other
  than `action`, `coordinate` and `text` are refused.
- **Discovery.** Such a principal is shown exactly the tools it could invoke.
  A reference or scope for any other tool is refused when used.
- **The device edge.** The broker adds `admission` to the scope it passes to
  the transport: `{"ceiling": "read_only"}` when it admitted a read or a
  capture. A device edge built on `openagent-capability-host` passes it as
  `ceiling`, and that host refuses, before any effect, a call that its own
  manifest classifies above it. The Lima provider forwards the field in its
  request to the guest.

```python
broker = TaskComputerBroker(engine, authorizer, provider, transport,
                            reviewed_servers={"filesystem", "computer-control"})
await broker.grant_access(admin_context, desk, guest,
                          {"computer.read:filesystem", "computer.publish"}, session_id=room)
```

Host policy still decides live. When it stops approving `computer.use` for a
principal whose grant also names a read, that principal keeps only the read:
its mounted references to other tools end at their next use.

Pass `session_id` to confine a grant to one session. Leave it out to cover
every session of that principal, for example for scheduled work that opens a
new session each time. When both exist, the decision for the caller's session
applies. Revoking one session therefore closes it even when a grant for every
session remains. `expires_at` is a Unix time after which the grant stops
admitting.

Each decision has a generation. Repeating an identical grant keeps it. A
change of actions or expiry, a revocation and a later grant each issue the
next one. A delegated lease records the grant and generation it was issued
under, and its catalog partition carries both. After any change, the leases,
mounted tools and viewer handles issued under the earlier decision stop
working, including when access is granted again later. A media stream ends
with them when it is bound to the grant as described below. The principal
attaches or resolves the computer again to continue. The computer's epoch
does not move, so other principals keep their leases and running turns.

Revocation closes new admissions for that principal at once. A call the
machine already received may have taken effect. Its result is withheld from
the revoked principal, in the same way as after the whole computer is revoked.
A principal with no grant at all is told that the computer is unavailable, as
any non-owner was before. A principal whose grant was revoked, has expired or
lacks the action receives an authorization error.

Each principal and session mounts its own catalog registrations. A tool
reference or viewer handle issued to one of them does not work for another.
The device edge must admit calls with `broker.admit_target(context, host_id,
generation)`, as documented above, and must not compare the caller with the
owner. The reference Lima provider presents the owner's account to the guest
for every caller, so that everyone opens the same desktop session and browser
profile. Durable invocation receipts still record the actual initiator.

#### Viewer handles of delegated principals

`GET /targets` adds a positive integer `access` for a delegated viewer. Send
it back with `epoch` and `generation` on `POST /interact`. A missing or
different value yields 409 with `stale_computer_target`; refresh the target
list. Owners receive and send the same fields as before.

#### Live media of a mounted desktop

When the provider's transport implements `stream`, the mounted desktop tool
serves live media through the broker. Open it with the ordinary entry point
and the mounted context:

```python
async with broker.tools(runtime.capabilities, viewer_context, lease) as bound:
    (target,) = await ComputerInteraction(runtime).targets(bound)
    packets = ComputerInteraction(runtime).stream(bound, target["tool_ref"], {"fps": 15})
```

The broker requires `computer.viewer.capture` from the owner as well as from
a delegated principal, because running turns on a computer does not include
watching it. It checks the exact lease, that permission and publication
before the encoder starts and before each packet leaves. A principal without
ordinary use also needs the desktop on a reviewed server. While the encoder
is idle, the direct desktop service repeats the check every two seconds
through the catalog. Revocation, an expired grant or a withdrawn policy ends
the stream and releases the encoder; a frame already produced is not sent.
The desktop tool's row carries `openagent/liveMedia` in `_meta` when the
provider can stream.

A producer that a host registers outside the broker, as described under
[live desktop in an authorized session](#live-desktop-in-an-authorized-session),
follows session and producer authorization only. Pass a trusted `admit`
callback to `ComputerInteraction.stream` to bind such a stream to a computer
grant. Core calls it at the same points and ends the stream when it raises.

#### One participant changing the computer at a time

Several people and several running turns can be admitted to change one
computer. Construct the broker with `control_hold_seconds`, greater than 0
and at most 300, to give one of them direction at a time. Without the option
nothing is arbitrated, as before.

- **What takes direction.** Every invocation that is not declared read-only on
  a reviewed server: a keystroke in the viewer, and equally a file write or a
  shell command in a turn. Reads, captures and media never wait.
- **Who holds it.** One principal and session, either as a person acting
  directly or as its running turn. Each further change by the holder renews
  the hold. An idle hold lapses after the configured interval.
- **Passing it on.** A person takes direction from a running turn at once.
  Nothing takes it from a person, or from another turn, before the hold lapses
  or is released. A finished turn releases its hold when its mount closes.
  `POST .../release` with the viewer handle, or `broker.release_control`,
  releases a person's hold. Revoking the holder's session releases it too.
- **What the others see.** Nothing is dispatched for them. A turn receives a
  tool result with `error_type: computer_input_busy`, `effects: none` and
  `retry_after_seconds`, and continues. The viewer route returns 409 with
  `computer_input_busy`, `retry_after_seconds` and a `Retry-After` header.
  Their leases, mounts and reads are unaffected.
- **The device edge.** Each change of holder raises an epoch, which the broker
  passes as `admission["control"]`. A device edge built on
  `openagent-capability-host` passes it as `control_epoch`, and that host
  refuses a change admitted under an earlier holder that arrives after a
  later holder acted. Its existing machine-local lease still serializes the
  calls themselves.

Every gateway worker and runtime that serves a computer must use the same
setting. A worker running an earlier release does not arbitrate.

#### Calls still running on the device

A call that the device has not answered yet is checked again every
`running_recheck_seconds` (default 2, at most 60; `None` restores the
released behavior of letting an admitted call run to completion). At each
check the caller must still hold the same lease and standing, and a change
must still hold direction, which the check also renews so that a long change
never lapses into another participant's hands. Revoking a grant, fencing the
lease for a suspension or a move, or a person taking direction from a turn
cancels the call. The transport receives the cancellation, and a capability
host stops the provider's work: a shell command is terminated. Because a
change may already have begun, the caller gets the authorization error or a
`CapabilityUnavailable` whose message says the outcome is unknown, never a
`computer_input_busy` receipt with `effects: none`.
Taking or renewing direction is followed by another check of the caller's
standing, so a revocation that commits in between hands the hold back at
once instead of leaving it with the revoked caller until it lapses.
`tests/public/test_computer_shared_devices.py` revokes a visitor while its
shell command sleeps on a real capability host and checks that the command
never reaches its final write.

Run [examples/shared-computer.py](../examples/shared-computer.py) for a local
walkthrough with an in-memory machine:

```sh
PYTHONPATH=packages/runtime/src python3 examples/shared-computer.py
```

It needs Python 3.11+, SQLAlchemy asyncio and aiosqlite, and prints:

```text
bob reads: drafted in room-1
bob is offered: ['read']
bob writes: denied
same computer: True
carol: no access
bob after revocation: denied
alice continues: drafted in room-1
moved: completed stopped
after the move: drafted in room-1
epoch advanced: True
```

### Moving a computer between placements

A computer keeps its allocation, owner and grants when it moves to another
machine or host. Two parties share the work, and the contract keeps them
apart.

| Responsibility | Owner |
| --- | --- |
| Who owns the computer and who may use it | Core, in the task and access rows |
| Which placement is current, and the epoch that admits it | Core, by compare-and-set on the task row |
| The record of each move and of the proof received | Core, in the transfer row |
| Stopping or isolating the previous machine | The host's provider |
| Excluding the previous writer from storage and network | The host's provider and its storage authority |
| Choosing a compatible target and attaching the volume there | The host's provider |

Core cannot observe a disk or a network path. It refuses to open the next
placement until the host has attested that the previous one can no longer
write, and it records that attestation.

A provider that can move computers implements two more methods. Both receive
the same `ComputerTransfer` again after an interruption and must be
idempotent for its `transfer_id`.

```python
async def exclude(self, allocation, transfer) -> ComputerExclusion: ...
async def place(self, allocation, transfer) -> str: ...
```

`exclude` returns `ComputerExclusion(kind, evidence_sha256, epoch=0)` once the previous
placement cannot write. Use `fenced` when the storage and network authority
excluded the previous writer without its cooperation. Use `stopped` when the
host observed the machine stopped and sealed its volume, as in a planned move.
The digest identifies evidence that the host retains. While exclusion is not
proven, `exclude` raises. `epoch` is the highest admission epoch the storage
side has recorded; activation always lands above it. `place` prepares the
machine of the next placement and returns its identity.

```python
done = await broker.transfer(context, task, "move-2026-11-26-a", target="pool-b")
```

`transfer` requires `computer.transfer` and base-version permission, and a
grant naming `computer.transfer` for a caller that is not the owner. `target`
is an optional opaque placement chosen by the host. The call proceeds in
three durable steps.

1. **Fence.** One compare-and-set moves the task row to `transferring` at a
   new epoch and records the transfer with the previous machine, enrollment
   and generation. Every lease, mounted tool, viewer handle and stream ends.
   `attach`, `current_lease` and `suspend` refuse the computer.
2. **Receive the proof.** The broker calls `exclude` outside any transaction
   and stores the returned kind and digest.
3. **Activate.** The broker calls `place`, then a second compare-and-set
   records the new machine and reopens the computer as `offline` at an
   epoch above both the fence and the proof's `epoch`. A regular `attach` brings it online with fresh leases.

Repeat the same ID after a lost response, a failed hook or a coordinator
restart. The call resumes at the recorded step and returns the same completed
record once done. `transfer_status` reads that record. While a transfer is
open, a different ID fails with `IdempotencyConflict`, and so does the same ID
with a different target. Revoking the computer during a transfer wins, and
the transfer can no longer complete.

Nothing other than a stored proof reopens a fenced computer. An expired
lease, a missing heartbeat or a deleted machine is not proof, because an
isolated host may still be writing. If the host cannot prove exclusion, the
computer stays closed until it can, or until an operator aborts.
`abort_transfer` returns the computer to its previous placement at a new
epoch, before activation only. The fenced generation stays unusable, so the
previous machine must attest a new one. If the host had already withdrawn
storage or network access, restoring it is the host's own operation.

The task row keeps the previous generation as a floor. The first connection
on the next placement must present a higher generation, and the broker passes
the floor to `reconnect` and `connection_at` as the stale generation. A
previous machine that comes back with its old generation is rejected, and its
delayed `disconnected` callback changes nothing. A computer can later move
back to a machine it used before, under a new generation.

A capacity reservation stays bound to its pool. A provider that moves a
computer inside one pool releases running capacity when it observes the stop
and reserves it again on attach, as it does for suspension. Moving between
pools is not supported by `SqlComputerCapacity`. The Lima reference provider
manages one hypervisor and does not implement the two methods; `transfer`
fails for it before changing anything.

#### Reopening after the authority database is restored

A point-in-time restore forgets every epoch issued after its backup, so the
broker would issue them again, and a capability host that recorded a later
control epoch would refuse every change. Before serving computers from a
restored database, the host calls the trusted operation

```python
await broker.reopen_after_restore(int(time.time() * 1000))
```

with a floor above any epoch that can have been issued; wall-clock
milliseconds suit epochs that grow by one. Every computer and control epoch
continues above the floor, every lease and viewer handle issued before is
closed, an online computer has to attach again, and control holds end. An
open transfer keeps its state and resumes with the same ID. Repeating the call
with the same floor only closes leases again.

Grants are not changed: a revocation recorded after the backup is lost with
it. The host applies such revocations again, from its own records, before it
reopens. The host's live authorizer is still consulted on every use.

#### A volume fence that outlives the authority database

`openagent_core.computer_volumes` provides the storage side for machines
whose volume sits on a local filesystem with native locking. `LocalVolume(directory,
allocation)` keeps a record next to the volume: the one writer machine and
generation, the generation floor, the highest admission epoch, retired
placements, the admitted successor and every transfer's proof.

- A machine process calls `claim(machine_id, generation)` before writing
  and keeps the returned claim open. The kernel enforces an exclusive file
  lock with `flock` on POSIX or native locking on Windows. A
  retired placement, a generation at or below the floor, any machine other
  than the admitted successor, a sealed volume and a second live writer are
  refused.
- `exclude(transfer)` succeeds only by taking that lock, so a writer that
  is alive, hung or partitioned keeps the transfer in `fencing`. It retires
  both the transfer's source and any writer the record names, which covers
  an authority that lost track of the current writer.
- `admit(transfer, machine_id)` names the only machine that may claim next.
  `attest(machine_id, generation, admission_epoch)` refuses a connection to
  anything but the live recorded writer, and refuses an epoch below one it
  already recorded. `seal()` refuses every later claim.

`VolumeFencedProvider(machines, root)` wraps a machine provider with one
such volume per allocation. It supplies `exclude`, calls `admit` after the
inner `place`, attests every `connection_at` and seals the volume in
`fence` before the inner provider stops the machine. The inner provider
boots machines and names successors; it never decides who may write.

Restoring the authority database to an earlier point, or losing it,
changes nothing on the storage side:

- A restored row that names a retired machine cannot bring it back; the
  machine's claim is refused, so `attach` fails. Repeating the same transfer
  ID finds the stored proof and successor and activates above every epoch
  the volume saw. A new transfer ID first has to exclude the current writer.
- An empty database provisions the same allocation again, but its first
  machine cannot claim the volume, and a recovery transfer fails with
  `VolumeBusy` while the old writer runs. Once it has stopped, the transfer
  retires it and continues above every recorded epoch.
- A revoked computer stays sealed for every later authority.

A restored row may still list the previous lease as current until it
expires. Its machine cannot write, because its process is gone and cannot
claim again, and `reopen_after_restore` closes it.

The guarantee depends on reliable native locks on the filesystem that holds
the fence directory. A local disk qualifies. A network filesystem without
reliable locks, a block device attached to several hosts, a cloud volume
or a remote hypervisor does not: there, the host's own storage authority
must implement `exclude` and keep `exclude` raising while it cannot prove
the previous writer gone. `tests/public/test_computer_volume_fence.py`
moves a computer between real machine processes that share one fenced
directory, through `TaskComputerBroker.transfer` and `attach`.

#### Writers whose processes can outlive them

A machine whose commands can outlive its own process, such as shell commands
started in their own sessions on a shared host, claims with
`claim(machine_id, generation, contained=False)`. The kernel lock then only
proves that the machine's process ended. Such a writer is excluded, and the
same placement may claim again, only after it recorded a clean stop with
`VolumeClaim.stop()` once every process it started has ended, or after the
host restarted, which the record detects from the boot identity
(`/proc/sys/kernel/random/boot_id` on Linux, `kern.bootsessionuuid` on
macOS). A killed or crashed writer leaves the transfer in `fencing` with
"Processes of the previous writer cannot be proven stopped". A machine
contained by its own process, such as a virtual machine whose hypervisor
process holds the claim, keeps the default `contained=True`.

When the inner provider of `VolumeFencedProvider` has
`halt(allocation, machine_id)`, a new transfer first halts its source and
any recorded writer, as a planned move. A repeated transfer never halts the
successor it already admitted.

### Local process computers

`openagent_core.process_computers.LocalProcessComputers(home, launcher)` is
a reference provider and transport for one trusted host. Each placement is
a process started from an operator-owned launcher, which receives the fence
directory, disk directory, allocation, machine identity and generation. The
launcher claims the volume, builds a capability host over the disk and
serves it with `openagent_capability_host.stdio.serve_stdio(host)`. The
controller talks to it over the same guest channel as the Lima provider.

```python
machines = LocalProcessComputers(private_home, ["/opt/operator/bin/computer-launcher"])
provider = VolumeFencedProvider(machines, machines.volumes)
broker = TaskComputerBroker(engine, authorizer, provider, machines)
machines.bind(broker)
await broker.initialize()
```

- A turn mounts and uses the computer exactly as on any other provider.
- `attach` starts the machine process if it is not running, at the
  generation above the volume's floor, and answers only after the launcher
  holds the volume.
- `transfer` closes the previous process's input; the launcher closes its
  host, which ends the shell provider's commands, records the clean stop and
  exits. A launcher that does not stop within `stop_seconds` is killed and
  the transfer stays closed.
- A cancelled or revoked call is cancelled inside the machine, not only in
  the controller.

A process is not a sandbox and gives no network or filesystem isolation
beyond what the launcher's capability host enforces. Use it for development,
local qualification and single-user hosts that already trust their tools.
[A fixture launcher](../tests/public/fixtures/process_machine.py) uses the
filesystem and shell providers; `tests/public/test_process_computers.py`
runs agent turns through the runtime and the broker on it, moves the
computer during a running command, refuses a crashed placement until a
simulated host restart, refuses a returning old placement and cancels a
revoked visitor's command inside the machine. These are application-level
failures on one host. They do not qualify exclusion on network or shared
block storage, egress closure, or a node that returns after a partition.

### Qualifying another placement backend

An adapter for an orchestrator, hypervisor or storage system implements the
same provider hooks and keeps its infrastructure outside Core:

| Hook | What the backend must guarantee |
| --- | --- |
| `ensure`, `place` | One machine per allocation, the same identity on redelivery |
| `connection_at(..., admission_epoch, stale_generation)` | Answer only for the placement that holds the volume now; enroll a new generation when `stale_generation` is current; refuse an epoch below one the storage recorded |
| `exclude` | Return a `ComputerExclusion` only once the previous writer can no longer reach storage or network, without its cooperation, for example an exclusive block-device lock with the old client blocked; otherwise raise and keep raising |
| `halt` (optional) | Stop a previous placement for a planned move; the proof stays with `exclude` |
| `fence` | Revocation: stop the machine and refuse its storage to every later placement |

A lease timeout, a deleted pod or a missing node is never proof.
`openagent_core.computer_qualification.qualify_failover(broker, harness, user=,
operator=, task=, transfer_id=, restore_floor=)` checks such an adapter in
its own laboratory. The harness writes and reads the disk through the leased
placement, makes the placement fail without a clean stop, lets it come back
by itself and performs the operator's recovery. The qualification attaches,
writes, fails the placement, moves the computer, repeats the move, revives
the old placement, checks the old generation, reattaches, reads the data
back and, with `restore_floor`, reopens after a simulated restore. It fails
if anything writes twice or a fenced epoch is reused. A move that cannot be
proven is reported as `withheld` and must keep the computer closed. Run it
once per failure kind the backend offers: process or pod loss, node power
loss, storage path loss, network partition and a node that returns.

`tests/public/test_computer_qualification.py` runs it against a contained
machine process, an uncontained process machine that is proven only after a
simulated host restart, and a provider that claims exclusion without
enforcing it, which the qualification rejects. No Kubernetes, CSI or network
block storage backend was available for this candidate; such an adapter is
unqualified until it passes this qualification on its real backend.

### Computers on remote nodes

`openagent_core.remote_computers.RemoteComputers(home, dispatcher)` is a
placement provider and transport for machines that run on other hosts. Core
never chooses or reaches a node: the host's `PlacementDispatcher` receives a
`PlacementOrder` (allocation, machine, generation, controller address, a
per-order secret, the canonical archive to start from and the transfer's
opaque `target`) and delivers it to a node it authorizes. The node connects
back to the controller, proves the order with an HMAC of the secret, and
serves the guest protocol with `serve_placement(order, home, build_host)`.

```python
machines = RemoteComputers(private_home, host_dispatcher, listen=("0.0.0.0", 7700), advertise="ctl.example:7700",
                           ssl=controller_context)  # server certificate, requires node certificates
await machines.start()
broker = TaskComputerBroker(engine, authorizer, machines, machines)
machines.bind(broker)
```

Each node writes only its own disk. The authority's copy is the canonical
volume in `SealedVolumes` next to the controller:

- A move is planned. `exclude` asks the current placement to seal: it stops
  its capability host and every process it started, archives its disk and
  returns the archive, which becomes canonical. The proof is `stopped` with
  the archive's digest. The next placement starts from exactly that archive.
- The record admits one writer at a time, refuses retired placements,
  generations at or below its floor and any machine other than the admitted
  successor, and accepts one seal, from the current writer only. A node that
  comes back with an old order is refused (`no_order`) and cannot replace
  the canonical volume.
- A placement that reconnects without a move resumes its own disk at the same
  generation (`resume`), delivered to the node that holds it; it is never
  restarted from an older archive, which would silently drop confirmed
  writes. A node without that disk refuses the order. On the node, the
  resumed process continues the recorded writer (`LocalVolume.claim(...,
  resume=True)`): accepted only for the same machine at the same generation,
  after the previous process released the volume and recorded a clean stop;
  a writer that ended without `stop()` on the same boot is not resumed.
- A placement lost without sealing (a crashed, powered-off or partitioned
  node, or one that does not answer the seal within `seal_seconds`) cannot be
  proven stopped. Without a fencing provider and a reliable policy, `exclude`
  raises, the transfer stays in `fencing` and the computer stays closed. Its
  node keeps its unsealed disk.
- With `RemoteComputers(..., fencing=provider, fencing_policy=policy)` the
  move follows the exclusion contract of `openagent_core.computer_fencing`
  (see "Excluding a lost placement" below). The proof is verified before the
  volume record retires the lost writer: it raises the generation floor and
  records the transfer as `fenced` with the proof's digest. The computer
  resumes from its last seal; the lost writer's later writes are abandoned,
  which is why `last-seal` requires an operator's acceptance in the proof.
  Remote placements keep only their own disks, so their policy must be
  `last-seal`. Releasing the lost node (`dispatcher.stop`) is best effort and
  bounded in time.

#### Withdrawing an open channel's authorization

A placement is accepted once, at its hello. If the dispatcher also
implements `async authorized(order) -> bool`, `RemoteComputers` asks it every
`authorize_seconds` (default 5, at most the lease) for each open channel.
`False` closes the channel at once, recorded as `deauthorized`. No positive
answer for a whole `lease_seconds` (the host's registry unreachable, for
example) closes it too, as `authorization_lapsed`. The placement then ends
without sealing. The next use reopens it only through a new order the host
accepts.

`remote_computers.CHANNEL_AUTHORIZATION_CONTRACT` (1 since this contract)
tells a host that the installed runtime enforces it; a runtime without the
constant ignores `authorized`, and the host must not present open channels as
revocable.

This ends a permission; it does not prove the node stopped. Moving the
computer still requires its seal or an exclusion proof.

#### Controller state in a database and one active controller

By default a controller keeps its volume records and archives in
`SealedVolumes` on its own disk (`controller_store.FileVolumeStore`, the
same layout as before) and the broker uses the SQLAlchemy engine the host
gives it. Losing that host loses the controller. `openagent_core.controller_store`
lets a host keep the state in a database it already runs (SQLite or
PostgreSQL), so that another controller process can take over:

```python
engine = sa.create_engine(url)                  # the host's database; one schema per controller scope
controller_store.initialize(engine, scope)       # binds this schema to one scope, or refuses
authority = ControllerAuthority(engine, scope, holder_name(), ttl=15, margin=3)
volumes = SealedVolumes(SqlVolumeStore(engine, authority))      # archives in the same database
machines = RemoteComputers(home, dispatcher, ssl=context, volumes=volumes, authority=authority)
broker_engine = create_async_engine(url)
broker = TaskComputerBroker(broker_engine, policy, machines, machines)
await broker.initialize()                       # DDL, standby included
authority.fence(broker_engine)                  # every broker transaction under the lease
await machines.start()                          # renews or takes the lease every (ttl - margin) / 3
```

- **One active controller.** The lease is one row per scope. Taking over an
  expired lease increments its token; the token never decreases. The
  database's clock decides expiry. A controller treats itself as inactive
  `ttl - margin` after its last successful renewal began, by its own
  monotonic clock, so it stops before anyone can take over.
- **Stale actions are refused where they are written.** Every write of the
  volume records, of the archives and of the fenced broker engine checks, in
  the same transaction, that the lease row still names this holder and
  token and has not expired. On PostgreSQL that check takes a share lock on
  the lease row, so a takeover waits for writes under way. A paused or
  partitioned controller that comes back gets `StaleAuthority`
  (`stale_authority`) whatever it believes. The database's transactions are
  the only consensus.
- **While inactive**, `RemoteComputers` refuses hellos
  (`not_active_controller`) and new placements, and closes the channels it
  held (`controller_inactive`). It notices at its watcher's next tick or
  renewal.
- **Decisions, endpoint and data are separate.** The records say who writes
  and which archive a computer continues from. The lease row carries the
  active controller's endpoint (`ControllerAuthority.current()`). The
  archives are data: `SqlVolumeStore(..., archives=...)` may put them in
  another archive store. A takeover that has the records but not the
  archive they name refuses to start the computer (`volume_unavailable`)
  instead of starting it empty. A placement still writing on its node (not
  sealed) continues there after a takeover, at the same generation, only
  once the previous controller's connection to that node has ended. A node
  serves one placement to one connection at a time.
- **One scope per database.** Records, archives and the broker's tables
  carry no scope of their own. `initialize(engine, scope)` binds the database
  (schema) to one scope on first use and raises `ScopeMismatch`
  (`controller_scope_mismatch`) for any other, before anything is read or
  written. An authority of another scope never becomes active there. Give
  each controller scope its own schema.
- **Migration.** `migrate_volumes(FileVolumeStore(old), SqlVolumeStore(...))`
  and `migrate_tables(old_engine, new_engine, tables)` copy an existing
  controller's state once and never change the source. Run them as the
  active controller.
  - Both stop with `MigrationConflict` (and its `details`) before writing
    anything more when they find:
    - an unreadable record;
    - an archive whose bytes do not match its name;
    - a record or table the target already holds differently;
    - a source changed since its copy.
  - A marker keeps each source's digest. A retry recognizes a completed copy
    (`already_complete`), including one that stopped between its last row
    and its marker.
  - Tables are streamed in batches (`batch`, default 500), so memory stays
    bounded.
- `controller_store.CONTROLLER_STORE_CONTRACT` (1 since this contract) tells a
  host the installed runtime has it. A host that configured a store must not
  fall back to local state with an older runtime.

What it does not provide:

- replication of the database itself;
- availability of archives beyond the store that holds them.

#### Recipient fencing: the node refuses a superseded controller

A controller's own checks cannot stop a command it already decided to send:
paused after its last check and resumed after a takeover, it would still
deliver it. The node therefore enforces the controller's lease token itself
(`remote_computers.RECIPIENT_FENCING_CONTRACT`, 1 since this contract):

- **Token in the order.** A controller with an authority puts its lease
  token in every order (`PlacementOrder.controller_token`) and in every
  request it sends on the placement's channel (`fence`). `to_wire()` omits
  the field when there is no token, so orders of a controller without an
  authority stay readable by earlier nodes; `from_wire()` ignores fields of
  later releases.
- **Persisted on the node once its controller is proven.** `serve_placement`
  refuses a token below the recorded one before connecting. It records a
  higher one in the placement's `RecipientFence` (an exclusive file lock;
  written, synced and renamed) only after the verified channel to that
  controller opened and the controller welcomed the placement, and before
  the node serves anything. An unreachable controller or a certificate the
  node does not trust leaves the recorded token, and so the earlier
  controller, as it was. Its hello carries the token it is about to record
  (`recipient_fencing`, `fence`). A controller with an authority refuses a
  node that does not confirm its token (`recipient_fencing_unsupported`,
  `fence_unconfirmed`), and the placement is not used.
- **The takeover boundary** is that record. From then on, an order or a
  request with a lower token, or without a token, is refused before the host
  sees it (`stale_controller`, `controller_token_required`). Each request is
  handed to the host under a shared lock on the same record, so it is either
  admitted before the boundary or refused after it. The earlier connection
  is ended (`superseded`). The later placement takes the disk only once that
  connection's host has stopped, waiting at most `TAKEOVER_WAIT_SECONDS`.
  The machine, its disk and its generation stay the same.
- **Commands in flight.** A request admitted before the boundary may still
  complete. Its result is unknown to the next controller, never assumed:
  - each call of a durable tool call carries an `idempotency_key` derived
    from the run, the runtime's call id
    (`runtime.current_tool_call_id()`), the placement and the tool;
  - the node's capability host runs a mutation at most once per key and
    returns the recorded result to a repeated request;
  - `GuestTransport.outcome()` (guest request `outcome`) reports what the
    node knows: `absent`, `executing`, `done` with its result, or
    `indeterminate` (it may have run). Nothing is executed again
    automatically.
  - Every answer names the ledger (`ledger`) and `retained_since`, the time
    from which it holds every completed record (24 hours by default).
    `absent` proves a call was never admitted only if it was sent to the
    same ledger after `retained_since`. A call sent earlier, to a replaced
    ledger, or one the host does not record (no key, not mutating) stays
    unknown.
- **Restart of a node.** The record survives it. A replayed order of an
  earlier controller is refused, and the current controller resumes the
  same placement. A node process that died without stopping its placement
  still keeps the placement closed: its processes cannot be proven stopped.
- **Mixed versions:**

  | Controller | Node | Result |
  | --- | --- | --- |
  | without an authority (standalone) | any | as before, no token |
  | with an authority | without the contract | the order is not served |
  | without a token | already fenced | refused, no downgrade |

  A node without the outcome request answers `invalid_request`, and the
  outcome stays unknown.

This is at-most-once delivery of a keyed mutation per node ledger, plus
refusal of superseded controllers. It is not exactly-once in general:

- a command admitted before the boundary can finish after it;
- a mutation without a key, or of a tool the host does not treat as
  mutating, has no ledger entry;
- effects outside the machine (a network request a command made) are not
  undone or deduplicated.

Regressions:

- `tests/public/test_recipient_fencing.py`: the record, wire compatibility,
  a delivered stale request refused with no effect, tokenless and stale
  orders, at most once per key and the outcome. The mixed-version test checks
  both the controller's rejection and the refusal received by the old node.
- `tests/public/test_controller_failover.py`, second case: a command held
  before delivery has no effect after a takeover; a command in flight while
  its controller is lost is read back as `indeterminate` or `done` and never
  run again; a node restart keeps the token.

Regressions:

- `tests/public/test_controller_store.py`: lease, token, concurrent
  acquisition, stale writes, missing archive, migration and broker fence, on
  SQLite and, with `OPENAGENT_TEST_POSTGRES_URL`, on PostgreSQL;
- `tests/public/test_controller_failover.py`: separate coordinator processes
  and node processes on PostgreSQL. The host is lost, a paused controller
  returns, two coordinators start concurrently. The effect runs once, the
  same placement continues, and stale writes are refused. Everything runs on
  one machine, so this is not a proof of high availability.

A dispatcher whose `start` fails (the host's registry refused the order or
did not answer) makes the placement unavailable: `CapabilityUnavailable`
with the dispatcher's error as its cause.

#### Releasing idle computers

`RemoteComputers(..., idle_seconds=N)` releases a node that serves a computer
nobody uses, without restarting anything
(`remote_computers.IDLE_SEAL_CONTRACT`, 1 since this contract). A placement
is a candidate once its channel had no request for `N` seconds (1 to 86400)
and nothing is pending on it. The broker's trusted
`TaskComputerBroker.release_idle(key, idle_seconds=N)` then decides:

- nothing happens while a turn holds the computer (`tools` and the run
  binding count turns), or when it was attached or released less than `N`
  seconds ago;
- otherwise the admission is fenced first (`suspending`, a new epoch, so no
  call is admitted meanwhile), and the provider's `suspend_at` asks the node
  for `{"type": "seal", "if_idle": true}`;
- the node seals only if its capability host reports nothing running
  (`CapabilityHost.activity()`): no admitted call, so no effect under way,
  and no work a provider keeps on purpose. The shell provider reports its
  running background shells. A provider whose report fails counts as busy;
- a busy node answers `{"busy": true}` and keeps serving; the computer goes
  back online at the same generation and the idle clock starts again;
- a sealed node ends its placement (every process of its host stops with it)
  and the host's dispatcher is told to `stop` it. The archive becomes
  canonical through `SealedVolumes.suspend`: the generation is closed but the
  placement is not retired. The computer is `suspended`.

The idle decision is atomic at both ends. The broker fences the admission
before asking the node: a turn that starts meanwhile waits for the release
and then wakes the computer, so its effect runs once. The node decides in the
loop that reads requests: it seals only if no request it handed to its host
is still unanswered and the host reports nothing running, and it reads no
further request once sealed.

A disk larger than the archive transport (`MAX_ARCHIVE`, measured from file
metadata, nothing read) is not carried: the node ends the placement and keeps
its disk ("parked"). The writer stays recorded, `verify` says its data are
only on that node, and the computer resumes there, exclusively, at the same
generation. `archive_directory` refuses such a disk before reading it and
never holds more than the limit in memory (`ArchiveTooLarge`). The release
history kept for the host is bounded.

The next attach (a person's message, a timer's run) starts the same computer
from that archive at a higher generation, on the node the host chooses, with
the same bytes. A move of a suspended computer is proven by its last seal and
retires the placement then. A node without the contract never receives the
conditional seal, so its placements are never released as idle. Without
`idle_seconds` nothing changes.

Processes a tool detached on its own (outside a provider's declared
background work) are not seen as kept work and end with the placement.

A turn may last longer than one lease. A provider with `renew(allocation,
machine_id, generation)` (here: the same placement still connected at that
generation) renews the lease a turn holds, keeping its epoch, and an attach
after the lease expired renews a live placement at a new epoch instead of
refusing it. A lost placement is not renewed.

`tests/public/test_remote_computers_idle.py`: two node processes over TLS. A
background shell keeps the computer running past the threshold; once it
ended, the node seals and its placement ends; the next turn reads the same
files, including the one the background shell wrote, at a higher generation.
A turn held longer than its lease and the threshold keeps its computer.

#### Carrying a disk larger than the archive limit

A parked computer (its disk over `MAX_ARCHIVE`) can leave its node
(`remote_computers.ARCHIVE_STREAM_CONTRACT`, 1 since this contract). When a
transfer moves it (a drain, a departure), `exclude` asks its node to resume
it on its own disk, then seals with `{"type": "seal", "stream": true}`:

- the node writes the deterministic archive to a file (any size), announces
  its digest and size, and serves it in pieces of `STREAM_CHUNK` (1 MiB);
- the controller appends each piece to its store at its exact offset
  (`FileVolumeStore.append_archive`, synced), commits it only once the digest
  is the announced one (`commit_archive`), then records it canonical
  (`SealedVolumes.seal_streamed`) and retires the placement;
- an interruption before the commit leaves the computer on its node, parked
  as before, with what arrived kept: the same disk gives the same archive,
  so the next attempt continues from that offset;
- the next placement receives the archive in pieces after its welcome into a
  staging directory of that attempt only, checks the announced size, the
  bytes received, the free space and the digest, extracts it there entry by
  entry, and moves it onto the placement's empty disk only after its own
  fence; an interrupted or damaged restore leaves the disk untouched;
- the controller checks its store's free space before pulling, requires each
  piece to have the exact expected length, and drops a partial archive of
  this computer that another digest replaced.

Memory holds one piece at a time (a 25.3 MB disk moved with a traced peak
under 16 MiB). Only a node that announces the contract is asked to stream, a
store without `append_archive` (the database archive store) keeps the earlier
behaviour and its computers stay parked, and a lost node that never parked
its computer is not asked to resume it: it goes to the exclusion path. Each
request of the transfer is bounded by `seal_seconds`.

`test_remote_computers_idle.py`: a 25.3 MB random file parked on node A, a
transfer cut at the third piece (nothing moves, two pieces kept), then
resumed at that offset and completed; on node B the file's full SHA-256 is
the same and a new write lands there.

**Without waiting for a turn.** A host whose machine leaves does not have to
wait for the agent's next turn. `TaskComputerBroker.suspended()` (trusted)
lists the suspended computers with the machine and generation they last ran
at; `TaskComputerBroker.evacuate(key, transfer_id, target=None)` (trusted,
like `release_idle`) carries one of them away through the same durable
transition as `transfer`: the admission fenced, the provider's proof that the
previous placement is excluded (for a parked disk: resumed on its node and
sealed into the store in pieces, as above), then the next machine recorded.
The computer is `offline` afterwards and its next turn starts it on the new
machine from the store. Only a `suspended` computer is evacuated, never while
a turn uses it or an idle release runs; a turn arriving meanwhile waits for
it, and `transfer` waits too. Repeat the same ID after an interruption (a cut
before the commit leaves the disk on its node and resumes at its offset); a
turn whose relocation names the same ID resumes the same transfer. Test:
`test_the_host_evacuates_a_parked_disk_without_a_turn`,
`test_an_evacuation_cut_before_its_commit_resumes_under_the_same_id`.

#### Verifying that a computer can be recovered

`SealedVolumes.verify(allocation)` answers, from the controller's store
alone (`remote_computers.RECOVERABILITY_CONTRACT`, 1 since this contract),
whether the computer can start now on any node: it reads the canonical
archive the record names, checks its digest and that it opens. Its `state`
is `verified`, `missing` (not in the store, or the store cannot be reached
now), `corrupt`, `unreadable` or `no_seal`; `recoverable` is true only for a
verified archive with no live writer. With a live writer the seal is still
verified but `writesSinceSealOnNode` says newer writes exist only on that
node. Nothing changes and no node is asked.

What this means after the sudden loss of a node:

- a computer released while idle (or moved) has its last seal canonical and
  no writer: it starts from those bytes elsewhere at its next use, and
  nothing confirmed is lost; the lost node's placement generation is closed
  and its orders are refused if it comes back;
- a computer that was writing on the lost node has its writes since the last
  seal only on that node's disk: without an exclusion proof
  (`computer_fencing`) it stays closed and waits for that node; with one, it
  resumes from the last seal and those writes are given up by name;
- a missing, corrupt or unreadable archive never starts an empty computer:
  `begin` refuses it (`volume_unavailable`, `corrupt`) and the run fails as
  `computer_unavailable`.

#### Excluding a lost placement

`openagent_core.computer_fencing` is the public contract a host uses to prove
that a lost writer is excluded before its computer moves. OpenAgent never
infers exclusion.

- **`FencingPolicy(requires, continuity, window_seconds)`.** The host declares
  one policy per topology:
  - `requires` lists the dimensions to prove (`storage`, `network`,
    `credentials`, `power`); `requires=None` means the topology has no
    reliable fencing and is never promoted;
  - `continuity` is `shared-volume` (the same volume is reattached) or
    `last-seal`.
- **`FenceChallenge`.** OpenAgent issues it, bound to the allocation, the
  transfer, the lost machine and generation, the storage epoch and a fresh
  nonce. `SealedVolumes` keeps it with the transfer, so retries present the
  same challenge.
- **`FencingProvider.fence(challenge)`.** The host acts through its own
  authorities and returns an `ExclusionProof`. Each `FenceEvidence` names its
  dimension, its mechanism, when it was observed and the digest of what it
  retained.
- **`verify_exclusion`.** It refuses, with a stable code:
  - a proof that does not answer that exact challenge (`unbound`);
  - an expired challenge (`expired`) or evidence observed outside the window
    (`stale`);
  - a missing dimension (`incomplete`);
  - any observation that is true of a healthy partitioned writer too: a
    bound volume or claim, a timeout, a missed heartbeat, an expired lease, a
    lost connection (`not_exclusion`);
  - a `last-seal` proof without an operator named in `accepted_loss_by`
    (`loss_unaccepted`).

A refused proof leaves the transfer in `fencing` and the computer closed;
the host may answer again within the same challenge.

`tests/public/test_computer_fencing.py` covers every refusal and runs two
node processes behind a controlled local fencing backend: a TCP proxy per
node that the backend closes (network) and a revocation list the host's
`authenticate` honours (credentials). A node is partitioned with SIGSTOP
while it holds unsealed writes. The move is proven; the computer resumes on
the other node from its last seal; the partitioned node, running again,
reaches the computer through no managed path (proxy closed, credentials
revoked, order retired); its old lease grants no tool. Stale, unbound and
timeout-only proofs keep the computer closed, and so does a topology
without fencing. The backend is simulated: this is not storage fencing on
real hardware.

A dispatcher may also implement `authenticate(order, attestation)`: the
node presents in its hello whatever its host gave it with the order (for
example a document the host's node registry signed for the node that took
the order), and a connection is accepted only when the host recognises it.
A connection that fails it is refused as `unattested`.

The connection is TLS (the host builds both contexts from its own trust
chain). The controller's context must require the node's certificate
(`CERT_REQUIRED`); the node's context must verify the controller's
certificate and name and carry the node's certificate:
`serve_placement(order, home, build_host, ssl=node_context)`. A node outside
the chain, a node that does not trust the controller and a plain-TCP node are
refused before any order logic (`tls_refused` on the node). A dispatcher's
`authenticate(order, attestation, peer=None)` receives the node's DER
certificate when it accepts `peer`, so the host can bind its attestation to
the TLS identity. Plain TCP needs `plaintext=True` on both sides and a
loopback address; it is a laboratory option, never the ordinary
configuration. The reference transport carries an archive in one frame (24
MiB). It is not fencing of a node that keeps running unobserved, egress
closure or live migration.

`tests/public/test_remote_computers.py` runs two node daemons as separate
processes with their own homes on loopback TCP: agent turns through the
runtime and the broker write a file and run a command on node A, a drain
moves the computer to node B, which reads the same file and sees the
command's effect once, a repeated drain changes nothing, node A replaying its
old order is refused, an ordinary run with the broker's run binding writes on
the node's disk, every connection is mutual TLS from a test authority and
nodes outside it are refused, a controller that restarts resumes the placement on
the node holding its disk and reads the same file, a node killed without
sealing keeps the computer closed, and `qualify_failover` reports a lost
node as `withheld`. These are
processes on one host, not two physical hosts.

### The guest protocol

`openagent_capability_host.stdio.serve(host, reader, writer)` answers one
JSON request per line: `catalog`, `call` (with `principal`, and the optional
`ceiling` and `control_epoch` the broker admitted), `read_resource`,
`activity` (what `CapabilityHost.activity()` reports: active calls and work
providers keep running) and `cancel` with the `target` request ID. Each answer carries `ok` and either
`result` or the host's `error` with its `code`. Requests run concurrently,
and closing the input cancels all of them. The controller's guest channel
sends `cancel` when a caller stops waiting, for example after revocation, and
when no answer arrives within 120 seconds,
and raises `GuestRejected` with the guest's error code. A Lima base can use
the same server as its `oa-computer-stdio` launcher. A launcher that ignores
`cancel` keeps running the request, as before.

### Compatibility of the ownership candidate

An embedding host can test
`getattr(computer_tasks, "COMPUTER_OWNERSHIP_API_VERSION", 0) >= 1` before
naming an owner, granting access or moving a computer.

- **Existing callers.** A task without an owner derives the same allocation
  key, lease and `computer-<allocation>-<epoch>` partition as before. No
  additional query runs for it. The viewer routes return and accept the same
  fields.
- **Existing records.** `oa_computer_task` is unchanged and rows are not
  rewritten. `initialize()` adds `oa_computer_access`,
  `oa_computer_transfer` and `oa_computer_control`. An existing personal
  computer can be shared in place: name its recorded owner in the task and
  grant access. Its key does not change, so the provider keeps the same
  machine and disk. Making such a computer the agent's own, under an agent
  owner, changes the key and needs a provider-assisted move that this
  candidate does not include.
- **New authorizer actions.** `computer.read`, `computer.transfer`,
  `computer.access.grant`, `computer.access.revoke` and
  `computer.access.read`. The owner of a computer is asked `computer.use`
  exactly as before. A host that never names an owner, grants access or
  moves a computer is not asked about the new actions. An authorizer that
  approves unknown actions should deny the access actions for ordinary
  principals before a host exposes these methods.
- **Transports.** A transport may receive `admission` in the scope of a call
  and may implement `stream`. Both are optional. A device edge that ignores
  `admission` still gets only calls the broker admitted.
- **Capability host.** `CapabilityHost.call` accepts optional `ceiling` and
  `control_epoch`. Without them it behaves as before. A device shim must
  forward both for the device itself to refuse.
  `openagent_capability_host.stdio` forwards both; the standalone product's
  host-tools shim does not forward them yet.
- **Guest channel.** A rejected guest operation raises `GuestRejected`, a
  `CapabilityUnavailable` with the same message as before and the guest's
  `code`. A cancelled request sends a `cancel` frame.
- **Mixed versions.** A worker running an earlier release never derives a
  delegated lease, rejects a delegated partition and refuses a computer in
  the `transferring` state. It does not arbitrate changes.
- **Tenants.** An owner, a grantee and every row must match the caller's
  tenant. There is no cross-tenant grant.

Not included: a session listing of who is currently connected, re-keying an
existing computer to a new owner and capacity transfer between pools. After
the authority database is restored to an earlier point, a host calls
`reopen_after_restore` and applies lost revocations again. Only a provider
whose storage keeps its own record, such as `VolumeFencedProvider`, also
keeps a superseded writer out by itself.
The `exclusion_epoch` column is present from the first published ownership
release. Pre-release development fixtures from before beta 187 require
regeneration.

`tests/public/test_computer_ownership.py` covers the broker on SQLite and,
with `OPENAGENT_TEST_POSTGRES_URL`, on PostgreSQL.
`tests/public/test_gateway_shared_computer.py` drives two gateway workers, a
runtime with its SQLite ledger, running turns and the viewer routes. Both use
fixture machines. `tests/public/test_computer_shared_devices.py` serves the
shared computer from a real capability host with the filesystem and shell
providers and, when `OPENAGENT_TEST_CHROME_SIDECAR` and
`OPENAGENT_CHROME_BINARY` are set, a dedicated Chrome sidecar. No native
desktop capture, virtual machine guest or media encoder has been exercised
with this candidate.

### Lima virtual machines

`openagent_core.lima_computers.LimaComputerProvider` is an opt-in reference
adapter for an operator-owned hypervisor. It clones a stopped Lima base for
each allocation. A private Lima home holds the guest disks, reservations,
host-key pins, generation counters and review artifacts. Point an API worker
at the provider on the machine that owns that storage. Multiple independent
Lima homes represent separate providers. The adapter requires POSIX file locks,
Lima, OpenSSH and PyYAML on the controller. Lima uses QEMU on Linux and can use
Virtualization.framework on macOS. Prepare a sealed image on the intended
hypervisor and architecture. A VZ base image and qualification on macOS do
not establish KVM availability, network policy or performance on a particular
Linux cloud host. [Lima QEMU driver](https://lima-vm.io/docs/config/vmtype/qemu/)

#### Pool capacity and suspension

One computer allocation belongs to a principal, agent, project and task. A
host can choose a stable task for a personal workspace, or separate task IDs
for independent project checkouts. The immutable base is selected by the host.
All workers serving one pool must use the same durable capacity database,
pool name, limits and hypervisor inventory. Include retained disks and existing
guests in the operator's capacity planning when enabling a pool on a used host.
Pre-existing unmetered guests stay outside the budget until the operator
reconciles their assignments. The database is authoritative for admissions;
the hypervisor remains authoritative for observed configuration and power state.

```python
from openagent_core.computer_capacity import ComputerPoolLimits, SqlComputerCapacity

gib = 1024**3
capacity = SqlComputerCapacity(
    engine, "private-guests",
    ComputerPoolLimits(machines=8, machines_per_owner=2, running=4,
                       running_per_owner=1, cpus=4, memory_bytes=4*gib,
                       disk_bytes=32*gib),
)
provider = LimaComputerProvider(private_home, bases, capacity=capacity)
broker = TaskComputerBroker(engine, authorizer, provider, provider,
                            required_capacity=capacity, delegations=grants)
provider.bind(broker)
await broker.initialize()
```

The pool row serializes reservations across controllers in PostgreSQL or
SQLite. Pool and principal counters change in the same transaction as the
reservation. Admission reads a fixed number of rows as retained history grows.
The limits cover the number of retained machines, virtual disk bytes,
active guests, vCPUs and configured RAM. Counts also have per-principal limits.
The host can inspect aggregates with `await capacity.usage()`. The operator
sets the budget to fit the host and any capacity reserved for other services.
Lima reads each approved base's resource configuration from the hypervisor,
checks the clone independently and reserves compute before starting it.
A configured `required_capacity` refuses a provider without the matching
capacity controller and resource inventory. Hosts that omit the option can
still use existing unmetered providers.

After attachment, `await broker.suspend(context, task, lease)` requires
`computer.suspend` for the exact allocation and `computer.base.read` for the
approved base. It fences the current lease in SQL before stopping the guest.
The task stays unavailable while a stop is unfinished. A restart or missed
response can redeliver the same suspend request. A restarted controller can
also call `broker.suspend(context, task)` to reconcile a suspension already
recorded in SQL. An online machine still requires its exact lease. Capacity becomes available
for another guest once the physical stop has been observed. Disk quota remains
charged through suspension and revocation. Explicitly attaching again wakes
the same disk and browser profile with a new generation. Previously issued
tool and viewer handles expire. Redelivery of an older suspend cannot stop
a newer admitted generation.

A lost clone or start response retains its reservation. Retrying the same
allocation reconciles the enrolled machine. Retrying a revocation completes
an interrupted stop. Operators should reconcile outstanding reservations
against the original hypervisor after failures. Heartbeat expiry by itself
does not demonstrate that CPUs, memory or disk have been released. There
is no automatic deletion of guest volumes or redistribution across hosts.

Register approved `(project, base_version)` pairs with a sealed base instance
and its full Git commit hash. Set up a nonprivileged `oawork` account, a Git
working tree at `/srv/workspace`, `sudo`, `nft`, and a root-owned
`/usr/local/bin/oa-computer-stdio` launcher in the base image. The launcher
must enter that workspace, select the guest's authorized desktop, and speak
the existing host-tools NDJSON protocol. Install the capabilities and private
desktop/browser profiles in the guest. The operator configures guest consent
when authorizing the base and tool inventory. A client message cannot select
a base VM path, command, SSH identity or shell on the controller.

```python
provider = LimaComputerProvider(private_lima_home, approved_bases)
broker = TaskComputerBroker(engine, authorizer, provider, provider, delegations=grants)
provider.bind(broker)
await broker.initialize()
```

Each clone uses Lima plain mode, private disks, a distinct pinned Ed25519 SSH
host key, no host filesystem mounts and no SSH agent forwarding. The provisioner
keeps its client credential on the controller. Guest tools run as `oawork`.
Firewall admission limits outbound traffic from that account to guest loopback
and an optional explicit proxy endpoint supplied as an IP and port through
`egress_proxy`. Configure the corresponding browser or application proxy in
the base. Use a dedicated hypervisor network for infrastructure-level filtering.

A heartbeat verifies the host key and the guest boot ID. Reattachment after
shutdown advances the persistent generation while preserving the task disk.
A timely heartbeat keeps the current registration. When the lease has already
expired, the broker atomically fences that registration. Providers may implement
`reconnect(allocation, machine_id, stale_generation)` to reconstruct the exact
device connection. Lima restarts the same VM if its expired boot is still
running. Concurrent reattachments converge on one new boot. Providers that
receive registrations from a device wait for a fresh attested generation.
Each control channel checks the guest boot ID as it connects. All RPCs for the
allocation and lease epoch use that pinned, multiplexed channel, including
concurrent foreground and background requests. The host-tools broker holds
one connection for the lifetime of the active browser and shell handles.
The controller derives the browser account, network and profile scope from
the authenticated owner, tenant and assignment. Reattachment opens the
same private browser profile on disk. A new browser process may allocate
new tab IDs. Discover its tabs again after reattachment.

For a personal computer, the host uses a stable project/task pair for each
verified owner and immutable base version. The same owner can resume it in a
later conversation. A different task ID gets a separate writable disk even
for that owner. Two tasks can read the same sealed base. Bringing work back to
a shared project requires an authorized review of its checkpoint.

Route calls for an active allocation to its owning controller. A host-local
lock rejects a second controller while the first still has a live channel.
Connections retire after a lease duration without traffic. Call
`await provider.close()` when the controller exits to release its transports.
`revoke` first closes durable broker admission,
then shuts down the matching VM to stop active guest processes. Redelivery
completes an interrupted shutdown. An effect admitted before revocation may
already have reached the task disk. Saved data survives shutdown.

Within a mounted turn, `broker.checkpoint(context, lease, request_id)` stores
a bounded binary Git patch, the selected Git tree, original commit, assignment,
generation, epoch and SHA-256 receipt. The same request ID returns the same
checkpoint across restarts. A new checkpoint reads the current working tree,
including untracked additions and tracked deletions, through a temporary Git
index. `broker.read_checkpoint(context, task, request_id)` checks the host's
`computer.review` and base-version permissions before returning the saved
receipt and patch. Checkpoint creation needs `computer.checkpoint`. Applying a
reviewed patch to a project remains an explicit host operation. Recheck the
current project revision and permissions when integrating. The acceptance
suite validates that two overlapping changes each apply against the approved
base and that Git rejects the second patch against the first result. It
verifies the selected tree stays unchanged on conflict.

For provider qualification, point `OPENAGENT_TEST_LIMA_HOME` at a private Lima
home and set `OPENAGENT_TEST_LIMA_BASE` and `OPENAGENT_TEST_LIMA_COMMIT`.
The test project must contain one committed `seed.txt` with contents
`sealed\n`. Provide a focused test terminal that writes its input lines to
`viewer-input.txt`. To exercise Chromium, set
`OPENAGENT_TEST_LIMA_BROWSER_PAGE` to a controlled guest-reachable fixture
that sets a persistent `workspace` cookie from `?owner=` and displays
`Session workspace=<value>`. Run `pytest tests/public/test_lima_task_computers.py`
on the target hypervisor. The additional capacity qualification takes
`OPENAGENT_TEST_LIMA_CAPACITY=cpus,memory_bytes,disk_bytes` for the sealed
base, with Chromium available inside the guest. It serves a synthetic page
on guest loopback, verifies separate persistent files and cookies, measures
the guest's CPU/RAM/block devices and exercises transfer of a single active
slot between two principals. The suite powers down its private test allocations.

Release cohort: `1.1.0b48`. The public contract suite passed 720 tests and
97 subtests (two optional tests skipped). Package publication, host deployment
and real-device acceptance are recorded separately.

Hosts can pass explicit `unavailable_errors` classes to `ToolInventoryContext`
for optional transport failures. Those errors produce unavailable inventory;
other capabilities remain usable. Cancellation and arbitrary failures are not
swallowed, and Core imports no host transport or identity implementation.

## Direct desktop interaction

`openagent_core.computer_interaction.ComputerInteraction(runtime)` is an
optional, transport-independent service for an authenticated human desktop
viewer. The host binds a fresh `ExecutionContext` to the current user, agent
and session for every request. The service does not submit an agent run.
Use the same catalog registrations and authorization that already back the
underlying desktop tool.

- `await service.targets(context, source_id=None)` checks session read
  authorization and returns an array of `{tool_ref, label, live_media}` objects.
  Browser tabs and model-only tools are excluded.
- `await service.interact(context, body, source_id=None)` checks current
  session execution authorization and invokes exactly one current target.
  `body` contains `tool_ref`, `action` and the action's required `coordinate`
  or `text`. Successful calls return the normal tool result. Screenshot
  capture, pointer input, keyboard input and scrolling are supported.
- A configured `source_id` scopes both methods to one exact catalog
  registration identity. Pass it from host code, never from a viewer request.
  Hosts can select a private execution environment without authorizing
  registered personal devices, even if their tools have identical schemas.

A ToolRef identifies a capability but never authorizes it. Replacement,
revocation, and authorization changes invalidate access. The host still owns
agent and session admission, device consent, network transport, and policy for
a desktop whose contents may span multiple sessions. A host exposing these
methods over HTTP should return `Cache-Control: no-store`, keep screenshot
results out of logs, and avoid automatically retrying input after failures.
Live media metadata is descriptive. A host with a compatible media transport
must separately authorize and bind the exact stream.

### Authenticated task viewer over HTTP

Install `openagent-gateway` and pass a `ComputerViewerGateway` when constructing
the application. The existing gateway identity resolver receives the request,
action (`computer.viewer.targets` or `computer.viewer.interact`), `None` for
the run ID and the requested session ID. It must yield the current human's
verified context for that session. The task resolver translates an opaque
product alias into an authorized `ComputerTask`. Return `None` or raise
`LookupError` for an unavailable assignment. The broker checks the
authenticated owner, project/base permissions and current lease. Direct
screenshot capture requires `computer.viewer.capture`. Keyboard and pointer
input require `computer.viewer.input`. The broker rechecks these host grants
before dispatch and before publishing the result. The host
provisions and attaches the task before the viewer opens it.

```python
from openagent_gateway import ComputerViewerGateway, create_app

async def resolve_task(request, context, computer_id):
    return await projects.authorized_computer_task(context, computer_id)

app = create_app(runtime, resolve_context, computer_viewer=ComputerViewerGateway(broker, resolve_task))
```

For `/api/v1/sessions/{session_id}/computers/{computer_id}`:

| Request | Response |
| --- | --- |
| `GET /targets` | JSON with positive integer `epoch` and `generation`, plus `targets` entries containing `target_id`, `label` and optional live-media metadata in `live_media`. A [delegated viewer](#viewer-handles-of-delegated-principals) also receives `access`. |
| `POST /interact` | Send the returned `epoch`, `generation`, `target_id` and `action`, and `access` when it was returned. Include `coordinate` or `text` when required by the action. Returns the MCP result, including image content for `get_screenshot`. |
| `POST /release` | Send the returned `epoch`, `generation` and `access`. Ends the caller's own [hold on the computer](#one-participant-changing-the-computer-at-a-time) and returns `released`, which is false when it held none. |

A client can reuse a target across HTTP requests and gateway workers that
share broker state and route transport to the owning controller. Each
request resolves a fresh ToolRef against the same device, registration, tool
catalog and verified session. A changed epoch or generation yields 409. An
unavailable or replaced target yields 404, denied authorization yields 403 and
invalid input yields 400. Refresh the target list after a 409. Screenshots and
input responses use `Cache-Control: no-store`. An ambiguous input outcome
requires checking the desktop before issuing another input. The routes do
not start or renew a machine. The optional `prefix` argument selects a
different session-route prefix, and omitting `computer_viewer` leaves the
routes unregistered.

### Scoped HTTP MCP credentials

For a shared HTTP tool service, register `ScopedHttpMcpSource` from `openagent_core.mcp.scoped_http` as the source and executor in the runtime capability catalog. Supply the service URL from trusted deployment configuration. Implement `McpGrantResolver.issue(context, tool)` to issue a short-lived `McpHttpGrant` for the authenticated caller, tenant, session and operation. A discovery request passes `None`. The remote service verifies the bearer and constrains discovery, tool arguments and effects to that grant.

The resolver's `valid(context, tool, binding)` checks the same authorization generation before the exchange and before publication. Each exchange uses its own authenticated MCP session, including when concurrent turns use the same endpoint. A deferred run resolves its current grant when it resumes. Tool references continue to use the runtime catalog's ordinary caller, policy and revision checks.
