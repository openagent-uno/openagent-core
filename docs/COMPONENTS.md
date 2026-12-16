# Core components and communication

Source map reviewed **2 November 2026**. This describes the current checkout's
public boundaries; package manifests and release receipts decide exact versions.
Read [agnostic architecture](AGNOSTICISM.md) before implementing an extension.

## Repository boundaries

| Repository | Owns | Does not require |
| --- | --- | --- |
| `openagent-core` | Kernel/runtime, optional reasoning engine and modules, stores, gateway and SDK | Standalone server, product identity, computer tools |
| `openagent-tools` | Independent tool protocol, tools, process execution, sidecars and connector SDK/runner | Agent loop, model, vault or standalone UI |
| `openagent` | Standalone App/CLI/server/MCP bridge and explicit composition of Core/Tools | Embedding applications or their deployment code |

These are independent versioned repositories, not interchangeable source trees.
An embedded host imports Core directly; a remote client uses the host's public
gateway. Installing the standalone product is a third, separate choice.

## Runtime composition

[openagent-instances](../packages/instances/README.md) is an optional,
independently built Core package. The host decides which requests use the
same state and which modules to mount. The pool bounds active resources and
routes claimed jobs. A shared stateless source can instead use the verified
key directly in a partitioned repository.

## Kernel and engine are different layers

The **kernel** is in `packages/runtime/src/openagent_core`: `contracts.py`,
`runtime.py`, `modules.py`, `capabilities.py` and public exports in `__init__.py`.
It owns instance lifecycle, verified execution context, authorization, durable
admission/events, mandatory session substrate, module graph, prompt composition
and capability dispatch. `RuntimeSettings` and `RuntimeServices` receive explicit
dependencies. Import and construction do not start a listener, process or model.

The optional **engine** is exposed through `openagent_core.engine`: `Agent`,
`AgentExecutor`, `MemoryDB`, `ModelDispatcher`, `MCPPool` and related adapters.
It supplies the model-driven reasoning algorithm. Hosts select engine extras,
models, resources and credentials; `AgentExecutor` connects that algorithm to
the same Runtime admission/cancellation/history path. A custom executor can use
the kernel without installing the engine. Do not copy the agent loop into a host.

## Package and directory map

| Directory / distribution | Contract and role |
| --- | --- |
| Root `pyproject.toml`, `packages/runtime/` / `openagent-core` | Dependency-free public kernel; optional `engine`, `providers`, `audio`, `retrieval`, `modules` extras |
| `packages/artifacts-sql/` / `openagent-artifacts-sql` | Optional private session output files, verified final downloads and tenant lifecycle |
| `packages/storage-sqlite/` / `openagent-storage-sqlite` | Operational run/session/event store; explicit path, lifecycle and writer ownership |
| `packages/storage-postgres/` / `openagent-storage-postgres` | Multi-worker operational run/session/event store |
| `packages/storage-mongodb/` / `openagent-storage-mongodb` | Independently selectable runtime ledger and document vault for MongoDB replica sets |
| `packages/module-*/` / `openagent-module-*` | Optional Sessions, Search, Vault, MCP, Workflows, Scheduler, Events, Delegation, Skills, Models, Budget, Attachments, Logs, PTC and Tool Discovery |
| `packages/module-full/` / `openagent-modules-full` | Dependency bundle; installation alone activates no module |
| `packages/modules/` / `openagent-modules` | Compatibility implementations/resources during the modular transition |
| `packages/gateway/` / `openagent-gateway` | Optional aiohttp transport around Runtime; host supplies authenticated context resolver |
| `sdk/python/` / `openagent-sdk` | `RunClient`, request/result/event types, uncertain-acceptance handling |
| `sdk/typescript/` / `@openagent/sdk` | Equivalent HTTP run client for JavaScript/TypeScript |
| `packages/capability-host/` / `openagent-capability-host` | Optional engine-free capability hosting, consent, admission, leases and MCP process lifecycle |
| `tests/public/`, `docs/` | Public-contract regressions and detailed contracts |

`RuntimeProfile` selects module descriptors and surfaces: `service`,
`agent_tools`, `host_api`, `workers`, `event_ingress`. Resolution validates
dependencies before activation. `Runtime.reconfigure` swaps a validated graph
generation; it does not install a wheel. Disabling a module is not data deletion.
The Sessions administration module is optional; the kernel's SessionStore is not.

## How calls cross the boundaries

```mermaid
sequenceDiagram
    participant C as Client or channel
    participant H as Authenticated host adapter
    participant R as Core Runtime
    participant E as AgentExecutor or custom executor
    participant T as Registered capability source
    participant S as Runtime store
    C->>H: Input and request identity
    H->>H: Verify actor, authority, audience and resources
    H->>R: submit(RunRequest, ExecutionContext)
    R->>S: Persist admission and idempotency identity
    R->>E: Execute admitted run
    E->>R: Invoke exact tool reference
    R->>T: Authorized invocation bound to source and generation
    T-->>R: Full result and effect status
    R->>S: Events and terminal outcome
    H->>R: wait, events(after cursor), get or exact cancel
    H-->>C: Authorized replay/result
```

Capability sources may be Python functions, external MCP, a tool host or a
verified client device. They share `CapabilityCatalog` and opaque `tool_ref`
dispatch; tool arguments cannot select another principal, source or computer.
The capability host is optional, not a mandatory hop for every Python function.

**Network policy.** The host declares where each source sends network traffic
when it registers it (`network_egress`: `"none"`, `"local"` for this host
only, or `"remote"`); discovery reports it on every `ToolDescriptor`. A
catalog created with `network_policy="local"` discovers and calls only sources
declared `"none"` or `"local"`. An undeclared source is excluded, because its
egress is unknown. A call to an excluded source raises `NetworkEgressDenied`
(`code = "network_egress_denied"`, a `CapabilityUnavailable`) before the
source runs. The error is distinct from an unreachable or slow source, so an
agent can explain that the tool is not allowed here rather than retry it. The
default policy `"open"` changes nothing for existing hosts. Only the trusted
registrant declares egress: `register` and `register_user_source` are host
composition APIs. A source cannot vouch for itself: egress written in its tool
metadata is ignored, and a source added through `install` is undeclared. The
policy governs which declared sources the engine uses. Processes that open
their own connections (a shell, a browser) and gateways outside the catalog
need their own protection from the host runtime or infrastructure.

For remote use, `openagent_gateway.create_app(runtime, resolve_context)` exposes
`/api/v1/runs`; `RunClient` submits/reads/replays/cancels through those routes.
The resolver is an async context manager supplied by trusted host code. The
request body cannot supply a principal or lease. Python and TypeScript clients
use the same wire contract. This HTTP gateway is distinct from the standalone
product's identity/network transport, which composes Runtime separately.

## Lifecycle, storage and runner ownership

Call `start`, submit authorized work, reconcile terminal events, then `close`.
Use one writer per SQLite store; do not mount the same live writer database into
independent Runtime instances. Repeating a request uses the same run and
idempotency identity; an uncertain effect is reconciled rather than duplicated.
An observer disconnect does not cancel an admitted run. Cancellation names that run.

Runtime schedules and supervises admitted agent work; optional domain workers
activate with their modules. OS/process execution is a separate CodeExecutor
contract whose reusable implementations live in Tools. Hosts provision any
sandbox and resource budget explicitly. MCP sources own their own transport
processes; the native sidecar is not the agent engine or a scheduler.

## Minimal SQLite imports

The SQLite adapter and synchronous migration/privacy checks import without the
optional engine dependencies. Async MemoryDB APIs load their dependencies only
when selected. The installed-wheel minimal-import regression exercises this
boundary with site packages disabled.

## Using the components

Follow [usage and executable examples](USAGE.md), then the detailed contracts:
[architecture](architecture.md), [modules](modules-v1.1.md),
[capability catalog](tool-catalog.md), [code execution](code-execution.md),
[management](management-inprocess.md), [session history](session-history.md).
Standalone composition is documented in the
[product component guide](https://github.com/openagent-uno/openagent/blob/main/docs/COMPONENTS.md);
tool execution is documented in the
[Tools component guide](https://github.com/openagent-uno/openagent-tools/blob/main/docs/COMPONENTS.md).

- [Optional remote capabilities, inventory and media](remote-capabilities.md)
