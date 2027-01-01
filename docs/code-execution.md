<!-- Concrete host labels in this historical record are anonymized; original bytes and hashes are retained in the protected operator audit. -->
# Host-owned code execution

`RuntimeServices.code_executor` accepts a structural implementation of the public
`openagent_core.code_execution.CodeExecutor` protocol. It defaults to `None`.
PTC refuses execution when the service is absent, the selected transport is
unsupported, or `require_sandbox` is true and the host has not attested isolation.
An unavailable executor never switches to a different machine or environment.

The consumer explicitly supplies the interpreter, environment, isolation policy
and either a Unix socket bridge or a filesystem bridge. Core retains its random
per-run token, opaque tool references, call budget, allowlist, dry-run and exact
execution/ingress context. Each tool call rechecks current authorization through
the same catalog as ordinary tool dispatch. Temporary files are removed at the
end of the call; the host owns executor lifecycle and infrastructure cleanup.

## Writing scripts (1.2.17)

A script reaches the tools with `call_tool(tool_ref, args)`. Before 1.2.17 a
model often wrote `tool_search_call_tool`, the name it knows from its function
list, and the script failed. Both names now work. If a tool returns an MCP
envelope, a script can still use `content`, `structuredContent` and the other
envelope fields, and can also read a field of the data directly, for example
`result["total"]`.

`run_python` stays off until the host enables it (`ptc.enabled`) and supplies an
isolated executor. It helps models that write reliable scripts. Small local
models did better without it. See the
[measurements](qualification/efficiency.md#code-mode).

## Implementations

`openagent-execution` in the tools repository is an independent implementation
backed by `openagent-shell`. It has no engine dependency. OpenAgent standalone
composes its explicitly selected local or Docker backend; embedding-host supplies
its already provisioned dedicated agent pod and forwards no provider or workload
credentials. A host omitting PTC does not provide or activate a code executor.

The old core shell, device, editor, web-search, dashboard, agent-manager and
federation implementations have been removed. Tool process code and native
sidecars have one active home in `openagent-tools`; dashboard and product
identity/federation services have one active home in the standalone product.

`tests/public/test_ptc_executor.py` uses real Python subprocesses and the public
catalog through both bridge transports, covering full results, context,
revocation, dry-run, budgets, environment isolation, refusal and timeout.
The filesystem bridge test uses a local fixture: it does not qualify Docker,
SSH, Kubernetes, Windows, signed installers or authenticated product UI flows.
