"""The capability transport shared by providers whose machines speak the guest protocol.

A provider keeps `self.broker` (bound access controller) and `self._machines`
(machine identity -> object with `channel`, `generation` and `alive`). Every
call is admitted by the broker against the caller's lease and sent only to
the machine running that lease's generation.
"""

from __future__ import annotations

import hashlib

from .capabilities import CapabilityUnavailable
from .contracts import canonical_json


def call_key(machine, server, tool, *, run=None, call=None):
    """The idempotency key of the durable tool call being served, or None.

    Derived from the run and the runtime's call id, so the same call presented
    again (another connection, another controller) carries the same key and a
    machine's ledger runs it at most once."""
    from .runtime import current_run_id, current_tool_call_id

    run = run if run is not None else current_run_id()
    call = call if call is not None else current_tool_call_id()
    if run is None or call is None:
        return None
    return "oa1-" + hashlib.sha256(canonical_json([run, call, machine, server, tool]).encode()).hexdigest()


class GuestTransport:
    async def _rpc(self, context, scope, body):
        if self.broker is None:
            raise CapabilityUnavailable("These computers have no bound access controller")
        lease = await self.broker.admit_target(context, scope.get("host_id"), scope.get("generation"))
        machine = self._machines.get(lease.machine_id)
        if machine is None or not machine.alive or machine.generation != lease.generation:
            raise CapabilityUnavailable("The assigned machine is not running this generation")
        if body["type"] in {"call", "read_resource", "outcome"}:
            owner = lease.owner if lease.visitor is not None and lease.owner else context.initiator
            body = {**body, "principal": owner.key}
        if body["type"] == "call" and "idempotency_key" not in body:
            # Named by the placement (stable across controllers) and the durable call.
            key = call_key(f"{lease.machine_id}/{lease.generation}", body["server"], body["tool"])
            if key is not None:
                body["idempotency_key"] = key
        fence = getattr(machine, "fence", None)
        if fence is not None:
            # The controller's lease token: the node refuses it once a later
            # controller's token was confirmed for this placement.
            body = {**body, "fence": fence}
        return await machine.channel.request(body)

    async def catalog(self, context, selectors):
        result = await self._rpc(context, selectors, {"type": "catalog"})
        rows = []
        for manifest in result["servers"]:
            if selectors.get("server", manifest["name"]) == manifest["name"]:
                rows.append(
                    {
                        "host_id": selectors["host_id"],
                        "generation": selectors["generation"],
                        "server": manifest["name"],
                        "version": manifest["version"],
                        "tools": manifest["tools"],
                        "catalog_digest": hashlib.sha256(canonical_json(manifest).encode()).hexdigest(),
                    }
                )
        return {"servers": rows}

    async def _exact(self, context, scope):
        rows = (await self.catalog(context, scope))["servers"]
        if len(rows) != 1 or rows[0]["catalog_digest"] != scope.get("catalog_digest"):
            raise CapabilityUnavailable("The exact remote catalog changed")

    async def call(self, context, scope, name, arguments):
        await self._exact(context, scope)
        body = {"type": "call", "server": scope["server"], "tool": name, "args": arguments}
        admission = scope.get("admission") or {}
        if "ceiling" in admission:
            body["ceiling"] = admission["ceiling"]
        if "control" in admission:
            body["control_epoch"] = admission["control"]
        return await self._rpc(context, scope, body)

    async def outcome(self, context, scope, idempotency_key):
        """What the machine's ledger knows of a keyed call (`absent`, `executing`,
        `done` with its result, `indeterminate`), without running it again."""
        return await self._rpc(context, scope, {"type": "outcome", "idempotency_key": idempotency_key})

    async def read(self, context, scope, uri):
        await self._exact(context, scope)
        return await self._rpc(context, scope, {"type": "read_resource", "server": scope["server"], "uri": uri})
