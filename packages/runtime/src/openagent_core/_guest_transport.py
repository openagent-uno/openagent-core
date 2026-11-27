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


class GuestTransport:
    async def _rpc(self, context, scope, body):
        if self.broker is None:
            raise CapabilityUnavailable("These computers have no bound access controller")
        lease = await self.broker.admit_target(context, scope.get("host_id"), scope.get("generation"))
        machine = self._machines.get(lease.machine_id)
        if machine is None or not machine.alive or machine.generation != lease.generation:
            raise CapabilityUnavailable("The assigned machine is not running this generation")
        if body["type"] in {"call", "read_resource"}:
            owner = lease.owner if lease.visitor is not None and lease.owner else context.initiator
            body = {**body, "principal": owner.key}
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

    async def read(self, context, scope, uri):
        await self._exact(context, scope)
        return await self._rpc(context, scope, {"type": "read_resource", "server": scope["server"], "uri": uri})
