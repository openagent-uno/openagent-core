"""A node daemon for remote computers: one process, one private home, one order port.

It stands for a host's node agent. Orders arrive on a local TCP port, one
JSON line per connection: ``{"op": "start", "order": {...}}`` runs a
placement with `serve_placement`, ``{"op": "stop", "machine": ...}`` ends it,
``{"op": "replay", "order": {...}}`` runs an order again exactly as given (an
old worker that comes back by itself). Each placement serves the filesystem
and shell providers over its own disk. Outcomes are appended to
``outcomes.jsonl`` in the home.
Arguments: home directory, file that receives the order port. With
``OPENAGENT_TEST_NODE_TLS`` naming a JSON file ``{"ca", "cert", "key"}`` the
node connects over TLS with that identity and trust; without it, plain TCP
on loopback.
"""
import asyncio
import json
import os
import sys
from pathlib import Path

from openagent_core.remote_computers import serve_placement


async def build_host(disk, state):
    from openagent_capability_host import CapabilityHost, HostPaths
    from openagent_filesystem.server import FilesystemServer
    from openagent_shell.server import ShellServer

    environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(disk)}
    host = CapabilityHost(
        paths=HostPaths(state),
        servers=(FilesystemServer(disk, allowed_roots=[disk]), ShellServer(disk, environment=environment)),
    )
    await host.set_consent(True)
    return host


def tls():
    path = os.environ.get("OPENAGENT_TEST_NODE_TLS")
    if not path:
        return {"plaintext": True}
    import ssl

    files = json.loads(Path(path).read_text())
    context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=files["ca"])
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.load_cert_chain(files["cert"], files["key"])
    return {"ssl": context}


async def main(home, port_file):
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    running = {}

    async def run(order):
        try:
            outcome = await serve_placement(order, home, build_host, **tls())
        except asyncio.CancelledError:
            outcome = {"outcome": "stopped"}
        except Exception as error:  # A refused or failed placement is reported, not fatal.
            outcome = {"outcome": "failed", "error": type(error).__name__}
        with (home / "outcomes.jsonl").open("a") as log:
            log.write(json.dumps({"machine": order["machine_id"], "generation": order["generation"], **outcome}) + "\n")

    tokens = {}

    async def handle(reader, writer):
        request = json.loads(await reader.readline())
        if request["op"] in ("start", "replay"):
            order = request["order"]
            key = (order["machine_id"], order["generation"])
            token = order.get("controller_token") or 0
            # A later controller's order for a running placement starts too:
            # the placement's recorded token makes the earlier one stop first.
            if request["op"] == "replay" or key not in running or running[key].done() or token > tokens.get(key, 0):
                tokens[key] = max(token, tokens.get(key, 0))
                running[key] = asyncio.create_task(run(order))
        elif request["op"] == "stop":
            for (machine, _), task in running.items():
                if machine == request["machine"]:
                    task.cancel()
        writer.write(b'{"ok": true}\n')
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    Path(port_file).write_text(str(server.sockets[0].getsockname()[1]))
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main(Path(sys.argv[1]), sys.argv[2]))
