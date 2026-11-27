"""An operator launcher for one local process machine.

It claims the computer's volume, then serves a capability host with the
filesystem and shell providers over the volume's disk on standard input and
output. Shell commands run in their own sessions and can outlive this
process, so the claim is not contained: the volume accepts a successor only
after the clean stop recorded below, or after the host restarted.
Arguments: fence directory, disk directory, allocation, machine, generation.
"""
import asyncio
import os
import sys
from pathlib import Path

from openagent_core.computer_volumes import LocalVolume


async def serve(claim, disk, state):
    from openagent_capability_host import CapabilityHost, HostPaths
    from openagent_capability_host.stdio import serve_stdio
    from openagent_filesystem.server import FilesystemServer
    from openagent_shell.server import ShellServer

    environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(disk)}
    host = CapabilityHost(
        paths=HostPaths(state),
        servers=(FilesystemServer(disk, allowed_roots=[disk]), ShellServer(disk, environment=environment)),
    )
    await host.set_consent(True)
    try:
        await serve_stdio(host)
    finally:
        await host.close()
    # Every command the shell provider started has ended with the host.
    claim.stop()


def main():
    fence, disk, allocation, machine, generation = sys.argv[1:6]
    try:
        claim = LocalVolume(fence, allocation).claim(machine, int(generation), contained=False)
    except Exception:
        return 3
    asyncio.run(serve(claim, Path(disk), Path(fence) / "hosts" / f"{machine}-{generation}"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
