"""A machine process for the volume fence qualification.

It writes its disk only while it holds the volume's claim, as a real machine
must. Arguments: fence directory, disk directory, allocation, machine identity
and generation. It answers one JSON request per line on standard input and
exits when its input closes or the process is killed.
"""
import json
import sys
from pathlib import Path

from openagent_core.computer_volumes import LocalVolume


def main():
    fence, disk, allocation, machine, generation = sys.argv[1:6]
    try:
        claim = LocalVolume(fence, allocation).claim(machine, int(generation))
    except Exception as refused:
        print(json.dumps({"refused": str(refused)}), flush=True)
        return 3
    note = Path(disk) / "note.txt"
    with claim:
        print(json.dumps({"ready": machine, "generation": int(generation)}), flush=True)
        for line in sys.stdin:
            request = json.loads(line)
            if request["op"] == "write":
                note.write_text(request["text"])
            print(json.dumps({"note": note.read_text() if note.exists() else ""}), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
