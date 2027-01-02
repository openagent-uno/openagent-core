"""Rotate agents within each job, serialize processes sharing the same engine."""

import fcntl
import json
import os
import random
import sys

from run import B, main
from tasks import suite


def series(seed, agents):
    if not agents or len(set(agents)) != len(agents):
        raise ValueError("Provide unique agent names")
    names = list(suite(seed))
    random.Random(seed).shuffle(names)
    with (B / ".inference.lock").open("a") as lock:
        for k, name in enumerate(names):
            for agent in agents[k % len(agents) :] + agents[: k % len(agents)]:
                fcntl.flock(lock, fcntl.LOCK_EX)
                try:
                    path = B / "runs" / f"vx-{agent}-{name}-{seed}" / "score.json"
                    if not path.exists():
                        main(agent, name, seed)
                    result = json.loads(path.read_text())
                    if result["exit"] != "timeout" and not result["calls"]:
                        raise SystemExit(
                            "No usable inference. Inspect the engine before continuing."
                        )
                    with path.open("rb") as score:
                        os.fsync(score.fileno())
                finally:
                    fcntl.flock(lock, fcntl.LOCK_UN)


if __name__ == "__main__":
    series(int(sys.argv[1]), sys.argv[2:])
