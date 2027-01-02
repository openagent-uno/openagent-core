"""One disposable agent process per job, with grading outside the container."""

import json
import os
import pathlib
import shlex
import subprocess
import sys
import time

from tasks import check, suite

B = pathlib.Path(os.environ["RACE_ROOT"]).resolve()
LIMIT = 120
MODEL = os.environ["RACE_MODEL"]


def main(agent, task, n):
    if agent not in {
        "routed",
        "transform",
        "isolated",
        "preview",
        "openagent",
        "pi",
        "hermes",
    }:
        raise ValueError("Unknown agent")
    case = suite(n)[task]
    run = f"vx-{agent}-{task}-{n}"
    d = B / "runs" / run
    d.mkdir(parents=True, exist_ok=False)
    rec = B / "rec-out"
    (d / "work").mkdir()
    (d / "in").mkdir()
    (d / "work/input.json").write_text(case[0])
    url = f"http://recorder:8000/{run}/v1"
    i = d / "in"
    (i / "message.txt").write_text(
        "Use /work/input.json. "
        + case[1]
        + " Write the requested JSON value to /work/result.json. Leave the input unchanged and no other files behind. Reply briefly."
    )
    if agent == "pi":
        (i / "models.json").write_text(
            json.dumps(
                {
                    "providers": {
                        "race": {
                            "baseUrl": url,
                            "api": "openai-completions",
                            "apiKey": "local",
                            "compat": {
                                "supportsDeveloperRole": False,
                                "supportsStore": False,
                                "maxTokensField": "max_tokens",
                            },
                            "models": [
                                {
                                    "id": MODEL,
                                    "name": MODEL,
                                    "contextWindow": 131072,
                                    "maxTokens": 16384,
                                    "input": ["text"],
                                    "reasoning": True,
                                }
                            ],
                        }
                    }
                }
            )
        )
        cmd = f'mkdir -p ~/.pi/agent && cp /in/models.json ~/.pi/agent/ && cd /work && pi -p --no-session --provider race --model {shlex.quote(MODEL)} "$(cat /in/message.txt)"'
    elif agent in {"routed", "transform", "isolated", "preview"}:
        (i / "invoke.py").write_text("""
import asyncio, json, pathlib, sys
from openagent_server.isolated_task import run_isolated_task

result = asyncio.run(run_isolated_task(
    endpoint=sys.argv[1], model=sys.argv[2], workspace=pathlib.Path("/work"),
    message=pathlib.Path("/in/message.txt").read_text(),
    grant_sandbox_shell=True, json_output="result.json",
    **({"auto_route": True, "artifact_only": True} if sys.argv[3:4] == ["routed"]
       else {"transform_json":sys.argv[3:4]==["transform"]}),
    template_thinking=False if "--direct" in sys.argv[4:] else None,
    preview_input="input.json" if len(sys.argv) >= 4 else None,
))
pathlib.Path("/out/result.json").write_text(json.dumps({"text": result.text}))
""")
        cmd = shlex.join(
            [
                os.environ.get("AGENT_PYTHON", "python3"),
                "/in/invoke.py",
                url + "/chat/completions",
                MODEL,
            ]
        )
        if agent in {"preview", "transform", "routed"}:
            cmd += " " + agent
            if os.environ.get("RACE_DIRECT") == "1":
                cmd += " --direct"
    elif agent == "hermes":
        (i / "config.yaml").write_text(
            json.dumps(
                {
                    "model": {
                        "default": MODEL,
                        "provider": "custom",
                        "base_url": url,
                        "api_key": "local",
                        "context_length": 131072,
                    }
                }
            )
        )
        cmd = "mkdir -p ~/.hermes && cp /in/config.yaml ~/.hermes/ && cd /work && hermes chat -Q --yolo --query-file /in/message.txt"
    else:
        (i / "openagent.yaml").write_text(
            json.dumps(
                {
                    "name": "racer",
                    "server_host_tools": {"tools": ["shell", "filesystem", "editor"]},
                    "dream_mode": {"enabled": False},
                    "auto_update": {"enabled": False},
                    **json.loads(os.environ.get("OA_CONFIG", "{}")),
                }
            )
        )
        (i / "setup.json").write_text(
            json.dumps(
                [
                    {
                        "method": "POST",
                        "path": "/api/providers",
                        "body": {
                            "name": "local",
                            "framework": os.environ.get("OA_FRAMEWORK", "api-based"),
                            "api_key": "local",
                            "base_url": url,
                        },
                    },
                    {
                        "method": "POST",
                        "path": "/api/models",
                        "body": {
                            "provider_id": "${0.provider.id}",
                            "model": MODEL,
                            "input_modalities": ["text"],
                        },
                    },
                ]
            )
        )
        cmd = f"mkdir /tmp/in && cp /in/* /tmp/in/ && openagent-task-run --config /tmp/in/openagent.yaml --setup-file /tmp/in/setup.json --message-file /tmp/in/message.txt --output /out/result.json --timeout {LIMIT}; c=$?; cp /tmp/openagent-task/serve.log /out/ 2>/dev/null; exit $c"
    image = {
        "pi": "race-pi",
        "hermes": "race-hermes-pyc",
        "routed": os.environ.get("ROUTED_IMAGE"),
        "openagent": os.environ.get("IMAGE"),
        "isolated": os.environ.get("ISOLATED_IMAGE"),
        "preview": os.environ.get("PREVIEW_IMAGE"),
        "transform": os.environ.get("TRANSFORM_IMAGE"),
    }[agent]
    (d / "out").mkdir()
    t = time.monotonic()
    command = [
        "docker",
        "run",
        "--rm",
        "--init",
        "--name",
        "race-" + run,
        "--network",
        os.environ.get("RACE_NETWORK", "vx-isolated"),
        "--memory",
        "1500m",
        "--pids-limit",
        "512",
        "--user",
        "1000:1000",
        "-e",
        "HOME=/home/node",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges",
        "-v",
        f"{d}/work:/work",
        "-v",
        f"{i}:/in:ro",
        "-v",
        f"{d}/out:/out",
        image,
        "bash",
        "-c",
        cmd,
    ]

    try:
        proc = subprocess.run(
            command, capture_output=True, stdin=subprocess.DEVNULL, timeout=LIMIT
        )
        code = proc.returncode
        (d / "stderr").write_bytes(proc.stderr[-2048:])
    except subprocess.TimeoutExpired:
        subprocess.run(
            ["docker", "kill", "race-" + run], capture_output=True, timeout=15
        )
        code = "timeout"
    wall = round(time.monotonic() - t, 3)
    path = rec / f"{run}.jsonl"
    rows = (
        [json.loads(line) for line in path.read_text().splitlines()]
        if path.exists()
        else []
    )
    good = [r for r in rows if r.get("usage") and r.get("status") == 200]
    out = dict(
        agent=agent,
        task=task,
        seed=n,
        exit=code,
        wall=wall,
        calls=len(good),
        solved=code == 0 and bool(good) and check(d / "work", case),
        errors=len(rows) - len(good),
        model_seconds=round(sum(r["seconds"] for r in good), 3),
        image=image,
        tools=sum(len(r["calls"]) for r in good),
        output=sum(r["usage"].get("completion_tokens", 0) for r in good),
        input=sum(r["usage"].get("prompt_tokens", 0) for r in good),
    )
    (d / "score.json").write_text(json.dumps(out))
    print(json.dumps(out), flush=True)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], int(sys.argv[3]))
