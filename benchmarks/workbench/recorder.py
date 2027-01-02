"""Record every model request of one run and forward it to the shared model server.

Path: /<run>/v1/... Each run gets its own JSONL file. The model is fixed. Set FORCE to override sampling parameters.
Use synthetic data and an isolated network only.
"""

import http.client
import json
import os
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TEXT = re.compile(rb'"content":\s*"[^"]')
HOST, PORT = os.environ["UP"].split(":")
MODEL = os.environ["MODEL"]
FORCE = json.loads(os.environ.get("FORCE", "{}"))
lock = threading.Lock()


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def do_GET(self):
        body = json.dumps(
            {
                "object": "list",
                "data": [
                    {
                        "id": MODEL,
                        "object": "model",
                        "max_model_len": 131072,
                        "context_length": 131072,
                    }
                ],
            }
        ).encode()
        ok = self.path.endswith("/models")
        self.send_response(200 if ok else 404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body) if ok else 0))
        self.end_headers()
        if ok:
            self.wfile.write(body)

    def do_POST(self):
        run, _, rest = self.path.lstrip("/").partition("/")
        if not re.fullmatch(r"[a-z0-9_-]{1,100}", run):
            return self.send_error(400)
        size = int(self.headers.get("Content-Length") or 0)
        if not 0 < size <= 16 * 1024 * 1024:
            return self.send_error(413)
        raw = self.rfile.read(size)
        start = time.time()
        if not rest.endswith("chat/completions"):
            with lock:
                open(f"/rec/{run}.jsonl", "a").write(
                    json.dumps({"path": rest, "refused": True}) + "\n"
                )
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        q = json.loads(raw)
        asked = {k: v for k, v in q.items() if k not in ("messages", "tools")}
        q.update(model=MODEL, **FORCE)
        for k in ("reasoning_effort", "reasoning", "thinking", "enable_thinking"):
            if k not in FORCE:
                q.pop(k, None)
        if q.get("stream"):
            q["stream_options"] = {"include_usage": True}
        body = json.dumps(q).encode()
        up = http.client.HTTPConnection(HOST, int(PORT), timeout=120)
        out, first, status, said = b"", None, 0, None
        try:
            up.request(
                "POST",
                "/v1/chat/completions",
                body,
                {
                    "Content-Type": "application/json",
                    "Authorization": "Bearer local",
                    "User-Agent": "openagent-race",
                },
            )
            r = up.getresponse()
            status = r.status
            self.send_response(status)
            self.send_header(
                "Content-Type", r.getheader("Content-Type") or "application/json"
            )
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            while chunk := r.read1(65536):
                if len(out) + len(chunk) > 16 * 1024 * 1024:
                    status = "oversize"
                    break
                first = first or time.time()
                said = time.time() if TEXT.search(chunk) else said
                out += chunk
                self.wfile.write(chunk)
                self.wfile.flush()
        except Exception as e:
            status = status or repr(e)[:200]
        finally:
            up.close()
        usage, calls, text, finish = {}, {}, "", None
        parts = (
            [
                l[5:].strip()
                for l in out.decode("utf-8", "replace").splitlines()
                if l.startswith("data:")
            ]
            if q.get("stream")
            else [out.decode("utf-8", "replace")]
        )
        for p in parts:
            try:
                d = json.loads(p)
            except ValueError:
                continue
            usage = d.get("usage") or usage
            for c in d.get("choices") or []:
                m = c.get("delta") or c.get("message") or {}
                finish = c.get("finish_reason") or finish
                text += m.get("content") or ""
                for t in m.get("tool_calls") or []:
                    s = calls.setdefault(
                        t.get("index", len(calls)), {"name": "", "arguments": ""}
                    )
                    f = t.get("function") or {}
                    s["name"] += f.get("name") or ""
                    a = f.get("arguments")
                    s["arguments"] += (
                        a if isinstance(a, str) else json.dumps(a) if a else ""
                    )
        row = {
            "at": start,
            "seconds": round(time.time() - start, 2),
            "ttft": round((first or start) - start, 2),
            "text_done": round(said - start, 2) if said else None,
            "status": status,
            "asked": asked,
            "usage": usage,
            "messages": len(q["messages"]),
            "tools": len(q.get("tools") or []),
            "chars": len(raw),
            "calls": list(calls.values()),
            "text": text[:3000],
            "finish": finish,
            **(
                {"error": out[:600].decode("utf-8", "replace")} if status != 200 else {}
            ),
        }
        with lock:
            open(f"/rec/{run}.jsonl", "a").write(
                json.dumps(row, ensure_ascii=False) + "\n"
            )
            os.makedirs(f"/rec/raw/{run}", exist_ok=True)
            open(f"/rec/raw/{run}/{start:.3f}.json", "w").write(
                raw.decode("utf-8", "replace")
            )


ThreadingHTTPServer(("0.0.0.0", 8000), H).serve_forever()
