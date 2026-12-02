"""Observe allowlisted Chat request and response metadata inside a probe guest."""

import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import URLError
from urllib.request import Request, urlopen

PATH = "/v1/chat/completions"
requests = []


class Observer(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        if self.path != PATH or not 0 < length <= 1024 * 1024 or len(requests) >= 16:
            self.send_error(400)
            return
        raw = self.rfile.read(length)
        body = json.loads(raw)
        row = {
            "method": "POST",
            "path": PATH,
            "model": body.get("model"),
            "reasoning_effort": body.get("reasoning_effort"),
            "tool_definitions": len(body.get("tools") or []),
            "upstream_status": None,
            "reasoning_deltas": 0,
            "tool_call_deltas": 0,
            "stream_done": False,
        }
        requests.append(row)
        try:
            upstream = Request(
                f"http://host.docker.internal:11434{PATH}",
                data=raw,
                headers={"Content-Type": "application/json"},
            )
            with urlopen(upstream, timeout=160) as response:
                row["upstream_status"] = response.status
                self.send_response(response.status)
                self.send_header("Content-Type", response.getheader("Content-Type"))
                self.end_headers()
                while line := response.readline(256 * 1024):
                    if line.startswith(b"data:"):
                        payload = line[5:].strip()
                        if payload == b"[DONE]":
                            row["stream_done"] = True
                        else:
                            for choice in json.loads(payload).get("choices", []):
                                delta = choice.get("delta") or {}
                                row["reasoning_deltas"] += any(
                                    delta.get(key)
                                    for key in (
                                        "reasoning",
                                        "reasoning_content",
                                        "thinking",
                                    )
                                )
                                row["tool_call_deltas"] += bool(delta.get("tool_calls"))
                    self.wfile.write(line)
        except URLError as error:
            row["upstream_error"] = type(error).__name__
            self.send_error(502)


with (
    TemporaryDirectory(dir=Path.cwd()) as temp,
    ThreadingHTTPServer(("127.0.0.1", 0), Observer) as server,
):
    overlay = Path.home() / ".config/opencode/opencode.json"
    with overlay.open("x") as stream:
        stream.write(sys.argv[1])
    config = json.loads(Path(os.environ["OPENCODE_CONFIG"]).read_text())
    config["providers"]["ollama"]["settings"]["baseURL"] = (
        f"http://127.0.0.1:{server.server_port}/v1"
    )
    config_path = Path(temp) / "probe-config.json"
    config_path.write_text(json.dumps(config))
    (Path(temp) / "marker.txt").write_text("orn-probe-read-49152\n")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        proc = subprocess.run(
            [
                "opencode",
                "run",
                "--standalone",
                "--model",
                "ollama/ornith-1.5:9b",
                "--format",
                "json",
                "--",
                "Use the read tool on marker.txt and reply with the exact contents. Do not write files.",
            ],
            cwd=temp,
            env={**os.environ, "OPENCODE_CONFIG": str(config_path)},
            capture_output=True,
            text=True,
            timeout=175,
            check=False,
        )
    finally:
        server.shutdown()
        thread.join()
    events = []
    for line in proc.stdout.splitlines():
        try:
            events.append(json.loads(line))
        except ValueError:
            pass
    tool_events = [e for e in events if e.get("type") == "tool_use"]
    completed_tool = any(
        e.get("part", {}).get("state", {}).get("status") == "completed"
        for e in tool_events
    )
    marker_returned = any(
        e.get("type") == "text"
        and "orn-probe-read-49152" in e.get("part", {}).get("text", "")
        for e in events
    )
    verified = (
        proc.returncode == 0
        and completed_tool
        and marker_returned
        and bool(requests)
        and any(row["tool_call_deltas"] for row in requests)
        and all(
            row["model"] == "ornith-1.5:9b"
            and row["reasoning_effort"] == "none"
            and row["upstream_status"] == 200
            and row["stream_done"]
            and not row["reasoning_deltas"]
            for row in requests
        )
    )
    print(
        json.dumps(
            {
                "verified": verified,
                "requests": requests,
                "completed_tool": completed_tool,
                "marker_returned": marker_returned,
                "returncode": proc.returncode,
                "event_types": [e.get("type") for e in events[:32]],
                "stderr_tail": proc.stderr[-1500:] if not verified else "",
            }
        )
    )
