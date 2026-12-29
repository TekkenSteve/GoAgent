#!/usr/bin/env python3
"""Minimal Bring-Your-Own-Agent (BYO) HTTP runtime for GoAgent.

Demonstrates how ANY external Python agent (AI SOC, Artex red-team scanner,
LangGraph graph, or enterprise middle-platform worker) plugs into GoAgent's
durable control plane in ~120 lines of stdlib Python — zero pip installs.

Endpoints implemented (GoAgent HTTP Backend contract):
  POST /runs                  Start a run
  GET  /runs/{id}/status      Report current lifecycle state & progress
  POST /runs/{id}/signals     Receive business signals (e.g. post-approval resume)
  POST /runs/{id}/control     Receive lifecycle controls (pause / resume / cancel)
"""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

HOST = os.environ.get("AGENT_HOST", "127.0.0.1")
PORT = int(os.environ.get("AGENT_PORT", "18090"))

_LOCK = threading.Lock()
_RUNS: dict[str, dict[str, Any]] = {}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _investigate_async(run_id: str) -> None:
    """Simulate a multi-step SOC/red-team investigation before pausing for approval."""
    time.sleep(0.4)
    with _LOCK:
        run = _RUNS.get(run_id)
        if not run or run["lifecycle_state"] == "canceled":
            return
        run["progress"]["current"] = 1
        run["lifecycle_state"] = "waiting_input"
        run["reason"] = "Finding ready: suspicious lateral movement on prod-worker-07; awaiting approved isolate_host action"
        run["updated_at"] = _now_iso()


def _finish_async(run_id: str, note: str) -> None:
    """Complete the run after the control plane confirms operator approval."""
    time.sleep(0.3)
    with _LOCK:
        run = _RUNS.get(run_id)
        if not run or run["lifecycle_state"] == "canceled":
            return
        run["progress"]["current"] = 2
        run["lifecycle_state"] = "completed"
        run["reason"] = f"Remediation verified ({note})"
        run["updated_at"] = _now_iso()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:  # keep stdout clean
        pass

    def _send_json(self, code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/")
        if path == "/healthz":
            self._send_json(200, {"status": "ok"})
            return

        parts = path.strip("/").split("/")
        if len(parts) == 3 and parts[0] == "runs" and parts[2] == "status":
            run_id = parts[1]
            with _LOCK:
                run = _RUNS.get(run_id)
                if not run:
                    self._send_json(404, {"error": f"run {run_id} not found"})
                    return
                self._send_json(200, dict(run))
            return

        self._send_json(404, {"error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path.rstrip("/")
        body = self._read_json()

        if path == "/runs":
            run_id = body.get("run_id", "")
            if not run_id:
                self._send_json(400, {"error": "run_id is required"})
                return
            with _LOCK:
                run = _RUNS.setdefault(
                    run_id,
                    {
                        "run_id": run_id,
                        "lifecycle_state": "running",
                        "progress": {"current": 0},
                        "reason": "Investigating alert indicators",
                        "updated_at": _now_iso(),
                    },
                )
                snapshot = dict(run)
            threading.Thread(target=_investigate_async, args=(run_id,), daemon=True).start()
            self._send_json(202, snapshot)
            return

        parts = path.strip("/").split("/")
        if len(parts) == 3 and parts[0] == "runs":
            run_id, action = parts[1], parts[2]
            with _LOCK:
                run = _RUNS.get(run_id)
                if not run:
                    self._send_json(404, {"error": f"run {run_id} not found"})
                    return

                if action == "signals":
                    note = (body.get("payload") or {}).get("content", "operator signal received")
                    run["lifecycle_state"] = "running"
                    run["reason"] = "Applying post-approval follow-up"
                    run["updated_at"] = _now_iso()
                    threading.Thread(target=_finish_async, args=(run_id, str(note)), daemon=True).start()
                    self._send_json(202, {"status": "accepted"})
                    return

                if action == "control":
                    op = body.get("operation", "")
                    if op == "cancel":
                        run["lifecycle_state"] = "canceled"
                        run["reason"] = body.get("reason", "canceled by control plane")
                    elif op == "pause":
                        run["lifecycle_state"] = "paused"
                    elif op == "resume":
                        run["lifecycle_state"] = "running"
                    run["updated_at"] = _now_iso()
                    self._send_json(202, {"status": "accepted"})
                    return

        self._send_json(404, {"error": "not found"})


def main() -> None:
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"python-soc-agent listening on http://{HOST}:{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
