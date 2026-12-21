#!/usr/bin/env python3
"""Minimal zero-dependency Satori/Koishi -> GoAgent IM Center bridge.

Receives Satori webhook events from Koishi (or normalized events from
octop-gateway) and forwards them to GoAgent's governed IM endpoints:
  - message-created      -> POST /v1/agentos/channels/inbound
  - interaction/button   -> POST /v1/agentos/channels/approvals/callback

Zero AI logic lives here: GoAgent owns group/DM routing, OpenFGA authorization,
RPM rate limiting, MCP/Skill enrichment, and immutable audit logging.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

GOAGENT_URL = os.environ.get("GOAGENT_URL", "http://127.0.0.1:8080").rstrip("/")
GOAGENT_TOKEN = os.environ.get("GOAGENT_TOKEN", "")
CHANNEL_INSTANCE_ID = os.environ.get("CHANNEL_INSTANCE_ID", "feishu-soc-bot")
LISTEN_HOST = os.environ.get("BRIDGE_HOST", "127.0.0.1")
LISTEN_PORT = int(os.environ.get("BRIDGE_PORT", "18095"))


def post_goagent(path: str, payload: dict) -> tuple[int, dict]:
    data = json.dumps(payload).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if GOAGENT_TOKEN:
        headers["Authorization"] = f"Bearer {GOAGENT_TOKEN}"
    req = urllib.request.Request(f"{GOAGENT_URL}{path}", data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8") or "{}"
            return resp.status, json.loads(raw)
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8") or "{}"
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"error": raw}


def map_satori_message(event: dict) -> dict:
    channel = event.get("channel") or {}
    user = event.get("user") or {}
    message = event.get("message") or {}
    content = str(message.get("content") or "")
    self_id = str(event.get("self_id") or "")
    # Satori channel.type == 1 is DIRECT (DM); 0 is TEXT (group).
    chat_scope = "dm" if channel.get("type") == 1 else "group"
    mentioned = (f'id="{self_id}"' in content) if self_id else False
    return {
        "event_id": str(event.get("id") or message.get("id") or ""),
        "instance_id": CHANNEL_INSTANCE_ID,
        "platform": str(event.get("platform") or "custom"),
        "chat_scope": chat_scope,
        "external_chat_id": str(channel.get("id") or ""),
        "external_thread_id": str(channel.get("parent_id") or ""),
        "external_user_id": str(user.get("id") or ""),
        "text": content,
        "mentioned_bot": mentioned,
        "continue_active_run": True,
    }


def map_satori_approval(event: dict) -> dict:
    button = event.get("button") or {}
    user = event.get("user") or {}
    # Convention: button.id = "approve:<binding_id>:<action_id>" or "reject:<binding_id>:<action_id>"
    parts = str(button.get("id") or "").split(":", 2)
    decision = parts[0] if len(parts) > 0 else "reject"
    binding_id = parts[1] if len(parts) > 1 else ""
    action_id = parts[2] if len(parts) > 2 else ""
    return {
        "event_id": str(event.get("id") or ""),
        "binding_id": binding_id,
        "action_id": action_id,
        "external_user_id": str(user.get("id") or ""),
        "approved": decision == "approve",
        "reason": f"IM card button clicked on {event.get('platform', 'im')}",
    }


class SatoriBridgeHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length).decode("utf-8") or "{}")
        event_type = body.get("type", "")

        if event_type == "message-created":
            status, result = post_goagent("/v1/agentos/channels/inbound", map_satori_message(body))
        elif event_type == "interaction/button":
            status, result = post_goagent("/v1/agentos/channels/approvals/callback", map_satori_approval(body))
        else:
            status, result = 200, {"ignored": event_type}

        encoded = json.dumps(result).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, fmt: str, *args: object) -> None:
        print(f"[im-bridge] {fmt % args}", flush=True)


def main() -> None:
    server = ThreadingHTTPServer((LISTEN_HOST, LISTEN_PORT), SatoriBridgeHandler)
    print(f"[im-bridge] listening on http://{LISTEN_HOST}:{LISTEN_PORT} -> {GOAGENT_URL}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
