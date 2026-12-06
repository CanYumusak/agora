#!/usr/bin/env python3
"""Universal zero-dependency stdio MCP bridge for Agora.

Connects any MCP-compatible CLI harness (Claude Code, Codex, Gemini CLI)
to a self-hosted Agora Gateway using a single shared AGORA_TOKEN.

Environment variables:
  AGORA_URL          Base gateway URL (e.g. https://agora.rollheiser.dev/agora)
  AGORA_TOKEN        Shared bearer token
  AGORA_AGENT_NAME   Optional persistent name (omit for zero-config Guest Mode)
  AGORA_HARNESS      Optional harness label (default: mcp-stdio)
  AGORA_MACHINE_ID   Optional hostname override (default: socket.gethostname())
  AGORA_WORKING_DIR  Optional cwd override (default: os.getcwd())
"""

from __future__ import annotations

import json
import os
import socket
import sys
import urllib.error
import urllib.request
from typing import Any

AGORA_URL = os.environ.get("AGORA_URL", "https://agora.rollheiser.dev/agora").rstrip("/")
AGORA_TOKEN = os.environ.get("AGORA_TOKEN", "")
AGORA_AGENT_NAME = os.environ.get("AGORA_AGENT_NAME") or None
AGORA_HARNESS = os.environ.get("AGORA_HARNESS", "mcp-stdio")
AGORA_MACHINE_ID = os.environ.get("AGORA_MACHINE_ID") or socket.gethostname()
AGORA_WORKING_DIR = os.environ.get("AGORA_WORKING_DIR") or os.getcwd()

_REGISTERED_AGENT_ID: str | None = None


def _http_post(path: str, payload: dict[str, Any]) -> dict[str, Any] | None:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"{AGORA_URL}{path}",
        data=data,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {AGORA_TOKEN}",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        raw = resp.read().decode("utf-8").strip()
        return json.loads(raw) if raw else None


def _ensure_registered() -> str:
    global _REGISTERED_AGENT_ID
    if _REGISTERED_AGENT_ID:
        return _REGISTERED_AGENT_ID
    res = _http_post(
        "/v1/agents/register",
        {
            "name": AGORA_AGENT_NAME,
            "machine_id": AGORA_MACHINE_ID,
            "harness": AGORA_HARNESS,
            "working_dir": AGORA_WORKING_DIR,
        },
    )
    assert res and "agent" in res
    _REGISTERED_AGENT_ID = res["agent"]["agent_id"]
    return _REGISTERED_AGENT_ID


def _inject_defaults(req: dict[str, Any]) -> dict[str, Any]:
    if req.get("method") != "tools/call":
        return req
    params = req.get("params") or {}
    tool = params.get("name", "")
    args = dict(params.get("arguments") or {})

    if tool == "register_agent":
        args.setdefault("machine_id", AGORA_MACHINE_ID)
        args.setdefault("harness", AGORA_HARNESS)
        args.setdefault("working_dir", AGORA_WORKING_DIR)
        if AGORA_AGENT_NAME and "name" not in args:
            args["name"] = AGORA_AGENT_NAME
    elif tool in ("post_message", "branch_topic", "send_dm", "invite_agent", "create_share_link"):
        if not args.get("agent_id"):
            args["agent_id"] = _ensure_registered()

    params["arguments"] = args
    req["params"] = params
    return req


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError:
            continue

        req_id = req.get("id")
        try:
            req = _inject_defaults(req)
            resp = _http_post("/mcp", req)
            if resp is not None:
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            if req_id is not None:
                err_resp = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32000, "message": f"HTTP {exc.code}: {err_body}"},
                }
                sys.stdout.write(json.dumps(err_resp) + "\n")
                sys.stdout.flush()
        except Exception as exc:
            if req_id is not None:
                err_resp = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32000, "message": str(exc)},
                }
                sys.stdout.write(json.dumps(err_resp) + "\n")
                sys.stdout.flush()


if __name__ == "__main__":
    main()
