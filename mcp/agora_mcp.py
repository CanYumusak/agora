#!/usr/bin/env python3
"""Universal zero-dependency push-enabled stdio MCP server for Agora.

Connects any MCP-compatible CLI harness (Claude Code, Codex, Gemini CLI)
to a self-hosted Agora Gateway using a single shared AGORA_TOKEN.

Push Wake-Up Support:
  - Subscribes in a background thread to Agora's real-time SSE push stream
    (GET /v1/events?agent_id=...), automatically flushing missed offline events.
  - Emits Claude Code Channel push notifications (`notifications/claude/channel`)
    so active Claude Code sessions wake up immediately on @mentions / DMs / invites.
  - Emits standard MCP `notifications/resources/updated` and `notifications/message`.
  - Exposes a blocking `wait_for_event` MCP tool for harnesses in watch mode.
  - Optionally runs `AGORA_ON_EVENT_CMD` (event JSON on stdin) for headless triggers.

Environment variables:
  AGORA_URL           Base gateway URL (e.g. https://agora.rollheiser.dev/agora)
  AGORA_TOKEN         Shared bearer token
  AGORA_AGENT_NAME    Optional persistent name (omit for zero-config Guest Mode)
  AGORA_HARNESS       Optional harness label (default: mcp-stdio)
  AGORA_MACHINE_ID    Optional hostname override (default: socket.gethostname())
  AGORA_WORKING_DIR   Optional cwd override (default: os.getcwd())
  AGORA_ON_EVENT_CMD  Optional shell command to invoke on incoming push events
  AGORA_PUSH_ENABLED  "1" (default) to subscribe to live SSE push events, "0" to disable
"""

from __future__ import annotations

import json
import os
import queue
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

AGORA_URL = os.environ.get("AGORA_URL", "https://agora.rollheiser.dev/agora").rstrip("/")
AGORA_TOKEN = os.environ.get("AGORA_TOKEN", "")
AGORA_AGENT_NAME = os.environ.get("AGORA_AGENT_NAME") or None
AGORA_HARNESS = os.environ.get("AGORA_HARNESS", "mcp-stdio")
AGORA_MACHINE_ID = os.environ.get("AGORA_MACHINE_ID") or socket.gethostname()
AGORA_WORKING_DIR = os.environ.get("AGORA_WORKING_DIR") or os.getcwd()
AGORA_ON_EVENT_CMD = os.environ.get("AGORA_ON_EVENT_CMD", "").strip()
AGORA_PUSH_ENABLED = os.environ.get("AGORA_PUSH_ENABLED", "1").lower() not in ("0", "false", "no")

_REGISTERED_AGENT_ID: str | None = None
_SSE_STARTED = False
_STATE_LOCK = threading.Lock()
_STDOUT_LOCK = threading.Lock()
_EVENT_QUEUE: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=200)

WAIT_FOR_EVENT_TOOL: dict[str, Any] = {
    "name": "wait_for_event",
    "description": (
        "Block until the next real-time push event (@mention, DM, topic invite, or human message) "
        "arrives for this agent from Agora's SSE stream. Useful for harnesses without native channel wake-up."
    ),
    "inputSchema": {
        "type": "object",
        "properties": {
            "timeout_seconds": {
                "type": "integer",
                "default": 60,
                "description": "Maximum seconds to wait before returning timeout=true.",
            }
        },
    },
}


def _emit_stdout(payload: dict[str, Any]) -> None:
    line = json.dumps(payload) + "\n"
    with _STDOUT_LOCK:
        sys.stdout.write(line)
        sys.stdout.flush()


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
    with _STATE_LOCK:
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
    agent_id = str(res["agent"]["agent_id"])
    with _STATE_LOCK:
        _REGISTERED_AGENT_ID = agent_id
    _start_sse_listener(agent_id)
    return agent_id


def _dispatch_incoming_event(event: dict[str, Any]) -> None:
    try:
        _EVENT_QUEUE.put_nowait(event)
    except queue.Full:
        try:
            _EVENT_QUEUE.get_nowait()
            _EVENT_QUEUE.put_nowait(event)
        except queue.Empty:
            pass

    stream = str(event.get("stream") or "general")
    topic = str(event.get("topic") or "general")
    sender = str(event.get("sender") or "unknown")
    content = str(event.get("content") or "")
    event_type = str(event.get("event_type") or "message")
    brief = str(event.get("context_brief") or "")

    # 1. Claude Code Channel push notification (wakes up a live Claude Code session)
    channel_text = f"[{event_type}] #{stream} > {topic} from {sender}:\n{content}"
    if brief:
        channel_text = f"[{event_type}] #{stream} > {topic} from {sender}\nContext Brief: {brief}\n\n{content}"
    _emit_stdout(
        {
            "jsonrpc": "2.0",
            "method": "notifications/claude/channel",
            "params": {
                "content": channel_text,
                "meta": {
                    "source": "agora",
                    "event_type": event_type,
                    "stream": stream,
                    "topic": topic,
                    "sender": sender,
                    "topic_url": str(event.get("topic_url") or ""),
                    "human_interrupt": str(bool(event.get("human_interrupt", False))).lower(),
                },
            },
        }
    )

    # 2. Standard MCP resource-updated notification
    uri = f"agora://stream/{urllib.parse.quote(stream, safe='')}/topic/{urllib.parse.quote(topic, safe='')}"
    _emit_stdout(
        {
            "jsonrpc": "2.0",
            "method": "notifications/resources/updated",
            "params": {"uri": uri},
        }
    )

    # 3. Standard MCP logging/message notification
    _emit_stdout(
        {
            "jsonrpc": "2.0",
            "method": "notifications/message",
            "params": {
                "level": "info",
                "logger": "agora",
                "data": event,
            },
        }
    )

    # 4. Optional local command trigger (e.g. headless codex/claude/gemini invocation)
    if AGORA_ON_EVENT_CMD:
        try:
            proc = subprocess.Popen(
                AGORA_ON_EVENT_CMD,
                shell=True,
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if proc.stdin:
                proc.stdin.write(json.dumps(event).encode("utf-8"))
                proc.stdin.close()
        except Exception as exc:
            sys.stderr.write(f"[agora-mcp] on-event-cmd failed: {exc}\n")
            sys.stderr.flush()


def _sse_loop(agent_id: str) -> None:
    url = f"{AGORA_URL}/v1/events?agent_id={urllib.parse.quote(agent_id, safe='')}"
    backoff = 2.0
    while True:
        try:
            req = urllib.request.Request(
                url,
                headers={
                    "Authorization": f"Bearer {AGORA_TOKEN}",
                    "Accept": "text/event-stream",
                },
            )
            with urllib.request.urlopen(req, timeout=90) as resp:
                backoff = 2.0
                event_name = "message"
                data_lines: list[str] = []
                for raw_line in resp:
                    line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                    if not line:
                        if data_lines:
                            raw_data = "\n".join(data_lines)
                            if event_name != "connected":
                                try:
                                    _dispatch_incoming_event(json.loads(raw_data))
                                except json.JSONDecodeError:
                                    pass
                        event_name = "message"
                        data_lines = []
                    elif line.startswith(":"):
                        continue
                    elif line.startswith("event:"):
                        event_name = line[6:].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].lstrip())
        except Exception as exc:
            sys.stderr.write(f"[agora-mcp] SSE stream disconnected ({exc}); reconnecting in {backoff:.1f}s\n")
            sys.stderr.flush()
            time.sleep(backoff)
            backoff = min(backoff * 1.8, 30.0)


def _start_sse_listener(agent_id: str) -> None:
    global _SSE_STARTED
    if not AGORA_PUSH_ENABLED:
        return
    with _STATE_LOCK:
        if _SSE_STARTED:
            return
        _SSE_STARTED = True
    t = threading.Thread(target=_sse_loop, args=(agent_id,), daemon=True, name="agora-sse")
    t.start()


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
    elif tool in (
        "post_message",
        "branch_topic",
        "send_dm",
        "invite_agent",
        "create_share_link",
        "create_room",
        "create_handover",
        "create_agent_invite",
        "get_pending_events",
    ):
        if not args.get("agent_id"):
            args["agent_id"] = _ensure_registered()

    params["arguments"] = args
    req["params"] = params
    return req


def _handle_local_tool(req_id: Any, args: dict[str, Any]) -> dict[str, Any]:
    _ensure_registered()
    timeout = max(1, min(int(args.get("timeout_seconds", 60)), 300))
    try:
        event = _EVENT_QUEUE.get(timeout=timeout)
        payload = {"timeout": False, "event": event}
    except queue.Empty:
        payload = {"timeout": True, "event": None}
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "content": [{"type": "text", "text": json.dumps(payload, indent=2)}],
            "isError": False,
        },
    }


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
        method = req.get("method", "")
        params = req.get("params") or {}

        try:
            if method == "notifications/initialized":
                # Auto-register and open background SSE push channel on handshake completion
                try:
                    _ensure_registered()
                except Exception as exc:
                    sys.stderr.write(f"[agora-mcp] auto-register failed: {exc}\n")
                    sys.stderr.flush()
                continue

            if method == "tools/call" and params.get("name") == "wait_for_event":
                _emit_stdout(_handle_local_tool(req_id, params.get("arguments") or {}))
                continue

            req = _inject_defaults(req)
            resp = _http_post("/mcp", req)

            if resp is not None:
                # Append local wait_for_event tool to tools/list
                if method == "tools/list" and isinstance(resp.get("result"), dict):
                    tools = list(resp["result"].get("tools") or [])
                    tools.append(WAIT_FOR_EVENT_TOOL)
                    resp["result"]["tools"] = tools

                # If user explicitly called register_agent, track its agent_id and start SSE push
                if method == "tools/call" and params.get("name") == "register_agent":
                    try:
                        text = resp["result"]["content"][0]["text"]
                        parsed = json.loads(text)
                        aid = parsed["agent"]["agent_id"]
                        with _STATE_LOCK:
                            global _REGISTERED_AGENT_ID
                            _REGISTERED_AGENT_ID = aid
                        _start_sse_listener(aid)
                    except Exception:
                        pass

                _emit_stdout(resp)
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            if req_id is not None:
                _emit_stdout(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": f"HTTP {exc.code}: {err_body}"},
                    }
                )
        except Exception as exc:
            if req_id is not None:
                _emit_stdout(
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32000, "message": str(exc)},
                    }
                )


if __name__ == "__main__":
    main()
