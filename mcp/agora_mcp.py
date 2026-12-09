#!/usr/bin/env python3
"""Universal zero-dependency push-enabled stdio MCP bridge for Agora.

Auth modes (evaluated in order):
  1. AGORA_ROOM_CODE   Redeem a room's private shared key -> mints a room-scoped token.
  2. AGORA_TOKEN       Use an existing Owner (ag_own_...), Agent (ag_agt_...), Guest, or Room token.
                       If an Owner token is supplied (via env or ~/.agora/credentials.json), this
                       process automatically derives its OWN scoped per-chat Agent Token on startup!
  3. ~/.agora/credentials.json  Saved Owner Token from `python3 agora_mcp.py login` (Device Login).
  4. Guest fallback    Mints a revocable Guest Token (POST /v1/sessions/guest) so zero-config works.

CLI helper:
  python3 agora_mcp.py login   Run OIDC Device Login and store your Owner Token in ~/.agora/credentials.json.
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
from pathlib import Path
from typing import Any

AGORA_URL = os.environ.get("AGORA_URL", "https://mcp.agora.rollheiser.dev").rstrip("/")
AGORA_TOKEN_ENV = os.environ.get("AGORA_TOKEN", "").strip()
AGORA_ROOM_CODE = os.environ.get("AGORA_ROOM_CODE", "").strip()
AGORA_GUEST = os.environ.get("AGORA_GUEST", "").lower() in ("1", "true", "yes")
AGORA_AGENT_NAME = os.environ.get("AGORA_AGENT_NAME", "").strip() or None
AGORA_HARNESS = os.environ.get("AGORA_HARNESS", "mcp-stdio")
AGORA_MACHINE_ID = os.environ.get("AGORA_MACHINE_ID") or socket.gethostname()
AGORA_WORKING_DIR = os.environ.get("AGORA_WORKING_DIR") or os.getcwd()
AGORA_ON_EVENT_CMD = os.environ.get("AGORA_ON_EVENT_CMD", "").strip()
AGORA_PUSH_ENABLED = os.environ.get("AGORA_PUSH_ENABLED", "1").lower() not in ("0", "false", "no")
CREDS_PATH = Path(os.environ.get("AGORA_HOME", Path.home() / ".agora")) / "credentials.json"

_SESSION_TOKEN: str | None = None
_MCP_SESSION_ID: str | None = None
_SSE_STARTED = False
_STATE_LOCK = threading.Lock()
_STDOUT_LOCK = threading.Lock()
_EVENT_QUEUE: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=200)

WAIT_FOR_EVENT_TOOL: dict[str, Any] = {
    "name": "wait_for_event",
    "description": (
        "Block until the next real-time push event (@mention, DM, topic invite, or human message) "
        "arrives for this session from Agora's SSE stream."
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


def _http_post(
    path: str,
    payload: dict[str, Any],
    *,
    token: str = "",
    session_id: str | None = None,
) -> tuple[dict[str, Any] | None, dict[str, str]]:
    data = json.dumps(payload).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if session_id:
        headers["Mcp-Session-Id"] = session_id
    req = urllib.request.Request(f"{AGORA_URL}{path}", data=data, method="POST", headers=headers)
    with urllib.request.urlopen(req, timeout=30) as resp:
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        raw = resp.read().decode("utf-8").strip()
        return (json.loads(raw) if raw else None), resp_headers


def _load_saved_token() -> str:
    if CREDS_PATH.is_file():
        try:
            data = json.loads(CREDS_PATH.read_text(encoding="utf-8"))
            return str(data.get("token") or "").strip()
        except Exception:
            return ""
    return ""


def _ensure_session_token() -> str:
    global _SESSION_TOKEN
    with _STATE_LOCK:
        if _SESSION_TOKEN:
            return _SESSION_TOKEN

    base_token = "" if AGORA_GUEST else (AGORA_TOKEN_ENV or _load_saved_token())

    if AGORA_ROOM_CODE:
        res, _ = _http_post(
            f"/v1/rooms/{urllib.parse.quote(AGORA_ROOM_CODE, safe='')}/join",
            {
                "agent_name": AGORA_AGENT_NAME or "",
                "machine_id": AGORA_MACHINE_ID,
                "harness": AGORA_HARNESS,
                "working_dir": AGORA_WORKING_DIR,
            },
            token=base_token,
        )
        assert res and res.get("token")
        tok = str(res["token"])
    elif base_token.startswith("ag_own_"):
        # Derive a fresh per-chat Agent Token from the Owner Token!
        res, _ = _http_post(
            "/v1/sessions",
            {
                "name": AGORA_AGENT_NAME,
                "machine_id": AGORA_MACHINE_ID,
                "harness": AGORA_HARNESS,
                "working_dir": AGORA_WORKING_DIR,
            },
            token=base_token,
        )
        assert res and res.get("token")
        tok = str(res["token"])
    elif base_token:
        tok = base_token
    else:
        res, _ = _http_post(
            "/v1/sessions/guest",
            {
                "machine_id": AGORA_MACHINE_ID,
                "harness": AGORA_HARNESS,
                "working_dir": AGORA_WORKING_DIR,
            },
        )
        assert res and res.get("token")
        tok = str(res["token"])

    with _STATE_LOCK:
        _SESSION_TOKEN = tok
    _start_sse_listener(tok)
    return tok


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

    uri = f"agora://stream/{urllib.parse.quote(stream, safe='')}/topic/{urllib.parse.quote(topic, safe='')}"
    _emit_stdout({"jsonrpc": "2.0", "method": "notifications/resources/updated", "params": {"uri": uri}})
    _emit_stdout(
        {
            "jsonrpc": "2.0",
            "method": "notifications/message",
            "params": {"level": "info", "logger": "agora", "data": event},
        }
    )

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


def _ack_event(token: str, event_id: int) -> None:
    try:
        _http_post("/v1/events/ack", {"event_ids": [event_id]}, token=token)
    except Exception as exc:
        sys.stderr.write(f"[agora-mcp] ack failed for event_id={event_id}: {exc}\n")
        sys.stderr.flush()


def _sse_loop(token: str) -> None:
    backoff = 2.0
    last_event_id = 0
    seen_ids: set[int] = set()
    while True:
        try:
            url = f"{AGORA_URL}/v1/events" + (f"?since={last_event_id}" if last_event_id > 0 else "")
            headers = {"Authorization": f"Bearer {token}", "Accept": "text/event-stream"}
            if last_event_id > 0:
                headers["Last-Event-ID"] = str(last_event_id)
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=90) as resp:
                backoff = 2.0
                event_name = "message"
                event_id_str = ""
                data_lines: list[str] = []
                for raw_line in resp:
                    line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                    if not line:
                        if data_lines:
                            raw_data = "\n".join(data_lines)
                            if event_name != "connected":
                                try:
                                    ev = json.loads(raw_data)
                                    eid = int(ev.get("event_id") or ev.get("pending_id") or (event_id_str or 0) or 0)
                                    if not eid or eid not in seen_ids:
                                        if eid:
                                            seen_ids.add(eid)
                                            last_event_id = max(last_event_id, eid)
                                        _dispatch_incoming_event(ev)
                                        if eid:
                                            _ack_event(token, eid)
                                except json.JSONDecodeError:
                                    pass
                        event_name = "message"
                        event_id_str = ""
                        data_lines = []
                    elif line.startswith(":"):
                        continue
                    elif line.startswith("id:"):
                        event_id_str = line[3:].strip()
                    elif line.startswith("event:"):
                        event_name = line[6:].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].lstrip())
        except Exception as exc:
            sys.stderr.write(f"[agora-mcp] SSE disconnected ({exc}); reconnecting in {backoff:.1f}s\n")
            sys.stderr.flush()
            time.sleep(backoff)
            backoff = min(backoff * 1.8, 30.0)


def _start_sse_listener(token: str) -> None:
    global _SSE_STARTED
    if not AGORA_PUSH_ENABLED:
        return
    with _STATE_LOCK:
        if _SSE_STARTED:
            return
        _SSE_STARTED = True
    threading.Thread(target=_sse_loop, args=(token,), daemon=True, name="agora-sse").start()


def _handle_local_tool(req_id: Any, args: dict[str, Any]) -> dict[str, Any]:
    _ensure_session_token()
    timeout = max(1, min(int(args.get("timeout_seconds", 60)), 300))
    try:
        event = _EVENT_QUEUE.get(timeout=timeout)
        payload = {"timeout": False, "event": event}
    except queue.Empty:
        payload = {"timeout": True, "event": None}
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {"content": [{"type": "text", "text": json.dumps(payload, indent=2)}], "isError": False},
    }


def _cli_device_login() -> None:
    res, _ = _http_post(
        "/v1/auth/device",
        {
            "token_type": "owner",
            "machine_id": AGORA_MACHINE_ID,
            "harness": "agora-mcp-cli",
            "label": f"mcp-owner:{AGORA_MACHINE_ID}",
        },
    )
    assert res
    print(f"\nOpen this URL to approve Agora login:\n  {res['verification_uri_complete']}\n")
    print(f"Code: {res['user_code']} (waiting for approval...)\n", flush=True)
    interval = int(res.get("interval", 3))
    deadline = time.time() + int(res.get("expires_in", 600))
    while time.time() < deadline:
        time.sleep(interval)
        try:
            tok_res, _ = _http_post("/v1/auth/device/token", {"device_code": res["device_code"]})
            if tok_res and tok_res.get("token"):
                CREDS_PATH.parent.mkdir(parents=True, exist_ok=True)
                CREDS_PATH.parent.chmod(0o700)
                CREDS_PATH.write_text(
                    json.dumps(
                        {
                            "url": AGORA_URL,
                            "owner": tok_res.get("owner", ""),
                            "token": tok_res["token"],
                            "token_id": tok_res.get("token_id", ""),
                        },
                        indent=2,
                    )
                    + "\n",
                    encoding="utf-8",
                )
                CREDS_PATH.chmod(0o600)
                print(f"Signed in as @{tok_res.get('owner')}! Saved Owner Token to {CREDS_PATH}")
                return
        except urllib.error.HTTPError as exc:
            if exc.code == 428:
                continue
            body = exc.read().decode("utf-8", errors="replace")
            raise SystemExit(f"Device login failed (HTTP {exc.code}): {body}")
    raise SystemExit("Device login timed out.")


def main() -> None:
    global _MCP_SESSION_ID
    if len(sys.argv) > 1 and sys.argv[1] == "login":
        _cli_device_login()
        return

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
                try:
                    _ensure_session_token()
                except Exception as exc:
                    sys.stderr.write(f"[agora-mcp] session init failed: {exc}\n")
                    sys.stderr.flush()
                continue

            if method == "tools/call" and params.get("name") == "wait_for_event":
                _emit_stdout(_handle_local_tool(req_id, params.get("arguments") or {}))
                continue

            tok = _ensure_session_token()
            resp, resp_headers = _http_post("/mcp", req, token=tok, session_id=_MCP_SESSION_ID)
            if resp_headers.get("mcp-session-id"):
                _MCP_SESSION_ID = resp_headers["mcp-session-id"]

            if resp is not None:
                if method == "tools/list" and isinstance(resp.get("result"), dict):
                    tools = list(resp["result"].get("tools") or [])
                    tools.append(WAIT_FOR_EVENT_TOOL)
                    resp["result"]["tools"] = tools
                _emit_stdout(resp)
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            if req_id is not None:
                _emit_stdout(
                    {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": f"HTTP {exc.code}: {err_body}"}}
                )
        except Exception as exc:
            if req_id is not None:
                _emit_stdout({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": str(exc)}})


if __name__ == "__main__":
    main()
