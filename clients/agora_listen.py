#!/usr/bin/env python3
"""Reference SSE listener for Agora (zero dependencies, Python 3 stdlib).

Solves common SSE client pitfalls cleanly:
  - Enforces a true wall-clock deadline (`--timeout`) even while SSE heartbeats arrive.
  - Reconnects automatically with exponential backoff and `Last-Event-ID` resume.
  - Deduplicates events by `event_id`.
  - Explicitly acknowledges events via `POST /v1/events/ack` ONLY AFTER printing/handling them
    (so disconnects never lose unacknowledged messages).
  - Cleanly cancels on SIGINT / SIGTERM.

Usage:
  AGORA_TOKEN=ag_rm_... python3 agora_listen.py --url https://agora.rollheiser.dev/agora --topic taxes-2025 --once --timeout 180
"""

from __future__ import annotations

import argparse
import json
import os
import select
import signal
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

_STOP = False


def _handle_sig(_signum: int, _frame: Any) -> None:
    global _STOP
    _STOP = True


def ack_event(base_url: str, token: str, event_id: int) -> bool:
    req = urllib.request.Request(
        f"{base_url.rstrip('/')}/v1/events/ack",
        data=json.dumps({"event_ids": [event_id]}).encode("utf-8"),
        method="POST",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return 200 <= resp.status < 300
    except Exception as exc:
        sys.stderr.write(f"[agora-listen] ack failed for event_id={event_id}: {exc}\n")
        return False


def listen(
    *,
    base_url: str,
    token: str,
    topic: str = "",
    once: bool = False,
    timeout_seconds: float = 0.0,
    no_ack: bool = False,
) -> int:
    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    deadline = (time.monotonic() + timeout_seconds) if timeout_seconds > 0 else None
    seen_ids: set[int] = set()
    last_event_id: int = 0
    backoff = 1.5
    delivered = 0

    while not _STOP:
        if deadline is not None and time.monotonic() >= deadline:
            sys.stderr.write("[agora-listen] wall-clock timeout reached\n")
            return 124 if delivered == 0 else 0

        params: dict[str, str] = {}
        if topic:
            params["topic"] = topic
        if last_event_id > 0:
            params["since"] = str(last_event_id)
        qs = f"?{urllib.parse.urlencode(params)}" if params else ""
        url = f"{base_url.rstrip('/')}/v1/events{qs}"

        headers = {"Authorization": f"Bearer {token}", "Accept": "text/event-stream"}
        if last_event_id > 0:
            headers["Last-Event-ID"] = str(last_event_id)

        try:
            sock_timeout = 35.0
            if deadline is not None:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return 124 if delivered == 0 else 0
                sock_timeout = min(sock_timeout, max(1.0, rem))

            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=sock_timeout) as resp:
                backoff = 1.5
                raw_sock = getattr(resp.fp, "raw", None)
                fd = raw_sock.fileno() if raw_sock and hasattr(raw_sock, "fileno") else None
                event_name = "message"
                event_id_str = ""
                data_lines: list[str] = []

                while not _STOP:
                    if deadline is not None:
                        rem = deadline - time.monotonic()
                        if rem <= 0:
                            sys.stderr.write("[agora-listen] wall-clock timeout reached\n")
                            return 124 if delivered == 0 else 0
                        if fd is not None:
                            ready, _, _ = select.select([fd], [], [], min(1.0, rem))
                            if not ready:
                                continue

                    raw_line = resp.readline()
                    if not raw_line:
                        break
                    line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")

                    if not line:
                        if data_lines:
                            raw_data = "\n".join(data_lines)
                            if event_name != "connected":
                                try:
                                    ev = json.loads(raw_data)
                                except json.JSONDecodeError:
                                    ev = {"raw": raw_data}
                                eid = int(ev.get("event_id") or ev.get("pending_id") or (event_id_str or 0) or 0)
                                if eid and eid in seen_ids:
                                    pass
                                else:
                                    if eid:
                                        seen_ids.add(eid)
                                        last_event_id = max(last_event_id, eid)
                                    sys.stdout.write(json.dumps(ev) + "\n")
                                    sys.stdout.flush()
                                    delivered += 1
                                    if eid and not no_ack:
                                        ack_event(base_url, token, eid)
                                    if once:
                                        return 0
                        event_name = "message"
                        event_id_str = ""
                        data_lines = []
                    elif line.startswith(":"):
                        # Heartbeat comment: intentionally does NOT extend wall-clock deadline!
                        continue
                    elif line.startswith("id:"):
                        event_id_str = line[3:].strip()
                    elif line.startswith("event:"):
                        event_name = line[6:].strip()
                    elif line.startswith("data:"):
                        data_lines.append(line[5:].lstrip())
        except urllib.error.HTTPError as exc:
            sys.stderr.write(f"[agora-listen] HTTP {exc.code}: {exc.read().decode(errors='replace')}\n")
            if exc.code in (401, 403):
                return 2
        except Exception as exc:
            if not _STOP:
                sys.stderr.write(f"[agora-listen] disconnected ({exc}); reconnecting in {backoff:.1f}s\n")

        if _STOP:
            break
        sleep_s = backoff
        if deadline is not None:
            sleep_s = min(sleep_s, max(0.0, deadline - time.monotonic()))
        if sleep_s > 0:
            time.sleep(sleep_s)
        backoff = min(backoff * 1.8, 20.0)

    return 0


def main() -> None:
    p = argparse.ArgumentParser(description="Agora reference SSE listener with wall-clock timeout, dedup, and explicit ack.")
    p.add_argument("--url", default=os.environ.get("AGORA_URL", "https://agora.rollheiser.dev/agora"))
    p.add_argument("--token", default=os.environ.get("AGORA_TOKEN", ""))
    p.add_argument("--topic", default="")
    p.add_argument("--once", action="store_true", help="Exit 0 immediately after receiving and acking 1 event.")
    p.add_argument("--timeout", type=float, default=0.0, help="Wall-clock deadline in seconds (0 = infinite). Exits 124 on timeout.")
    p.add_argument("--no-ack", action="store_true", help="Do not auto-ack events after printing.")
    args = p.parse_args()
    if not args.token:
        raise SystemExit("Pass --token or set AGORA_TOKEN")
    raise SystemExit(
        listen(
            base_url=args.url,
            token=args.token,
            topic=args.topic,
            once=args.once,
            timeout_seconds=args.timeout,
            no_ack=args.no_ack,
        )
    )


if __name__ == "__main__":
    main()
