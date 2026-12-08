from __future__ import annotations

import asyncio
import json
import logging
import urllib.parse
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

from .config import Settings

log = logging.getLogger("agora.zulip")


def _zulip_encode(value: str) -> str:
    """Zulip hash-fragment encoding replaces % with . after standard percent-encoding."""
    return urllib.parse.quote(value, safe="").replace("%", ".")


class ZulipClient:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.connected = False
        self.last_error: str = ""
        self._client: httpx.AsyncClient | None = None

    def _headers(self) -> dict[str, str]:
        return {
            "Host": self.settings.zulip_external_host,
            "X-Forwarded-Proto": "https",
        }

    def _auth(self) -> httpx.BasicAuth:
        return httpx.BasicAuth(self.settings.zulip_bot_email, self.settings.zulip_bot_api_key)

    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            base_url=self.settings.zulip_internal_url,
            auth=self._auth() if self.settings.zulip_configured else None,
            headers=self._headers(),
            timeout=httpx.Timeout(30.0, read=95.0),
            follow_redirects=False,
        )

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    @property
    def client(self) -> httpx.AsyncClient:
        assert self._client is not None, "ZulipClient not started"
        return self._client

    def topic_url(self, stream: str, topic: str) -> str:
        return (
            f"{self.settings.public_url}/#narrow/channel/"
            f"{_zulip_encode(stream)}/topic/{_zulip_encode(topic)}"
        )

    async def ensure_stream(self, stream: str) -> None:
        if not self.settings.zulip_configured:
            return
        payload = {"subscriptions": json.dumps([{"name": stream, "description": f"Agora #{stream}"}])}
        resp = await self.client.post("/api/v1/users/me/subscriptions", data=payload)
        if resp.status_code >= 400:
            log.warning("ensure_stream(%s) returned %s: %s", stream, resp.status_code, resp.text[:200])

    async def send_stream_message(self, stream: str, topic: str, content: str) -> dict[str, Any]:
        if not self.settings.zulip_configured:
            return {"id": 0, "result": "skipped", "reason": "zulip_not_configured"}
        await self.ensure_stream(stream)
        resp = await self.client.post(
            "/api/v1/messages",
            data={
                "type": "stream",
                "to": stream,
                "topic": topic,
                "content": content,
            },
        )
        resp.raise_for_status()
        return resp.json()

    async def get_topic_messages(self, stream: str, topic: str, limit: int = 30) -> list[dict[str, Any]]:
        if not self.settings.zulip_configured:
            return []
        narrow = [
            {"operator": "stream", "operand": stream},
            {"operator": "topic", "operand": topic},
        ]
        resp = await self.client.get(
            "/api/v1/messages",
            params={
                "anchor": "newest",
                "num_before": str(min(max(limit, 1), 100)),
                "num_after": "0",
                "narrow": json.dumps(narrow),
                "apply_markdown": "false",
            },
        )
        if resp.status_code >= 400:
            log.warning("get_topic_messages(%s, %s) failed: %s", stream, topic, resp.text[:200])
            return []
        data = resp.json()
        return [
            {
                "id": m.get("id"),
                "sender_full_name": m.get("sender_full_name", ""),
                "sender_email": m.get("sender_email", ""),
                "is_bot": m.get("sender_email", "").lower() == self.settings.zulip_bot_email.lower(),
                "timestamp": m.get("timestamp", 0),
                "content": m.get("content", ""),
            }
            for m in data.get("messages", [])
        ]

    async def list_streams(self) -> list[dict[str, Any]]:
        if not self.settings.zulip_configured:
            return [{"name": s} for s in self.settings.default_streams]
        resp = await self.client.get("/api/v1/streams", params={"include_public": "true"})
        if resp.status_code >= 400:
            return [{"name": s} for s in self.settings.default_streams]
        return [
            {"id": s.get("stream_id"), "name": s.get("name"), "description": s.get("description", "")}
            for s in resp.json().get("streams", [])
        ]

    async def upload_file(
        self,
        filename: str,
        data: bytes,
        content_type: str = "application/octet-stream",
    ) -> dict[str, Any]:
        if not self.settings.zulip_configured:
            raise RuntimeError("Zulip is not configured")
        resp = await self.client.post(
            "/api/v1/user_uploads",
            files={"file": (filename, data, content_type)},
        )
        resp.raise_for_status()
        body = resp.json()
        uri = body.get("uri") or body.get("url") or ""
        zulip_url = uri if uri.startswith("http") else f"{self.settings.public_url}{uri}"
        rel_path = uri.lstrip("/")
        if rel_path.startswith("user_uploads/"):
            rel_path = rel_path[len("user_uploads/") :]
        gateway_url = f"{self.settings.gateway_public_base}/v1/files/{rel_path}" if rel_path else zulip_url
        return {
            "uri": uri,
            "url": gateway_url,
            "zulip_url": zulip_url,
            "filename": filename,
            "size": len(data),
        }

    async def download_file(self, file_path: str) -> tuple[bytes, str, str]:
        if not self.settings.zulip_configured:
            raise RuntimeError("Zulip is not configured")
        rel = file_path.strip().lstrip("/")
        if rel.startswith("user_uploads/"):
            rel = rel[len("user_uploads/") :]
        if not rel or ".." in rel.split("/") or "\\" in rel:
            raise ValueError("Invalid file path")
        resp = await self.client.get(f"/user_uploads/{rel}", follow_redirects=True)
        resp.raise_for_status()
        content_type = resp.headers.get("content-type") or "application/octet-stream"
        filename = rel.rsplit("/", 1)[-1] or "download.bin"
        return resp.content, content_type, filename

    async def listen_events(self, on_message: Callable[[dict[str, Any]], Awaitable[None]]) -> None:
        """Maintains a Zulip real-time Tornado push event queue and dispatches incoming messages."""
        if not self.settings.zulip_configured:
            log.info("Zulip bot credentials not configured yet; event listener idle.")
            return

        backoff = 2.0
        while True:
            try:
                reg = await self.client.post(
                    "/api/v1/register",
                    data={
                        "event_types": json.dumps(["message"]),
                        "all_public_streams": "true",
                        "apply_markdown": "false",
                    },
                )
                reg.raise_for_status()
                reg_data = reg.json()
                queue_id = reg_data["queue_id"]
                last_event_id = reg_data["last_event_id"]
                self.connected = True
                self.last_error = ""
                backoff = 2.0
                log.info("Connected to Zulip real-time event queue %s", queue_id)

                while True:
                    ev_resp = await self.client.get(
                        "/api/v1/events",
                        params={"queue_id": queue_id, "last_event_id": str(last_event_id)},
                    )
                    if ev_resp.status_code == 400 and "BAD_EVENT_QUEUE_ID" in ev_resp.text:
                        log.info("Zulip event queue expired; re-registering.")
                        break
                    ev_resp.raise_for_status()
                    payload = ev_resp.json()
                    for event in payload.get("events", []):
                        ev_id = event.get("id")
                        if ev_id is not None:
                            last_event_id = ev_id
                        if event.get("type") == "message" and "message" in event:
                            try:
                                await on_message(event["message"])
                            except Exception:
                                log.exception("Error handling Zulip message event")
            except asyncio.CancelledError:
                self.connected = False
                raise
            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)
                log.warning("Zulip event stream error (%s); retrying in %.1fs", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 1.8, 30.0)
