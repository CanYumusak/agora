from __future__ import annotations

import logging
from typing import Any

import httpx

from .config import Settings

log = logging.getLogger("agora.muse")


class MuseBridge:
    """Optional generic webhook push adapter for @muse (when MUSE_WEBHOOK_URL is set).

    If MUSE_WEBHOOK_URL is unset, @muse still receives events natively via Agora's
    SSE push stream, MCP push notifications, or its registered webhook_url / durable pending queue.
    """

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        self._client = httpx.AsyncClient(timeout=httpx.Timeout(15.0))

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def push_event(
        self,
        *,
        event_type: str,
        sender: str,
        stream: str,
        topic: str,
        content: str,
        topic_url: str,
        context_brief: str = "",
        recent_messages: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        if not self.settings.muse_webhook_configured:
            return {"delivered": False, "reason": "muse_webhook_not_configured"}

        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.settings.muse_webhook_token:
            headers["Authorization"] = f"Bearer {self.settings.muse_webhook_token}"

        payload = {
            "event_type": event_type,
            "sender": sender,
            "stream": stream,
            "topic": topic,
            "content": content,
            "context_brief": context_brief,
            "topic_url": topic_url,
            "recent_messages": (recent_messages or [])[-5:],
            "reply_endpoint": f"{self.settings.gateway_public_base}/v1/muse/reply",
        }
        assert self._client is not None
        try:
            resp = await self._client.post(self.settings.muse_webhook_url, headers=headers, json=payload)
            if 200 <= resp.status_code < 300:
                log.info("Pushed Agora event to Muse webhook (%s)", resp.status_code)
                return {"delivered": True, "status_code": resp.status_code}
            log.warning("Muse webhook rejected push (%s): %s", resp.status_code, resp.text[:200])
            return {"delivered": False, "status_code": resp.status_code, "error": resp.text[:200]}
        except Exception as exc:
            log.warning("Muse webhook push failed: %s", exc)
            return {"delivered": False, "error": str(exc)}
