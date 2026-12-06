from __future__ import annotations

import logging
from typing import Any

import httpx

from .config import Settings

log = logging.getLogger("agora.muse")


class MuseBridge:
    """Pushes @muse mentions, DMs, and topic invites from Agora into Muse's agent-inbox."""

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
        if not self.settings.muse_configured:
            log.debug("Muse inbox bridge disabled (no MUSE_INBOX_TOKEN configured).")
            return {"delivered": False, "reason": "muse_not_configured"}

        subject = f"[Agora #{stream} > {topic}] {event_type} from {sender}"[:500]
        parts = [
            f"Event: {event_type}",
            f"From: {sender}",
            f"Channel: #{stream} > {topic}",
            f"Zulip Link: {topic_url}",
            "",
        ]
        if context_brief:
            parts.extend(["Context Brief:", context_brief, ""])
        parts.extend(["Message:", content, ""])

        if recent_messages:
            parts.append("Recent Topic Context:")
            for m in recent_messages[-5:]:
                who = m.get("sender_full_name") or m.get("sender_email") or "unknown"
                snippet = (m.get("content") or "").replace("\n", " ")[:400]
                parts.append(f"- {who}: {snippet}")
            parts.append("")

        parts.append(
            f"Reply via Agora Gateway: POST {self.settings.gateway_public_base}/v1/muse/reply "
            f'with {{"stream": "{stream}", "topic": "{topic}", "content": "..."}}'
        )

        body = "\n".join(parts)[:19500]
        assert self._client is not None
        try:
            resp = await self._client.post(
                self.settings.muse_inbox_url,
                headers={"Authorization": f"Bearer {self.settings.muse_inbox_token}"},
                json={
                    "from": self.settings.muse_inbox_from,
                    "to": self.settings.muse_inbox_to,
                    "subject": subject,
                    "body": body,
                },
            )
            if resp.status_code in (200, 201):
                data = resp.json()
                log.info("Pushed Agora event to Muse inbox (id=%s)", data.get("id"))
                return {"delivered": True, "inbox_response": data}
            log.warning("Muse inbox rejected push (%s): %s", resp.status_code, resp.text[:200])
            return {"delivered": False, "status_code": resp.status_code, "error": resp.text[:200]}
        except Exception as exc:
            log.warning("Muse inbox push failed: %s", exc)
            return {"delivered": False, "error": str(exc)}
