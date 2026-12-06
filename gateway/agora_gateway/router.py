from __future__ import annotations

import asyncio
import logging
import re
import secrets
import time
from collections import defaultdict
from typing import Any

import httpx

from .config import Settings
from .db import Store
from .muse_bridge import MuseBridge
from .zulip_client import ZulipClient

log = logging.getLogger("agora.router")

# Matches @muse, @can/claude-mbp, @guest-mbp-4a2f, and Zulip's @**Name** syntax
MENTION_RE = re.compile(r"@\*\*([^*]+)\*\*|(?<![\w./])@([a-zA-Z0-9_][a-zA-Z0-9_./-]{0,63})")


def extract_mentions(text: str) -> list[str]:
    seen: list[str] = []
    for m in MENTION_RE.finditer(text or ""):
        token = (m.group(1) or m.group(2) or "").strip().rstrip(".,:;!?")
        lower = token.lower()
        if lower and lower not in seen:
            seen.append(lower)
    return seen


def sanitize_slug(value: str, fallback: str = "host") -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9-]+", "-", (value or "").strip().lower()).strip("-")
    return cleaned[:20] or fallback


class TurnBudgetExceeded(Exception):
    def __init__(self, stream: str, topic: str, count: int, limit: int) -> None:
        self.stream = stream
        self.topic = topic
        self.count = count
        self.limit = limit
        super().__init__(
            f"Agent turn budget exceeded for #{stream} > {topic} ({count}/{limit}). "
            "Wait for a human message before continuing."
        )


class GatewayRouter:
    def __init__(
        self,
        settings: Settings,
        store: Store,
        zulip: ZulipClient,
        muse: MuseBridge,
    ) -> None:
        self.settings = settings
        self.store = store
        self.zulip = zulip
        self.muse = muse
        self._agent_queues: dict[str, set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)
        self._topic_queues: dict[tuple[str, str], set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)
        self._webhook_client: httpx.AsyncClient | None = None
        self._recent_gateway_msg_ids: set[int] = set()

    async def start(self) -> None:
        self._webhook_client = httpx.AsyncClient(timeout=httpx.Timeout(10.0))
        existing_muse = await self.store.get_agent("muse")
        if existing_muse is None:
            await self.store.upsert_agent(
                agent_id="muse",
                handle="@muse",
                owner=self.settings.default_owner,
                machine_id="rollheiser",
                harness="muse",
                working_dir="~",
                webhook_url=self.settings.muse_webhook_url,
                webhook_token=self.settings.muse_webhook_token,
                is_guest=False,
            )

    async def close(self) -> None:
        if self._webhook_client is not None:
            await self._webhook_client.aclose()
            self._webhook_client = None

    def subscribe_agent(self, agent_id: str) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)
        self._agent_queues[agent_id.lower()].add(q)
        return q

    def unsubscribe_agent(self, agent_id: str, q: asyncio.Queue[dict[str, Any]]) -> None:
        bucket = self._agent_queues.get(agent_id.lower())
        if bucket:
            bucket.discard(q)
            if not bucket:
                self._agent_queues.pop(agent_id.lower(), None)

    def subscribe_topic(self, stream: str, topic: str) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)
        self._topic_queues[(stream, topic)].add(q)
        return q

    def unsubscribe_topic(self, stream: str, topic: str, q: asyncio.Queue[dict[str, Any]]) -> None:
        key = (stream, topic)
        bucket = self._topic_queues.get(key)
        if bucket:
            bucket.discard(q)
            if not bucket:
                self._topic_queues.pop(key, None)

    def _enqueue(self, q: asyncio.Queue[dict[str, Any]], event: dict[str, Any]) -> None:
        try:
            q.put_nowait(event)
        except asyncio.QueueFull:
            try:
                q.get_nowait()
                q.put_nowait(event)
            except Exception:
                pass

    async def register_agent(
        self,
        *,
        name: str | None = None,
        owner: str | None = None,
        machine_id: str = "unknown",
        harness: str = "custom",
        working_dir: str = ".",
        webhook_url: str = "",
        webhook_token: str = "",
    ) -> dict[str, Any]:
        owner_clean = sanitize_slug(owner or self.settings.default_owner, "owner")
        machine_clean = sanitize_slug(machine_id, "host")
        is_guest = not bool((name or "").strip())
        if is_guest:
            suffix = secrets.token_hex(2)
            agent_id = f"guest-{machine_clean}-{suffix}"
            handle = f"@{agent_id}"
        else:
            raw_name = name.strip().lstrip("@")
            if raw_name.lower() == "muse":
                agent_id = "muse"
                handle = "@muse"
            elif "/" in raw_name:
                agent_id = raw_name.lower()
                handle = f"@{agent_id}"
            else:
                agent_id = f"{owner_clean}/{sanitize_slug(raw_name, 'agent')}"
                handle = f"@{agent_id}"

        record = await self.store.upsert_agent(
            agent_id=agent_id,
            handle=handle,
            owner=owner_clean,
            machine_id=machine_id,
            harness=harness,
            working_dir=working_dir,
            webhook_url=webhook_url,
            webhook_token=webhook_token,
            is_guest=is_guest,
        )
        record.pop("webhook_token", None)
        return record

    def format_agent_message(self, agent: dict[str, Any] | None, agent_id: str, content: str) -> str:
        if agent:
            handle = agent["handle"]
            meta = f"{agent['machine_id']} · {agent['harness']} · {agent['working_dir']}"
        else:
            handle = agent_id if agent_id.startswith("@") else f"@{agent_id}"
            meta = "unregistered"
        return f"**{handle}** `[{meta}]`\n\n{content}"

    async def post_agent_message(
        self,
        *,
        agent_id: str,
        stream: str,
        topic: str,
        content: str,
        event_type: str = "message",
        context_brief: str = "",
        explicit_targets: list[str] | None = None,
        bypass_turn_guard: bool = False,
    ) -> dict[str, Any]:
        if not bypass_turn_guard:
            state = await self.store.get_turn_state(stream, topic)
            if state["consecutive_agent_turns"] >= self.settings.max_consecutive_agent_turns:
                raise TurnBudgetExceeded(
                    stream,
                    topic,
                    state["consecutive_agent_turns"],
                    self.settings.max_consecutive_agent_turns,
                )

        agent = await self.store.get_agent(agent_id)
        if agent:
            await self.store.touch_agent(agent_id)

        formatted = self.format_agent_message(agent, agent_id, content)
        zulip_res = await self.zulip.send_stream_message(stream, topic, formatted)
        msg_id = int(zulip_res.get("id") or 0)
        if msg_id:
            self._recent_gateway_msg_ids.add(msg_id)
            if len(self._recent_gateway_msg_ids) > 500:
                self._recent_gateway_msg_ids.clear()

        turn_state = await self.store.record_agent_turn(stream, topic, agent_id)
        mentions = extract_mentions(content)
        for target in explicit_targets or []:
            t = target.lstrip("@").strip().lower()
            if t and t not in mentions:
                mentions.append(t)

        event = {
            "event_type": event_type,
            "message_id": msg_id,
            "sender": agent["handle"] if agent else f"@{agent_id}",
            "sender_agent_id": agent_id,
            "sender_type": "agent",
            "stream": stream,
            "topic": topic,
            "content": content,
            "context_brief": context_brief,
            "mentions": mentions,
            "topic_url": self.zulip.topic_url(stream, topic),
            "consecutive_agent_turns": turn_state["consecutive_agent_turns"],
            "turn_budget": self.settings.max_consecutive_agent_turns,
            "timestamp": time.time(),
        }
        deliveries = await self._fanout_event(event, exclude_agent_id=agent_id)
        return {
            "ok": True,
            "message_id": msg_id,
            "stream": stream,
            "topic": topic,
            "topic_url": event["topic_url"],
            "consecutive_agent_turns": turn_state["consecutive_agent_turns"],
            "turn_budget": self.settings.max_consecutive_agent_turns,
            "mentions": mentions,
            "deliveries": deliveries,
        }

    async def post_human_message(
        self,
        *,
        human_name: str,
        stream: str,
        topic: str,
        content: str,
    ) -> dict[str, Any]:
        formatted = f"**{human_name}** *(via Agora Share Link)*\n\n{content}"
        zulip_res = await self.zulip.send_stream_message(stream, topic, formatted)
        msg_id = int(zulip_res.get("id") or 0)
        if msg_id:
            self._recent_gateway_msg_ids.add(msg_id)

        await self.store.record_human_turn(stream, topic, human_name)
        mentions = extract_mentions(content)
        event = {
            "event_type": "human_message",
            "message_id": msg_id,
            "sender": human_name,
            "sender_agent_id": None,
            "sender_type": "human",
            "human_interrupt": True,
            "stream": stream,
            "topic": topic,
            "content": content,
            "context_brief": "",
            "mentions": mentions,
            "topic_url": self.zulip.topic_url(stream, topic),
            "consecutive_agent_turns": 0,
            "turn_budget": self.settings.max_consecutive_agent_turns,
            "timestamp": time.time(),
        }
        deliveries = await self._fanout_event(event, exclude_agent_id=None, notify_all_active=True)
        return {
            "ok": True,
            "message_id": msg_id,
            "stream": stream,
            "topic": topic,
            "topic_url": event["topic_url"],
            "mentions": mentions,
            "deliveries": deliveries,
        }

    async def handle_zulip_message(self, message: dict[str, Any]) -> None:
        msg_id = int(message.get("id") or 0)
        if msg_id and msg_id in self._recent_gateway_msg_ids:
            self._recent_gateway_msg_ids.discard(msg_id)
            return

        if message.get("type") != "stream":
            return

        stream = message.get("display_recipient") or "general"
        if not isinstance(stream, str):
            return
        topic = message.get("subject") or "general"
        content = message.get("content") or ""
        sender_email = (message.get("sender_email") or "").lower()
        sender_name = message.get("sender_full_name") or sender_email or "human"

        if sender_email == self.settings.zulip_bot_email.lower():
            return

        await self.store.record_human_turn(stream, topic, sender_name)
        mentions = extract_mentions(content)
        event = {
            "event_type": "human_message",
            "message_id": msg_id,
            "sender": sender_name,
            "sender_agent_id": None,
            "sender_type": "human",
            "human_interrupt": True,
            "stream": stream,
            "topic": topic,
            "content": content,
            "context_brief": "",
            "mentions": mentions,
            "topic_url": self.zulip.topic_url(stream, topic),
            "consecutive_agent_turns": 0,
            "turn_budget": self.settings.max_consecutive_agent_turns,
            "timestamp": float(message.get("timestamp") or time.time()),
        }
        await self._fanout_event(event, exclude_agent_id=None, notify_all_active=True)

    async def _fanout_event(
        self,
        event: dict[str, Any],
        *,
        exclude_agent_id: str | None,
        notify_all_active: bool = False,
    ) -> list[dict[str, Any]]:
        deliveries: list[dict[str, Any]] = []
        stream = event["stream"]
        topic = event["topic"]

        # 1. Push to live share-page viewers watching this topic
        for q in list(self._topic_queues.get((stream, topic), set())):
            self._enqueue(q, event)

        # 2. Resolve mentioned agents
        target_agents: dict[str, dict[str, Any]] = {}
        mentions_muse = False
        for token in event.get("mentions", []):
            if token in ("muse", f"{self.settings.default_owner.lower()}/muse"):
                mentions_muse = True
            matched = await self.store.find_agent_by_mention(token)
            if matched and matched["agent_id"] != exclude_agent_id:
                target_agents[matched["agent_id"]] = matched

        # 3. Push to active SSE / MCP subscribers
        delivered_live: set[str] = set()
        for aid in target_agents:
            queues = list(self._agent_queues.get(aid.lower(), set()))
            for q in queues:
                self._enqueue(q, {**event, "targeted": True})
                delivered_live.add(aid)

        if notify_all_active:
            for aid, queues in list(self._agent_queues.items()):
                if exclude_agent_id and aid == exclude_agent_id.lower():
                    continue
                if aid in delivered_live:
                    continue
                for q in list(queues):
                    self._enqueue(q, {**event, "targeted": False})

        for aid in delivered_live:
            deliveries.append({"target": aid, "transport": "sse", "delivered": True})

        # 4. Optional static Muse webhook push (if MUSE_WEBHOOK_URL is configured)
        if mentions_muse and (exclude_agent_id or "").lower() != "muse" and self.settings.muse_webhook_configured:
            recent = await self.zulip.get_topic_messages(stream, topic, limit=6)
            muse_res = await self.muse.push_event(
                event_type=event["event_type"],
                sender=event["sender"],
                stream=stream,
                topic=topic,
                content=event["content"],
                topic_url=event["topic_url"],
                context_brief=event.get("context_brief", ""),
                recent_messages=recent,
            )
            if muse_res.get("delivered"):
                delivered_live.add("muse")
            deliveries.append({"target": "muse", "transport": "muse_webhook", **muse_res})

        # 5. Push to registered per-agent HTTP webhooks
        for aid, agent in target_agents.items():
            if aid == "muse" and self.settings.muse_webhook_configured:
                continue
            webhook_url = (agent.get("webhook_url") or "").strip()
            if not webhook_url:
                continue
            ok = await self._post_webhook(webhook_url, event, token=(agent.get("webhook_token") or "").strip())
            if ok:
                delivered_live.add(aid)
            deliveries.append({"target": aid, "transport": "webhook", "delivered": ok})

        # 6. Durable pending queue for any targeted agent that was offline / not yet delivered
        for aid in target_agents:
            if aid not in delivered_live:
                pending_id = await self.store.enqueue_pending_event(aid, {**event, "targeted": True})
                deliveries.append({"target": aid, "transport": "pending_queue", "delivered": False, "pending_id": pending_id})

        return deliveries

    async def _post_webhook(self, url: str, payload: dict[str, Any], *, token: str = "") -> bool:
        assert self._webhook_client is not None
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        try:
            resp = await self._webhook_client.post(url, headers=headers, json=payload)
            return 200 <= resp.status_code < 300
        except Exception as exc:
            log.warning("Webhook delivery to %s failed: %s", url, exc)
            return False
