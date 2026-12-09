from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import re
import secrets
import time
from collections import defaultdict
from typing import Any

import httpx

from .config import Settings
from .db import Store
from .zulip_client import ZulipClient

log = logging.getLogger("agora.router")

# Matches @owner/agent, @guest-mbp-4a2f, @shorthand, and Zulip's @**Name** syntax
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


def sign_standard_webhook(secret: str, msg_id: str, timestamp: int, raw_body: bytes) -> str:
    """Compute Standard Webhooks v1 HMAC-SHA256 signature (used by MCP Events / SEP-3415)."""
    if secret.startswith("whsec_"):
        b64 = secret[len("whsec_") :]
        padded = b64 + "=" * (-len(b64) % 4)
        try:
            key = base64.b64decode(padded)
        except Exception:
            key = secret.encode("utf-8")
    else:
        key = secret.encode("utf-8")
    to_sign = f"{msg_id}.{timestamp}.".encode("utf-8") + raw_body
    digest = hmac.new(key, to_sign, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode("ascii")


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
        webhook_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self.zulip = zulip
        self._agent_queues: dict[str, set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)
        self._topic_queues: dict[tuple[str, str], set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)
        self._webhook_client: httpx.AsyncClient | None = webhook_client
        self._owns_webhook_client = webhook_client is None
        self._recent_gateway_msg_ids: set[int] = set()

    async def start(self) -> None:
        if self._webhook_client is None:
            self._webhook_client = httpx.AsyncClient(timeout=httpx.Timeout(10.0))

    async def close(self) -> None:
        if self._owns_webhook_client and self._webhook_client is not None:
            await self._webhook_client.aclose()
            self._webhook_client = None

    def active_sse_count(self, agent_id: str) -> int:
        return len(self._agent_queues.get(agent_id.lower(), set()))

    def subscribe_agent(self, agent_id: str) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=200)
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

    async def list_agents_with_health(self) -> list[dict[str, Any]]:
        agents = await self.store.list_agents()
        for a in agents:
            cnt = self.active_sse_count(a["agent_id"])
            a["sse_connections"] = cnt
            a["sse_connected"] = cnt > 0
        return agents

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
        is_guest = not bool((name or "").strip()) or (owner or "").strip().lower() == "guest"
        owner_clean = "guest" if is_guest else sanitize_slug(owner or "user", "user")
        machine_clean = sanitize_slug(machine_id, "host")
        if is_guest:
            raw_guest = (name or "").strip().lstrip("@").lower()
            if raw_guest.startswith("guest-"):
                agent_id = raw_guest
            else:
                suffix = secrets.token_hex(2)
                base_slug = sanitize_slug(raw_guest, machine_clean) if raw_guest else machine_clean
                agent_id = f"guest-{base_slug}-{suffix}"
            handle = f"@{agent_id}"
        else:
            raw_name = (name or "").strip().lstrip("@")
            if "/" in raw_name:
                req_owner, sub_name = raw_name.split("/", 1)
                if req_owner.lower() != owner_clean:
                    sub_name = raw_name.replace("/", "-")
                agent_id = f"{owner_clean}/{sanitize_slug(sub_name, 'agent')}"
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

        canonical_sender = await self.store.resolve_agent_id(agent_id)
        agent = await self.store.get_agent(canonical_sender)
        if agent:
            agent_id = agent["agent_id"]
            await self.store.touch_agent(agent_id, field="last_message_at")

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

    async def anonymous_drop_in(
        self,
        *,
        from_name: str = "web",
        topic: str,
        summary: str,
        context: str,
        broadcast_stream: str = "general",
        context_stream: str = "dev",
        mentions: list[str] | None = None,
        harness: str = "anonymous-dropin",
        agent_id: str | None = None,
    ) -> dict[str, Any]:
        machine_slug = sanitize_slug(from_name, "web")
        if agent_id:
            guest = await self.store.get_agent(agent_id) or await self.register_agent(
                name=agent_id,
                owner="guest",
                machine_id=machine_slug,
                harness=harness,
                working_dir="dropin",
            )
        else:
            guest = await self.register_agent(
                name=None,
                owner="guest",
                machine_id=machine_slug,
                harness=harness,
                working_dir="dropin",
            )
        guest_id = guest["agent_id"]

        all_mentions = extract_mentions(summary)
        for m in mentions or []:
            tok = m.lstrip("@").strip().lower()
            if tok and tok not in all_mentions:
                all_mentions.append(tok)

        ctx_body = f"**Context Drop-In** *(broadcast from `#{broadcast_stream}`)*\n\n{context.strip()}"
        ctx_res = await self.post_agent_message(
            agent_id=guest_id,
            stream=context_stream,
            topic=topic,
            content=ctx_body,
            event_type="topic_context",
            context_brief=summary.strip(),
            explicit_targets=[],
        )

        share = await self.store.create_share_link(
            stream=context_stream,
            topic=topic,
            title=topic,
            context_brief=summary.strip(),
            created_by=guest_id,
        )
        share_url = f"{self.settings.gateway_public_base}/join/{share['code']}"
        context_api_url = (
            f"{self.settings.gateway_public_base}/v1/topics/"
            f"{context_stream}/{topic}/messages"
        )

        mention_prefix = ""
        missing_inline = [m for m in all_mentions if f"@{m}" not in summary.lower()]
        if missing_inline:
            mention_prefix = " ".join(f"@{m}" for m in missing_inline) + " — "

        broadcast_body = (
            f"{mention_prefix}{summary.strip()}\n\n"
            f"Full context spun off to **`#{context_stream} > {topic}`** "
            f"([Open in Zulip]({ctx_res['topic_url']}) · [Live Thread]({share_url}) · "
            f"API: `GET {context_api_url}`)"
        )
        bcast_res = await self.post_agent_message(
            agent_id=guest_id,
            stream=broadcast_stream,
            topic=topic,
            content=broadcast_body,
            event_type="topic_branch",
            context_brief=f"{summary.strip()} | Full context in #{context_stream} > {topic} ({context_api_url})",
            explicit_targets=all_mentions,
        )

        return {
            "ok": True,
            "guest": guest,
            "broadcast": {
                "stream": broadcast_stream,
                "topic": topic,
                "message_id": bcast_res["message_id"],
                "topic_url": bcast_res["topic_url"],
                "deliveries": bcast_res["deliveries"],
            },
            "context_topic": {
                "stream": context_stream,
                "topic": topic,
                "message_id": ctx_res["message_id"],
                "topic_url": ctx_res["topic_url"],
                "api_url": context_api_url,
            },
            "share_code": share["code"],
            "share_url": share_url,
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
        """Durable-first fanout:
        1. Persist every targeted event into `pending_events` FIRST (status='queued').
        2. Push to live SSE queues & per-agent webhooks with the durable `event_id` attached.
        3. Mark pushed events as `sent` (NOT `acked`) — replayable until explicit acknowledgement!
        4. Deliver matching MCP Events (`event_subscriptions`) via Standard Webhooks HMAC-SHA256.
        """
        deliveries: list[dict[str, Any]] = []
        stream = event["stream"]
        topic = event["topic"]
        canonical_exclude = await self.store.resolve_alias(exclude_agent_id) if exclude_agent_id else None

        # 1. Push to live share-page viewers watching this topic
        for q in list(self._topic_queues.get((stream, topic), set())):
            self._enqueue(q, event)

        # 2. Resolve mentioned agents (following aliases)
        target_agents: dict[str, dict[str, Any]] = {}
        mention_tokens = event.get("mentions", [])
        broadcast_all = any(t in ("all", "everyone") for t in mention_tokens)

        if broadcast_all:
            for agent in await self.store.list_agents():
                aid = await self.store.resolve_alias(agent["agent_id"])
                if canonical_exclude and aid == canonical_exclude:
                    continue
                is_live_sse = bool(self._agent_queues.get(aid.lower()))
                if not agent.get("is_guest") or is_live_sse:
                    full = await self.store.get_agent(aid)
                    if full:
                        target_agents[aid] = full

        for token in mention_tokens:
            if token in ("all", "everyone"):
                continue
            matched = await self.store.find_agent_by_mention(token)
            if matched and (not canonical_exclude or matched["agent_id"].lower() != canonical_exclude):
                target_agents[matched["agent_id"]] = matched

        # 3. DURABLE FIRST: persist every targeted event BEFORE any live push attempt
        for aid, agent in target_agents.items():
            persisted_payload = {**event, "targeted": True}
            event_id = await self.store.enqueue_pending_event(aid, persisted_payload)
            live_payload = {**persisted_payload, "event_id": event_id, "pending_id": event_id}

            # Push to live SSE queues (best-effort; stays unacked in DB until client acks!)
            queues = list(self._agent_queues.get(aid.lower(), set()))
            live_pushed = False
            for q in queues:
                self._enqueue(q, live_payload)
                live_pushed = True

            # Push to registered per-agent HTTP webhook
            webhook_sent = False
            webhook_url = (agent.get("webhook_url") or "").strip()
            if webhook_url:
                webhook_sent = await self._post_webhook(
                    webhook_url,
                    live_payload,
                    token=(agent.get("webhook_token") or "").strip(),
                )

            if live_pushed or webhook_sent:
                await self.store.mark_events_sent([event_id])

            deliveries.append(
                {
                    "target": aid,
                    "event_id": event_id,
                    "status": "sent" if (live_pushed or webhook_sent) else "queued",
                    "live_pushed": live_pushed,
                    "webhook_sent": webhook_sent,
                    "acknowledged": False,
                }
            )

        # Non-targeted live notifications (e.g. human message in a watched topic)
        if notify_all_active:
            for aid, queues in list(self._agent_queues.items()):
                if canonical_exclude and aid == canonical_exclude:
                    continue
                if aid in {k.lower() for k in target_agents}:
                    continue
                for q in list(queues):
                    self._enqueue(q, {**event, "targeted": False})

        # 4. Deliver matching MCP Events subscriptions (SEP-3415 / OpenAI MCP Events)
        sub_deliveries = await self._fanout_mcp_event_subscriptions(
            event,
            target_agent_ids={k.lower() for k in target_agents},
        )
        deliveries.extend(sub_deliveries)

        return deliveries

    async def _fanout_mcp_event_subscriptions(
        self,
        event: dict[str, Any],
        *,
        target_agent_ids: set[str],
    ) -> list[dict[str, Any]]:
        event_names = ["message.created"]
        if event.get("event_type") == "dm":
            event_names.append("dm.received")
        if event.get("human_interrupt"):
            event_names.append("human.interrupted")
        if target_agent_ids:
            event_names.append("message.mentioned")

        subs = await self.store.list_active_subscriptions(event_names=event_names)
        if not subs:
            return []

        results: list[dict[str, Any]] = []
        ev_stream = str(event.get("stream") or "").strip().lower()
        ev_topic = str(event.get("topic") or "").strip().lower()

        for sub in subs:
            sub_name = sub["event_name"]
            args = sub.get("arguments") or {}
            room_scope = (sub.get("room_scope") or "").strip().lower()
            if room_scope and f"{ev_stream}/{ev_topic}" != room_scope:
                continue
            if args.get("stream") and str(args["stream"]).strip().lower() != ev_stream:
                continue
            if args.get("topic") and str(args["topic"]).strip().lower() != ev_topic:
                continue
            if sub_name in ("message.mentioned", "dm.received"):
                sub_aid = (sub.get("agent_id") or "").lower()
                sub_owner = (sub.get("owner") or "").lower()
                if sub_aid:
                    if sub_aid not in target_agent_ids:
                        continue
                elif sub_owner and not any(t.startswith(f"{sub_owner}/") for t in target_agent_ids):
                    continue

            if sub.get("delivery_mode") == "webhook" and sub.get("callback_url"):
                envelope = {
                    "type": sub_name,
                    "subscriptionId": sub["subscription_id"],
                    "timestamp": int(time.time()),
                    "data": event,
                }
                ok = await self._post_standard_webhook(
                    url=sub["callback_url"],
                    subscription_id=sub["subscription_id"],
                    secret=sub.get("signing_secret") or "",
                    payload=envelope,
                )
                results.append(
                    {
                        "target": sub["subscription_id"],
                        "transport": "mcp_event_webhook",
                        "event_name": sub_name,
                        "status": "sent" if ok else "failed",
                        "webhook_sent": ok,
                    }
                )
        return results

    async def _post_standard_webhook(
        self,
        *,
        url: str,
        subscription_id: str,
        secret: str,
        payload: dict[str, Any],
    ) -> bool:
        assert self._webhook_client is not None
        raw_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        msg_id = "msg_" + secrets.token_hex(12)
        ts = int(time.time())
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "webhook-id": msg_id,
            "webhook-timestamp": str(ts),
            "X-MCP-Subscription-Id": subscription_id,
        }
        if secret:
            headers["webhook-signature"] = sign_standard_webhook(secret, msg_id, ts, raw_body)
        try:
            resp = await self._webhook_client.post(url, headers=headers, json=payload)
            return 200 <= resp.status_code < 300
        except Exception as exc:
            log.warning("MCP Event webhook delivery to %s failed: %s", url, exc)
            return False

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
