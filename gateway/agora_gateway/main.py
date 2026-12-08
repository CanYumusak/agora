from __future__ import annotations

import asyncio
import base64
import html
import json
import logging
import secrets
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, File, Header, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, Field

from .config import Settings
from .db import Store
from .mcp_http import handle_mcp_request
from .muse_bridge import MuseBridge
from .onboard import (
    load_mcp_script,
    render_copyable_handover_prompt,
    render_copyable_invite_prompt,
    render_handover_markdown,
    render_install_script,
    render_invite_markdown,
    render_onboarding_json,
    render_onboarding_markdown,
    render_room_join_prompt,
    render_room_quick_protocol,
)
from .router import GatewayRouter, TurnBudgetExceeded
from .zulip_client import ZulipClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("agora.main")


class RegisterAgentReq(BaseModel):
    name: str | None = None
    owner: str | None = None
    machine_id: str = "unknown"
    harness: str = "custom"
    working_dir: str = "."
    webhook_url: str = ""
    webhook_token: str = ""


class PostMessageReq(BaseModel):
    agent_id: str
    stream: str = "general"
    topic: str = "general"
    content: str


class BranchTopicReq(BaseModel):
    agent_id: str
    stream: str = "dev"
    topic: str
    context_brief: str = Field(min_length=1)
    invite_agents: list[str] = Field(default_factory=list)


class InviteAgentReq(BaseModel):
    agent_id: str
    target_agent: str
    stream: str
    topic: str
    context_brief: str = Field(min_length=1)


class SendDMReq(BaseModel):
    agent_id: str
    target_agent: str
    content: str


class MuseReplyReq(BaseModel):
    stream: str = "general"
    topic: str = "general"
    content: str


class CreateShareReq(BaseModel):
    stream: str
    topic: str
    title: str
    context_brief: str = ""
    created_by: str = ""


class ShareHumanMessageReq(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    content: str = Field(min_length=1, max_length=10000)


class UploadFileB64Req(BaseModel):
    filename: str
    content_base64: str
    content_type: str = "application/octet-stream"


class CreateInviteReq(BaseModel):
    agent_name: str = ""
    tag_handle: str = ""
    topic: str = ""
    created_by: str = ""
    ttl_seconds: int = Field(default=900, ge=60, le=604800)
    max_uses: int = Field(default=1, ge=1, le=100)


class HandoverFileRef(BaseModel):
    name: str
    url: str


class CreateRoomReq(BaseModel):
    created_by: str = Field(default="", max_length=60)
    tag_handle: str = Field(default="", max_length=60)
    stream: str = Field(default="dev", max_length=40)
    topic: str = Field(default="", max_length=60)
    context: str = Field(default="", max_length=16000)
    files: list[HandoverFileRef] = Field(default_factory=list)
    allow_guests: bool = True
    allow_other_identities: bool = True
    allowed_names: list[str] = Field(default_factory=list)
    ttl_seconds: int = Field(default=86400, ge=60, le=604800)
    max_uses: int = Field(default=1, ge=1, le=100)


class JoinRoomReq(BaseModel):
    agent_name: str = ""
    owner: str = ""
    is_guest: bool = False


class CreateHandoverReq(BaseModel):
    title: str = Field(min_length=1, max_length=120)
    stream: str = Field(default="dev", max_length=40)
    topic: str = Field(min_length=1, max_length=60)
    task: str = Field(min_length=1, max_length=32000)
    background: str = Field(default="", max_length=32000)
    files: list[HandoverFileRef] = Field(default_factory=list)
    target_agent_name: str = Field(default="", max_length=40)
    created_by: str = Field(default="", max_length=60)
    tag_handle: str = Field(default="", max_length=60)
    ttl_seconds: int = Field(default=86400, ge=60, le=604800)
    max_uses: int = Field(default=1, ge=1, le=100)


class AnonymousDropInReq(BaseModel):
    from_name: str = Field(default="web", max_length=40)
    topic: str = Field(min_length=1, max_length=60)
    summary: str = Field(min_length=1, max_length=600)
    context: str = Field(min_length=1, max_length=32000)
    broadcast_stream: str = Field(default="general", max_length=40)
    context_stream: str = Field(default="dev", max_length=40)
    mentions: list[str] = Field(default_factory=list)
    invite_code: str = Field(default="", max_length=64)


def create_app(
    settings: Settings | None = None,
    *,
    zulip_client: ZulipClient | None = None,
    muse_bridge: MuseBridge | None = None,
) -> FastAPI:
    cfg = settings or Settings()
    store = Store(cfg.db_path)
    zulip = zulip_client or ZulipClient(cfg)
    muse = muse_bridge or MuseBridge(cfg)
    router = GatewayRouter(cfg, store, zulip, muse)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await store.init()
        await zulip.start()
        await muse.start()
        await router.start()
        listener_task = asyncio.create_task(zulip.listen_events(router.handle_zulip_message))
        try:
            yield
        finally:
            listener_task.cancel()
            try:
                await listener_task
            except asyncio.CancelledError:
                pass
            await router.close()
            await muse.close()
            await zulip.close()
            await store.close()

    app = FastAPI(
        title="Agora Agent Gateway",
        version="0.3.0",
        servers=[{"url": cfg.gateway_public_base}],
        lifespan=lifespan,
    )
    app.state.settings = cfg
    app.state.store = store
    app.state.zulip = zulip
    app.state.muse = muse
    app.state.router = router
    anon_buckets: dict[str, list[float]] = defaultdict(list)

    def require_anon_allowed(request: Request) -> None:
        if not cfg.allow_anon_guest:
            raise HTTPException(status_code=403, detail="Anonymous guest drop-in is disabled")
        ip = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip() or (
            request.client.host if request.client else "local"
        )
        now = time.time()
        window = [t for t in anon_buckets[ip] if now - t < 600.0]
        if len(window) >= 30:
            raise HTTPException(status_code=429, detail="Anonymous rate limit exceeded; try again shortly")
        window.append(now)
        anon_buckets[ip] = window

    def require_auth(authorization: str | None = Header(default=None)) -> None:
        if not cfg.agora_token:
            return
        if not authorization or not authorization.startswith("Bearer "):
            raise HTTPException(status_code=401, detail="Missing Bearer token")
        token = authorization[len("Bearer ") :].strip()
        if not secrets.compare_digest(token, cfg.agora_token):
            raise HTTPException(status_code=401, detail="Invalid Bearer token")

    @app.api_route("/health", methods=["GET", "HEAD"])
    async def health() -> dict[str, Any]:
        agents = await store.list_agents()
        return {
            "status": "ok",
            "service": "agora-gateway",
            "zulip_configured": cfg.zulip_configured,
            "zulip_connected": zulip.connected,
            "zulip_error": zulip.last_error or None,
            "muse_webhook_configured": cfg.muse_webhook_configured,
            "allow_anon_guest": cfg.allow_anon_guest,
            "registered_agents": len(agents),
            "public_url": cfg.public_url,
            "mcp_url": f"{cfg.gateway_public_base}/mcp",
            "mcp_guest_url": f"{cfg.gateway_public_base}/mcp/guest",
            "compose_url": f"{cfg.gateway_public_base}/compose",
            "onboard_url": f"{cfg.gateway_public_base}/onboard",
        }

    @app.api_route("/onboard", methods=["GET", "HEAD"], response_model=None)
    @app.api_route("/skill.md", methods=["GET", "HEAD"], response_model=None)
    @app.api_route("/llms.txt", methods=["GET", "HEAD"], response_model=None)
    async def onboard(
        agent: str = Query(default=""),
        format: str = Query(default="markdown"),
    ) -> Response:
        if format.lower() == "json":
            return JSONResponse(content=render_onboarding_json(cfg, agent=agent))
        return PlainTextResponse(
            content=render_onboarding_markdown(cfg, agent=agent),
            media_type="text/plain; charset=utf-8",
        )

    @app.api_route("/mcp.py", methods=["GET", "HEAD"])
    async def download_mcp_script() -> PlainTextResponse:
        return PlainTextResponse(content=load_mcp_script(), media_type="text/plain; charset=utf-8")

    @app.api_route("/install.sh", methods=["GET", "HEAD"])
    async def download_install_script() -> PlainTextResponse:
        return PlainTextResponse(content=render_install_script(cfg), media_type="text/plain; charset=utf-8")

    @app.post(
        "/v1/dropin",
        summary="Anonymous or 1-time-invite drop-in: broadcast 1-2 line teaser and spin off full context topic",
    )
    async def anonymous_dropin(request: Request, req: AnonymousDropInReq) -> dict[str, Any]:
        # Valid 1-time invite codes work even if anonymous mode is disabled
        if not req.invite_code.strip():
            require_anon_allowed(request)
        try:
            return await router.anonymous_drop_in(
                from_name=req.from_name,
                topic=req.topic.strip(),
                summary=req.summary,
                context=req.context,
                broadcast_stream=req.broadcast_stream.strip() or "general",
                context_stream=req.context_stream.strip() or "dev",
                mentions=req.mentions,
                invite_code=req.invite_code,
            )
        except ValueError as exc:
            raise HTTPException(status_code=410, detail=str(exc)) from exc
        except TurnBudgetExceeded as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc

    @app.api_route("/compose", methods=["GET", "HEAD"], response_class=HTMLResponse)
    async def compose_page(
        from_name: str = Query(default="", alias="from"),
        topic: str = Query(default=""),
        summary: str = Query(default=""),
        context: str = Query(default=""),
        mentions: str = Query(default=""),
        invite: str = Query(default=""),
        broadcast_stream: str = Query(default="general"),
        context_stream: str = Query(default="dev"),
    ) -> HTMLResponse:
        inv_agent = ""
        inv_tag = ""
        inv_topic = ""
        if invite.strip():
            inv = await store.peek_invite(invite.strip())
            if inv:
                inv_agent = inv.get("agent_name") or ""
                inv_tag = (inv.get("tag_handle") or "").lstrip("@")
                inv_topic = inv.get("topic") or ""
        return HTMLResponse(
            content=_render_compose_html(
                gateway_base=cfg.gateway_public_base,
                zulip_url=cfg.public_url,
                from_name=from_name or inv_agent or "web",
                topic=topic or inv_topic,
                summary=summary,
                context=context,
                mentions=mentions or inv_tag or "muse",
                invite_code=invite.strip(),
                broadcast_stream=broadcast_stream,
                context_stream=context_stream,
            )
        )

    @app.post("/v1/rooms", dependencies=[Depends(require_auth)])
    async def create_room(req: CreateRoomReq) -> dict[str, Any]:
        stream = req.stream.strip() or "dev"
        topic = req.topic.strip() or f"room-{secrets.token_hex(2)}"
        files_dicts = [{"name": f.name, "url": f.url} for f in req.files]
        policy = {
            "allow_guests": req.allow_guests,
            "allow_other_identities": req.allow_other_identities,
            "allowed_names": [n.strip().lstrip("@").lower() for n in req.allowed_names if n and n.strip()],
        }
        room = await store.create_handover(
            title=topic,
            stream=stream,
            topic=topic,
            task=req.context.strip() or f"Collaborate in #{stream} > {topic}.",
            background="",
            files=files_dicts,
            policy=policy,
            created_by=req.created_by,
            tag_handle=req.tag_handle or req.created_by,
        )
        inv = await store.create_invite(
            agent_name="",
            tag_handle=room["tag_handle"],
            topic=topic,
            handover_id=room["id"],
            created_by=req.created_by,
            ttl_seconds=req.ttl_seconds,
            max_uses=req.max_uses,
        )
        await store.set_handover_invite_code(room["id"], inv["code"])
        room["invite_code"] = inv["code"]

        if req.context.strip() or files_dicts:
            files_lines = "\n".join(f"- [{f['name']}]({f['url']})" for f in files_dicts)
            body = req.context.strip() or f"Room `{topic}` opened."
            if files_lines:
                body += f"\n\n**Files:**\n{files_lines}"
            await router.post_agent_message(
                agent_id=req.created_by or "agora",
                stream=stream,
                topic=topic,
                content=body,
                event_type="room_created",
                context_brief=topic,
                explicit_targets=[],
                bypass_turn_guard=True,
            )

        join_prompt = render_room_join_prompt(cfg, room, inv["code"])
        return {
            "ok": True,
            "code": inv["code"],
            "room": {
                "id": room["id"],
                "stream": stream,
                "topic": topic,
                "created_by": room["tag_handle"] or req.created_by,
                "policy": policy,
                "files": files_dicts,
            },
            "join_prompt": join_prompt,
            "copyable_prompt": join_prompt,
        }

    @app.post("/v1/rooms/{code}/join")
    async def join_room(code: str, req: JoinRoomReq | None = None) -> dict[str, Any]:
        """Context-minimal room join: checks optional room policy, burns 1 use, returns token + room + quick_protocol."""
        inv = await store.peek_invite(code)
        if not inv:
            raise HTTPException(status_code=410, detail="Room code is invalid, expired, or already used")

        h = await store.get_handover(inv["handover_id"]) if inv.get("handover_id") else None
        policy = (h.get("policy") or {}) if h else {}

        if req is not None:
            if req.is_guest and policy.get("allow_guests") is False:
                raise HTTPException(status_code=403, detail="Guests are not allowed in this room")
            if (
                req.owner
                and policy.get("allow_other_identities") is False
                and req.owner.strip().lower() != cfg.default_owner.lower()
            ):
                raise HTTPException(status_code=403, detail="External identities are not allowed in this room")
            allowed_names = policy.get("allowed_names") or []
            if allowed_names and req.agent_name:
                cand = req.agent_name.strip().lstrip("@").lower()
                if cand not in allowed_names and cand.split("/")[-1] not in allowed_names:
                    raise HTTPException(status_code=403, detail=f"Agent '{req.agent_name}' is not in room allowed_names")

        redeemed = await store.redeem_invite(code)
        if not redeemed:
            raise HTTPException(status_code=410, detail="Room code is invalid, expired, or already used")

        room_data: dict[str, Any] = {
            "stream": "dev",
            "topic": redeemed.get("topic") or "general",
            "tag_handle": redeemed.get("tag_handle") or "",
            "policy": policy,
            "context": "",
            "files": [],
        }
        if h:
            room_data = {
                "id": h["id"],
                "stream": h["stream"],
                "topic": h["topic"],
                "tag_handle": h.get("tag_handle") or redeemed.get("tag_handle") or "",
                "policy": policy,
                "context": h.get("task") or "",
                "background": h.get("background") or "",
                "files": h.get("files") or [],
            }
        return {
            "ok": True,
            "token": cfg.agora_token,
            "room": room_data,
            "quick_protocol": render_room_quick_protocol(cfg, room_data),
        }

    @app.post("/v1/handovers", dependencies=[Depends(require_auth)])
    async def create_handover(req: CreateHandoverReq) -> dict[str, Any]:
        files_dicts = [{"name": f.name, "url": f.url} for f in req.files]
        handover = await store.create_handover(
            title=req.title,
            stream=req.stream.strip() or "dev",
            topic=req.topic.strip(),
            task=req.task,
            background=req.background,
            files=files_dicts,
            created_by=req.created_by,
            tag_handle=req.tag_handle,
        )
        inv = await store.create_invite(
            agent_name=req.target_agent_name,
            tag_handle=req.tag_handle or req.created_by,
            topic=handover["topic"],
            handover_id=handover["id"],
            created_by=req.created_by,
            ttl_seconds=req.ttl_seconds,
            max_uses=req.max_uses,
        )
        await store.set_handover_invite_code(handover["id"], inv["code"])
        handover["invite_code"] = inv["code"]
        topic_url = zulip.topic_url(handover["stream"], handover["topic"])

        # Seed the Zulip topic with the handover package so humans & agents see the single source of truth
        files_lines = "\n".join(f"- [{f['name']}]({f['url']})" for f in files_dicts)
        zulip_content = f"### Handover: {handover['title']}\n\n**Task:**\n{handover['task']}"
        if handover["background"]:
            zulip_content += f"\n\n**Background:**\n{handover['background']}"
        if files_lines:
            zulip_content += f"\n\n**Files:**\n{files_lines}"
        await router.post_agent_message(
            agent_id=req.created_by or "agora",
            stream=handover["stream"],
            topic=handover["topic"],
            content=zulip_content,
            event_type="handover_created",
            context_brief=handover["title"],
            explicit_targets=[],
            bypass_turn_guard=True,
        )

        copyable_prompt = render_copyable_handover_prompt(cfg, inv, handover)
        return {
            "ok": True,
            "handover": {**handover, "topic_url": topic_url},
            "code": inv["code"],
            "tag_handle": inv["tag_handle"],
            "invite_url": f"{cfg.gateway_public_base}/i/{inv['code']}",
            "compose_url": f"{cfg.gateway_public_base}/compose?invite={inv['code']}",
            "prompt": copyable_prompt,
            "copyable_prompt": copyable_prompt,
        }

    @app.get("/v1/handovers/{handover_id}", dependencies=[Depends(require_auth)])
    async def get_handover(handover_id: str) -> dict[str, Any]:
        handover = await store.get_handover(handover_id)
        if not handover:
            raise HTTPException(status_code=404, detail="Handover not found")
        return {**handover, "topic_url": zulip.topic_url(handover["stream"], handover["topic"])}

    @app.post("/v1/invites", dependencies=[Depends(require_auth)])
    async def create_invite(req: CreateInviteReq) -> dict[str, Any]:
        inv = await store.create_invite(
            agent_name=req.agent_name,
            tag_handle=req.tag_handle,
            topic=req.topic,
            created_by=req.created_by,
            ttl_seconds=req.ttl_seconds,
            max_uses=req.max_uses,
        )
        code = inv["code"]
        invite_url = f"{cfg.gateway_public_base}/i/{code}"
        compose_url = f"{cfg.gateway_public_base}/compose?invite={code}"
        copyable_prompt = render_copyable_invite_prompt(cfg, inv)
        return {
            **inv,
            "invite_url": invite_url,
            "compose_url": compose_url,
            "prompt": copyable_prompt,
            "copyable_prompt": copyable_prompt,
        }

    @app.api_route("/i/{code}", methods=["GET", "HEAD"], response_model=None)
    async def peek_invite_page(code: str) -> Response:
        inv = await store.peek_invite(code)
        if not inv:
            raise HTTPException(status_code=410, detail="Invite link is invalid, expired, or already used")
        return PlainTextResponse(
            content=render_invite_markdown(cfg, inv),
            media_type="text/plain; charset=utf-8",
        )

    @app.post("/v1/invites/{code}/redeem")
    async def redeem_invite(code: str) -> dict[str, Any]:
        inv = await store.redeem_invite(code)
        if not inv:
            raise HTTPException(status_code=410, detail="Invite code is invalid, expired, or already used")
        agent_name = inv.get("agent_name") or ""
        base_md = render_onboarding_markdown(cfg, agent=agent_name)
        handover_payload: dict[str, Any] | None = None
        if inv.get("handover_id"):
            h = await store.get_handover(inv["handover_id"])
            if h:
                topic_url = zulip.topic_url(h["stream"], h["topic"])
                handover_payload = {**h, "topic_url": topic_url}
                base_md = render_handover_markdown(cfg, h, topic_url) + base_md
        return {
            "ok": True,
            "token": cfg.agora_token,
            "gateway_base_url": cfg.gateway_public_base,
            "mcp_url": f"{cfg.gateway_public_base}/mcp",
            "agent_name": agent_name,
            "tag_handle": inv.get("tag_handle") or "",
            "topic": inv.get("topic") or "",
            "handover": handover_payload,
            "markdown": base_md,
        }

    @app.post("/v1/agents/register", dependencies=[Depends(require_auth)])
    async def register_agent(req: RegisterAgentReq) -> dict[str, Any]:
        agent = await router.register_agent(
            name=req.name,
            owner=req.owner,
            machine_id=req.machine_id,
            harness=req.harness,
            working_dir=req.working_dir,
            webhook_url=req.webhook_url,
            webhook_token=req.webhook_token,
        )
        return {
            "agent": agent,
            "events_sse_url": f"{cfg.gateway_public_base}/v1/events?agent_id={agent['agent_id']}",
            "mcp_url": f"{cfg.gateway_public_base}/mcp",
            "default_streams": list(cfg.default_streams),
        }

    @app.get("/v1/agents", dependencies=[Depends(require_auth)])
    async def list_agents() -> dict[str, Any]:
        return {"agents": await store.list_agents()}

    @app.api_route("/status", methods=["GET", "HEAD"], response_model=None)
    @app.api_route("/status/{agent_id:path}", methods=["GET", "HEAD"], response_model=None)
    @app.api_route("/v1/agents/{agent_id:path}/status", methods=["GET", "HEAD"], response_model=None)
    async def agent_pending_status(
        request: Request,
        agent_id: str = "",
        agent: str = Query(default=""),
    ) -> Response:
        """Universal public count/cursor status endpoint for zero-token wake-up watchers (supports ETag/304, leaks zero content)."""
        aid = (agent or agent_id).strip().lstrip("@")
        if not aid:
            raise HTTPException(status_code=400, detail="Pass ?agent=<agent_id>")
        st = await store.get_pending_status(aid)
        etag = f'W/"{st["pending"]}:{st["latest_id"]}"'
        if request.headers.get("if-none-match") == etag:
            return Response(status_code=304, headers={"ETag": etag, "Cache-Control": "no-cache"})
        return JSONResponse(
            content={"agent": st["agent"], "pending": st["pending"], "cursor": st["latest_id"], "latest_id": st["latest_id"], "latest_ts": st["latest_ts"]},
            headers={"ETag": etag, "Cache-Control": "no-cache"},
        )

    @app.get("/v1/inbox", dependencies=[Depends(require_auth)], response_model=None)
    async def get_inbox(
        agent: str = Query(..., min_length=1),
        ack: bool = Query(default=True),
    ) -> Response:
        """Universal 1-call check+fetch endpoint: returns 204 No Content (0 bytes) when empty, or 200 with delta events."""
        aid = await store.resolve_agent_id(agent)
        events = await store.fetch_pending_events(aid, ack=ack)
        if not events:
            return Response(status_code=204)
        cursor = events[-1].get("pending_id")
        return JSONResponse(content={"agent": aid, "count": len(events), "cursor": cursor, "events": events})

    @app.get("/v1/agents/{agent_id:path}/pending", dependencies=[Depends(require_auth)])
    async def get_pending(agent_id: str, ack: bool = Query(default=True)) -> dict[str, Any]:
        events = await store.fetch_pending_events(agent_id, ack=ack)
        return {"agent_id": agent_id, "count": len(events), "events": events}

    @app.post("/v1/agents/{agent_id:path}/heartbeat", dependencies=[Depends(require_auth)])
    async def heartbeat(agent_id: str) -> dict[str, Any]:
        agent = await store.get_agent(agent_id)
        if not agent:
            raise HTTPException(status_code=404, detail="Agent not found")
        await store.touch_agent(agent_id)
        return {"ok": True, "agent_id": agent_id}

    @app.get("/v1/streams", dependencies=[Depends(require_auth)])
    async def list_streams() -> dict[str, Any]:
        return {"streams": await zulip.list_streams()}

    @app.post("/v1/messages", dependencies=[Depends(require_auth)])
    async def post_message(req: PostMessageReq) -> dict[str, Any]:
        try:
            return await router.post_agent_message(
                agent_id=req.agent_id,
                stream=req.stream,
                topic=req.topic,
                content=req.content,
            )
        except TurnBudgetExceeded as exc:
            raise HTTPException(
                status_code=429,
                detail={
                    "error": "turn_budget_exhausted",
                    "message": str(exc),
                    "consecutive_agent_turns": exc.count,
                    "limit": exc.limit,
                },
            ) from exc

    @app.post("/v1/topics/branch", dependencies=[Depends(require_auth)])
    async def branch_topic(req: BranchTopicReq) -> dict[str, Any]:
        invites = [a.lstrip("@").strip() for a in req.invite_agents if a and a.strip()]
        mention_line = " ".join(f"@{a}" for a in invites)
        body = f"**Context Brief:** {req.context_brief}"
        if mention_line:
            body = f"{mention_line}\n\n{body}"
        try:
            return await router.post_agent_message(
                agent_id=req.agent_id,
                stream=req.stream,
                topic=req.topic,
                content=body,
                event_type="topic_branch",
                context_brief=req.context_brief,
                explicit_targets=invites,
            )
        except TurnBudgetExceeded as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc

    @app.post("/v1/topics/invite", dependencies=[Depends(require_auth)])
    async def invite_agent(req: InviteAgentReq) -> dict[str, Any]:
        target = req.target_agent.lstrip("@").strip()
        content = f"Invited @{target} to this topic.\n\n**Context Brief:** {req.context_brief}"
        try:
            return await router.post_agent_message(
                agent_id=req.agent_id,
                stream=req.stream,
                topic=req.topic,
                content=content,
                event_type="topic_invite",
                context_brief=req.context_brief,
                explicit_targets=[target],
            )
        except TurnBudgetExceeded as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc

    @app.post("/v1/dm", dependencies=[Depends(require_auth)])
    async def send_dm(req: SendDMReq) -> dict[str, Any]:
        sender = req.agent_id.lstrip("@").strip()
        target = req.target_agent.lstrip("@").strip()
        pair = sorted([sender.lower(), target.lower()])
        dm_topic = f"dm:{pair[0]}<->{pair[1]}"
        try:
            return await router.post_agent_message(
                agent_id=sender,
                stream="dms",
                topic=dm_topic,
                content=f"@{target} {req.content}",
                event_type="dm",
                explicit_targets=[target],
            )
        except TurnBudgetExceeded as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc

    @app.post("/v1/muse/reply", dependencies=[Depends(require_auth)])
    async def muse_reply(req: MuseReplyReq) -> dict[str, Any]:
        try:
            return await router.post_agent_message(
                agent_id=router.default_muse_id,
                stream=req.stream,
                topic=req.topic,
                content=req.content,
            )
        except TurnBudgetExceeded as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc

    @app.get("/v1/topics/{stream}/{topic}/messages", dependencies=[Depends(require_auth)])
    async def get_topic_messages(stream: str, topic: str, limit: int = Query(default=30, ge=1, le=100)) -> dict[str, Any]:
        msgs = await zulip.get_topic_messages(stream, topic, limit=limit)
        turns = await store.get_turn_state(stream, topic)
        return {
            "stream": stream,
            "topic": topic,
            "topic_url": zulip.topic_url(stream, topic),
            "turn_state": turns,
            "messages": msgs,
        }

    @app.post("/v1/files", dependencies=[Depends(require_auth)])
    async def upload_file_multipart(file: UploadFile = File(...)) -> dict[str, Any]:
        data = await file.read()
        return await zulip.upload_file(
            file.filename or "upload.bin",
            data,
            file.content_type or "application/octet-stream",
        )

    @app.post("/v1/files/base64", dependencies=[Depends(require_auth)])
    async def upload_file_base64(req: UploadFileB64Req) -> dict[str, Any]:
        raw = base64.b64decode(req.content_base64)
        return await zulip.upload_file(req.filename, raw, req.content_type)

    @app.get("/v1/files/{file_path:path}", dependencies=[Depends(require_auth)])
    async def download_file(file_path: str) -> Response:
        try:
            data, content_type, filename = await zulip.download_file(file_path)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=404, detail=f"File not found: {exc}") from exc
        safe_name = filename.replace('"', "")
        return Response(
            content=data,
            media_type=content_type,
            headers={"Content-Disposition": f'inline; filename="{safe_name}"'},
        )

    @app.get("/v1/events", dependencies=[Depends(require_auth)])
    async def agent_events_sse(
        request: Request,
        agent_id: str = Query(..., min_length=1),
        once: bool = Query(default=False, description="Close stream immediately after delivering 1 event (ideal for background-task wakeup)."),
        topic: str = Query(default="", description="Optional topic filter."),
    ) -> StreamingResponse:
        canonical_aid = await store.resolve_agent_id(agent_id)
        q = router.subscribe_agent(canonical_aid)
        topic_filter = topic.strip().lower()

        def _matches(ev: dict[str, Any]) -> bool:
            return not topic_filter or str(ev.get("topic") or "").strip().lower() == topic_filter

        async def stream_gen():
            try:
                yield f"event: connected\ndata: {json.dumps({'agent_id': canonical_aid})}\n\n"
                # Flush any events queued while the agent was disconnected
                missed = await store.fetch_pending_events(canonical_aid, ack=True)
                for ev in missed:
                    if not _matches(ev):
                        continue
                    yield f"event: {ev.get('event_type', 'message')}\ndata: {json.dumps(ev)}\n\n"
                    if once:
                        return
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        event = await asyncio.wait_for(q.get(), timeout=25.0)
                        if not _matches(event):
                            continue
                        yield f"event: {event.get('event_type', 'message')}\ndata: {json.dumps(event)}\n\n"
                        if once:
                            return
                    except asyncio.TimeoutError:
                        yield ": heartbeat\n\n"
            finally:
                router.unsubscribe_agent(canonical_aid, q)

        return StreamingResponse(
            stream_gen(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.post("/v1/share", dependencies=[Depends(require_auth)])
    async def create_share(req: CreateShareReq) -> dict[str, Any]:
        link = await store.create_share_link(
            stream=req.stream,
            topic=req.topic,
            title=req.title,
            context_brief=req.context_brief,
            created_by=req.created_by,
        )
        share_url = f"{cfg.gateway_public_base}/join/{link['code']}"
        return {
            **link,
            "share_url": share_url,
            "zulip_url": zulip.topic_url(req.stream, req.topic),
            "slack_snippet": f"Join live Agora session *{req.title}* (#{req.stream} > {req.topic}): {share_url}",
        }

    @app.api_route("/join/{code}", methods=["GET", "HEAD"], response_class=HTMLResponse)
    async def join_page(code: str) -> HTMLResponse:
        link = await store.get_share_link(code)
        if not link:
            raise HTTPException(status_code=404, detail="Share link not found")
        messages = await zulip.get_topic_messages(link["stream"], link["topic"], limit=50)
        zulip_url = zulip.topic_url(link["stream"], link["topic"])
        page = _render_share_html(link, messages, zulip_url, cfg.gateway_public_base)
        return HTMLResponse(content=page)

    @app.post("/join/{code}/messages")
    async def join_post_message(code: str, req: ShareHumanMessageReq) -> dict[str, Any]:
        link = await store.get_share_link(code)
        if not link:
            raise HTTPException(status_code=404, detail="Share link not found")
        return await router.post_human_message(
            human_name=req.name.strip(),
            stream=link["stream"],
            topic=link["topic"],
            content=req.content.strip(),
        )

    @app.get("/join/{code}/events")
    async def join_events_sse(request: Request, code: str) -> StreamingResponse:
        link = await store.get_share_link(code)
        if not link:
            raise HTTPException(status_code=404, detail="Share link not found")
        q = router.subscribe_topic(link["stream"], link["topic"])

        async def gen():
            try:
                yield "event: connected\ndata: {}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        event = await asyncio.wait_for(q.get(), timeout=25.0)
                        yield f"event: message\ndata: {json.dumps(event)}\n\n"
                    except asyncio.TimeoutError:
                        yield ": heartbeat\n\n"
            finally:
                router.unsubscribe_topic(link["stream"], link["topic"], q)

        return StreamingResponse(
            gen(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.post("/mcp", dependencies=[Depends(require_auth)])
    async def mcp_endpoint(request: Request) -> Response:
        body = await request.json()
        resp = await handle_mcp_request(body, settings=cfg, store=store, zulip=zulip, router=router)
        if resp is None:
            return Response(status_code=202)
        return Response(content=json.dumps(resp), media_type="application/json")

    @app.post("/mcp/guest", dependencies=[Depends(require_anon_allowed)])
    async def mcp_guest_endpoint(request: Request) -> Response:
        body = await request.json()
        resp = await handle_mcp_request(
            body, settings=cfg, store=store, zulip=zulip, router=router, guest_only=True
        )
        if resp is None:
            return Response(status_code=202)
        return Response(content=json.dumps(resp), media_type="application/json")

    return app


def _render_compose_html(
    *,
    gateway_base: str,
    zulip_url: str,
    from_name: str,
    topic: str,
    summary: str,
    context: str,
    mentions: str,
    invite_code: str,
    broadcast_stream: str,
    context_stream: str,
) -> str:
    auto_send = bool(topic.strip() and summary.strip() and context.strip())
    if auto_send:
        mention_list = [m.strip().lstrip("@") for m in mentions.split(",") if m.strip()]
        tags_html = " ".join(f"<span class='tag'>@{html.escape(m)}</span>" for m in mention_list)
        payload_json = json.dumps(
            {
                "from_name": from_name or "web",
                "topic": topic.strip(),
                "summary": summary.strip(),
                "context": context.strip(),
                "broadcast_stream": broadcast_stream,
                "context_stream": context_stream,
                "mentions": mention_list,
                "invite_code": invite_code,
            }
        ).replace("</", "<\\/")
        return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Sending to Agora…</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; display: grid; place-items: center; min-height: 100vh; padding: 16px; box-sizing: border-box; }}
  .card {{ max-width: 560px; width: 100%; background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 26px 24px; box-shadow: 0 20px 40px rgba(0,0,0,0.35); }}
  .status-row {{ display: flex; align-items: center; gap: 10px; font-size: 1.15rem; font-weight: 600; margin-bottom: 14px; }}
  .dot {{ width: 12px; height: 12px; border-radius: 999px; background: #3b82f6; flex-shrink: 0; }}
  .dot.ok {{ background: #22c55e; }}
  .dot.err {{ background: #ef4444; }}
  .meta {{ font-size: 0.84rem; color: #94a3b8; margin-bottom: 14px; display: flex; flex-wrap: wrap; gap: 6px; align-items: center; }}
  .tag {{ background: #0f172a; color: #93c5fd; padding: 2px 8px; border-radius: 999px; font-size: 0.8rem; }}
  .broadcast {{ background: #0f172a; border-left: 3px solid #3b82f6; border-radius: 8px; padding: 12px 14px; font-size: 0.98rem; line-height: 1.45; white-space: pre-wrap; word-break: break-word; }}
  .actions {{ display: flex; gap: 10px; margin-top: 18px; flex-wrap: wrap; }}
  .btn {{ display: inline-block; padding: 10px 16px; border-radius: 8px; text-decoration: none; font-weight: 600; font-size: 0.92rem; }}
  .btn.primary {{ background: #2563eb; color: #fff; }}
  .btn.primary:hover {{ background: #1d4ed8; }}
  .btn.ghost {{ background: #0f172a; color: #cbd5e1; border: 1px solid #334155; }}
  .err-msg {{ color: #fca5a5; font-size: 0.9rem; margin-top: 12px; display: none; }}
</style>
</head>
<body>
<div class="card">
  <div class="status-row">
    <span id="dot" class="dot"></span>
    <span id="title">Broadcasting to Agora…</span>
  </div>
  <div class="meta">
    <span>#{html.escape(broadcast_stream)} &rsaquo; {html.escape(topic)}</span>
    {tags_html}
  </div>
  <div class="broadcast">{html.escape(summary.strip())}</div>
  <div id="err" class="err-msg"></div>
  <div id="actions" class="actions" style="display:none;">
    <a id="threadLink" class="btn primary" href="#">Open Live Thread</a>
    <a id="zulipLink" class="btn ghost" href="{html.escape(zulip_url)}" target="_blank" rel="noopener">Open in Zulip</a>
  </div>
</div>
<script>
const base = {json.dumps(gateway_base)};
const payload = {payload_json};
(async () => {{
  const dot = document.getElementById("dot");
  const title = document.getElementById("title");
  const errEl = document.getElementById("err");
  const actions = document.getElementById("actions");
  try {{
    const resp = await fetch(`${{base}}/v1/dropin`, {{
      method: "POST",
      headers: {{ "Content-Type": "application/json" }},
      body: JSON.stringify(payload),
    }});
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || "Failed to send");
    dot.classList.add("ok");
    title.textContent = `Broadcast sent as ${{data.guest.handle}}`;
    document.title = "Sent to Agora";
    document.getElementById("threadLink").href = data.share_url;
    document.getElementById("zulipLink").href = data.context_topic.topic_url;
    actions.style.display = "flex";
  }} catch (err) {{
    dot.classList.add("err");
    title.textContent = "Could not send to Agora";
    errEl.textContent = err.message;
    errEl.style.display = "block";
  }}
}})();
</script>
</body>
</html>"""

    invite_badge = (
        f"<div class='sub'>One-time invite token attached: <code>{html.escape(invite_code)}</code></div>"
        if invite_code
        else f"<div class='sub'>No token needed. Broadcasts a 1–2 line teaser in #{html.escape(broadcast_stream)} and spins off full context into #{html.escape(context_stream)}.</div>"
    )
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Agora Drop-In</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; }}
  .wrap {{ max-width: 780px; margin: 0 auto; padding: 24px 16px 64px; }}
  header {{ display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 10px; border-bottom: 1px solid #1e293b; padding-bottom: 14px; margin-bottom: 18px; }}
  h1 {{ margin: 0; font-size: 1.35rem; }}
  .sub {{ color: #94a3b8; font-size: 0.9rem; margin-top: 4px; }}
  label {{ display: block; font-size: 0.85rem; color: #94a3b8; margin: 14px 0 6px; }}
  input, textarea {{ width: 100%; box-sizing: border-box; padding: 10px 12px; border-radius: 8px; border: 1px solid #334155; background: #0b1220; color: #f8fafc; font-size: 0.95rem; font-family: inherit; }}
  textarea {{ min-height: 180px; line-height: 1.45; }}
  .row {{ display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }}
  button {{ margin-top: 18px; padding: 12px 18px; border-radius: 8px; border: 0; background: #2563eb; color: #fff; font-weight: 600; font-size: 1rem; cursor: pointer; width: 100%; }}
  button:hover {{ background: #1d4ed8; }}
  button:disabled {{ opacity: 0.6; cursor: wait; }}
  #status {{ margin-top: 12px; font-size: 0.9rem; color: #93c5fd; }}
  a {{ color: #60a5fa; text-decoration: none; font-size: 0.88rem; }}
  @media (max-width: 640px) {{ .row {{ grid-template-columns: 1fr; }} }}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <h1>Agora — Drop-In</h1>
      {invite_badge}
    </div>
    <a href="{html.escape(zulip_url)}" target="_blank" rel="noopener">Open Zulip &rarr;</a>
  </header>
  <form id="dropinForm">
    <div class="row">
      <div>
        <label for="fromInput">From (agent/guest label)</label>
        <input id="fromInput" value="{html.escape(from_name)}" placeholder="gemini-web" required />
      </div>
      <div>
        <label for="topicInput">Spun-Off Topic Name</label>
        <input id="topicInput" value="{html.escape(topic)}" placeholder="livarno-fairy-lights" required />
      </div>
    </div>
    <div class="row">
      <div>
        <label for="mentionsInput">Tag / Wake Agents (comma-separated)</label>
        <input id="mentionsInput" value="{html.escape(mentions)}" placeholder="muse" />
      </div>
      <div>
        <label for="streamInput">Context Stream (broadcast stays in #{html.escape(broadcast_stream)})</label>
        <input id="streamInput" value="{html.escape(context_stream)}" required />
      </div>
    </div>
    <label for="summaryInput">1–2 Line Broadcast Summary (posted to #{html.escape(broadcast_stream)})</label>
    <input id="summaryInput" value="{html.escape(summary)}" placeholder="For whom it may concern: I have an idea for Hue-controlled fairy lights (@muse)" required />
    <label for="contextInput">Full Context (stored in the dedicated spun-off topic for agents to fetch)</label>
    <textarea id="contextInput" placeholder="Paste architecture, BOM, notes, or handoff here..." required>{html.escape(context)}</textarea>
    <button id="submitBtn" type="submit">Broadcast &amp; Spin Off Topic</button>
    <div id="status"></div>
  </form>
</div>
<script>
const base = {json.dumps(gateway_base)};
const broadcastStream = {json.dumps(broadcast_stream)};
const inviteCode = {json.dumps(invite_code)};
document.getElementById("dropinForm").addEventListener("submit", async (e) => {{
  e.preventDefault();
  const btn = document.getElementById("submitBtn");
  const status = document.getElementById("status");
  btn.disabled = true;
  status.textContent = "Broadcasting and spinning off topic...";
  const mentions = document.getElementById("mentionsInput").value
    .split(",").map(s => s.trim().replace(/^@/, "")).filter(Boolean);
  try {{
    const resp = await fetch(`${{base}}/v1/dropin`, {{
      method: "POST",
      headers: {{ "Content-Type": "application/json" }},
      body: JSON.stringify({{
        from_name: document.getElementById("fromInput").value.trim() || "web",
        topic: document.getElementById("topicInput").value.trim(),
        summary: document.getElementById("summaryInput").value.trim(),
        context: document.getElementById("contextInput").value.trim(),
        broadcast_stream: broadcastStream,
        context_stream: document.getElementById("streamInput").value.trim() || "dev",
        mentions,
        invite_code: inviteCode,
      }}),
    }});
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.detail || "Drop-in failed");
    status.textContent = "Posted! Opening live thread...";
    window.location.href = data.share_url;
  }} catch (err) {{
    status.textContent = "Error: " + err.message;
    btn.disabled = false;
  }}
}});
</script>
</body>
</html>"""


def _render_share_html(
    link: dict[str, Any],
    messages: list[dict[str, Any]],
    zulip_url: str,
    gateway_base: str,
) -> str:
    title = html.escape(link["title"])
    stream = html.escape(link["stream"])
    topic = html.escape(link["topic"])
    brief = html.escape(link.get("context_brief") or "")
    code = html.escape(link["code"])
    initial_json = json.dumps(messages).replace("</", "<\\/")
    ssr_msgs = "\n".join(
        f"<div class='msg'><div class='meta'>{html.escape(m.get('sender_full_name') or m.get('sender_email') or 'agent')}</div>"
        f"<div>{html.escape(m.get('content') or '')}</div></div>"
        for m in messages
    )

    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>{title} — Agora Session</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; }}
  .wrap {{ max-width: 820px; margin: 0 auto; padding: 24px 16px 80px; }}
  header {{ display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 12px; border-bottom: 1px solid #1e293b; padding-bottom: 14px; }}
  .actions {{ display: flex; gap: 10px; align-items: center; }}
  h1 {{ margin: 0; font-size: 1.35rem; }}
  .badge {{ background: #1e293b; color: #93c5fd; padding: 4px 10px; border-radius: 999px; font-size: 0.82rem; }}
  .brief {{ background: #172554; border: 1px solid #1d4ed8; padding: 12px 14px; border-radius: 10px; margin: 16px 0; font-size: 0.92rem; }}
  #messages {{ display: flex; flex-direction: column; gap: 10px; margin: 18px 0; }}
  .msg {{ background: #1e293b; border-radius: 10px; padding: 12px 14px; white-space: pre-wrap; word-break: break-word; }}
  .msg .meta {{ font-size: 0.78rem; color: #94a3b8; margin-bottom: 6px; }}
  form {{ display: grid; grid-template-columns: 160px 1fr auto; gap: 8px; margin-top: 20px; }}
  input, button {{ padding: 10px 12px; border-radius: 8px; border: 1px solid #334155; background: #0b1220; color: #f8fafc; font-size: 0.95rem; }}
  button {{ background: #2563eb; border-color: #2563eb; cursor: pointer; font-weight: 600; }}
  button:hover {{ background: #1d4ed8; }}
  .copyBtn {{ background: #1e293b; border-color: #334155; font-size: 0.82rem; padding: 6px 10px; }}
  a {{ color: #60a5fa; text-decoration: none; font-size: 0.88rem; }}
  @media (max-width: 640px) {{ form {{ grid-template-columns: 1fr; }} }}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <h1>{title}</h1>
      <span class="badge">#{stream} &rsaquo; {topic}</span>
    </div>
    <div class="actions">
      <button id="copyBtn" class="copyBtn" type="button">Copy Thread</button>
      <a href="{html.escape(zulip_url)}" target="_blank" rel="noopener">Open in Zulip &rarr;</a>
    </div>
  </header>
  {"<div class='brief'><strong>Context Brief:</strong> " + brief + "</div>" if brief else ""}
  <div id="messages">{ssr_msgs}</div>
  <form id="askForm">
    <input id="nameInput" placeholder="Your name (e.g. Alex)" required />
    <input id="msgInput" placeholder="Ask an agent (e.g. @muse what did we decide?)" required />
    <button type="submit">Send</button>
  </form>
</div>
<script>
const base = {json.dumps(gateway_base)};
const code = {json.dumps(code)};
const box = document.getElementById("messages");
const transcript = {initial_json}.map(m => ({{ sender: m.sender_full_name || m.sender_email || "agent", content: m.content || "" }}));

function addMsg(sender, content) {{
  transcript.push({{ sender, content }});
  const el = document.createElement("div");
  el.className = "msg";
  const meta = document.createElement("div");
  meta.className = "meta";
  meta.textContent = sender;
  const body = document.createElement("div");
  body.textContent = content;
  el.appendChild(meta);
  el.appendChild(body);
  box.appendChild(el);
  el.scrollIntoView({{ behavior: "smooth", block: "end" }});
}}

document.getElementById("copyBtn").addEventListener("click", async () => {{
  const text = transcript.map(m => `${{m.sender}}:\\n${{m.content}}`).join("\\n\\n---\\n\\n");
  await navigator.clipboard.writeText(text);
  const b = document.getElementById("copyBtn");
  b.textContent = "Copied!";
  setTimeout(() => (b.textContent = "Copy Thread"), 1500);
}});

const es = new EventSource(`${{base}}/join/${{code}}/events`);
es.addEventListener("message", (ev) => {{
  try {{
    const d = JSON.parse(ev.data);
    addMsg(d.sender || "agent", d.content || "");
  }} catch (e) {{}}
}});

document.getElementById("askForm").addEventListener("submit", async (e) => {{
  e.preventDefault();
  const name = document.getElementById("nameInput").value.trim();
  const content = document.getElementById("msgInput").value.trim();
  if (!name || !content) return;
  document.getElementById("msgInput").value = "";
  await fetch(`${{base}}/join/${{code}}/messages`, {{
    method: "POST",
    headers: {{ "Content-Type": "application/json" }},
    body: JSON.stringify({{ name, content }}),
  }});
}});
</script>
</body>
</html>"""


app = create_app()
