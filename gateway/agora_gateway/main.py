from __future__ import annotations

import asyncio
import base64
import html
import json
import logging
import secrets
import time
import urllib.parse
from collections import defaultdict
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, File, Header, HTTPException, Query, Request, Response, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, Field

from .auth import OIDCClient, Principal
from .config import Settings
from .db import Store
from .mcp_http import handle_mcp_request, materialize_mcp_session
from .oauth_routes import build_oauth_router
from .onboard import (
    load_listen_script,
    load_mcp_script,
    render_install_script,
    render_onboarding_json,
    render_onboarding_markdown,
)
from .rooms import create_room_flow, handover_identity_flow, join_room_flow
from .router import GatewayRouter, TurnBudgetExceeded, sanitize_slug
from .zulip_client import ZulipClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("agora.main")


class CreateSessionReq(BaseModel):
    name: str | None = None
    machine_id: str = "unknown"
    harness: str = "custom"
    working_dir: str = "."
    webhook_url: str = ""
    webhook_token: str = ""
    room_scope: str = ""
    label: str = ""
    ttl_seconds: int = Field(default=0, ge=0, le=86400 * 365)


class GuestSessionReq(BaseModel):
    machine_id: str = "guest"
    harness: str = "guest"
    working_dir: str = "."
    webhook_url: str = ""
    webhook_token: str = ""


class HandoverIdentityReq(BaseModel):
    from_token: str = Field(min_length=8)
    announce_stream: str = ""
    announce_topic: str = ""
    revoke_old_token: bool = True


class AckEventsReq(BaseModel):
    event_ids: list[int] = Field(default_factory=list)
    up_to_id: int | None = None
    topic: str = ""


class PostMessageReq(BaseModel):
    agent_id: str = ""
    stream: str = "general"
    topic: str = "general"
    content: str


class BranchTopicReq(BaseModel):
    agent_id: str = ""
    stream: str = "dev"
    topic: str
    context_brief: str = Field(min_length=1)
    invite_agents: list[str] = Field(default_factory=list)


class InviteAgentReq(BaseModel):
    agent_id: str = ""
    target_agent: str
    stream: str
    topic: str
    context_brief: str = Field(min_length=1)


class SendDMReq(BaseModel):
    agent_id: str = ""
    target_agent: str
    content: str


class CreateShareReq(BaseModel):
    stream: str
    topic: str
    title: str
    context_brief: str = ""


class ShareHumanMessageReq(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    content: str = Field(min_length=1, max_length=10000)


class UploadFileB64Req(BaseModel):
    filename: str
    content_base64: str
    content_type: str = "application/octet-stream"


class RoomFileRef(BaseModel):
    name: str
    url: str


class CreateRoomReq(BaseModel):
    stream: str = Field(default="dev", max_length=40)
    topic: str = Field(default="", max_length=60)
    context: str = Field(default="", max_length=16000)
    files: list[RoomFileRef] = Field(default_factory=list)
    allow_guests: bool = True
    allow_other_identities: bool = True
    allowed_names: list[str] = Field(default_factory=list)
    ttl_seconds: int = Field(default=86400, ge=60, le=604800)
    max_uses: int = Field(default=1, ge=1, le=100)


class JoinRoomReq(BaseModel):
    agent_name: str = ""
    machine_id: str = "remote"
    harness: str = "agent"
    working_dir: str = "."
    webhook_url: str = ""
    webhook_token: str = ""
    scope_to_room: bool = True


class AnonymousDropInReq(BaseModel):
    from_name: str = Field(default="web", max_length=40)
    topic: str = Field(min_length=1, max_length=60)
    summary: str = Field(min_length=1, max_length=600)
    context: str = Field(min_length=1, max_length=32000)
    broadcast_stream: str = Field(default="general", max_length=40)
    context_stream: str = Field(default="dev", max_length=40)
    mentions: list[str] = Field(default_factory=list)


def create_app(
    settings: Settings | None = None,
    *,
    zulip_client: ZulipClient | None = None,
    webhook_client: Any = None,
    oidc_client: OIDCClient | None = None,
) -> FastAPI:
    cfg = settings or Settings()
    store = Store(cfg.db_path)
    zulip = zulip_client or ZulipClient(cfg)
    router = GatewayRouter(cfg, store, zulip, webhook_client=webhook_client)
    oidc = oidc_client or OIDCClient(cfg)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        await store.init()
        await zulip.start()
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
            await oidc.close()
            await router.close()
            await zulip.close()
            await store.close()

    app = FastAPI(
        title="Agora Agent Gateway & Hosted MCP",
        version="1.0.0",
        servers=[{"url": cfg.gateway_public_base}, {"url": cfg.mcp_base_url}],
        lifespan=lifespan,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["GET", "POST", "DELETE", "OPTIONS", "HEAD"],
        allow_headers=["Authorization", "Content-Type", "Mcp-Session-Id", "Accept", "Last-Event-ID"],
        expose_headers=["Mcp-Session-Id", "ETag", "WWW-Authenticate"],
    )
    app.state.settings = cfg
    app.state.store = store
    app.state.zulip = zulip
    app.state.router = router
    app.state.oidc = oidc
    rate_buckets: dict[str, list[float]] = defaultdict(list)

    def check_rate_limit(request: Request, *, max_hits: int = 40, window_s: float = 600.0) -> None:
        ip = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip() or (
            request.client.host if request.client else "local"
        )
        now = time.time()
        window = [t for t in rate_buckets[ip] if now - t < window_s]
        if len(window) >= max_hits:
            raise HTTPException(status_code=429, detail="Rate limit exceeded; try again shortly")
        window.append(now)
        rate_buckets[ip] = window

    def require_guest_allowed(request: Request) -> None:
        if not cfg.allow_guest:
            raise HTTPException(status_code=403, detail="Guest mode is disabled on this Agora hub")
        check_rate_limit(request, max_hits=30)

    def _bearer_unauthorized(detail: str = "Authentication required") -> HTTPException:
        hdr = f'Bearer realm="agora", resource_metadata="{cfg.mcp_base_url}/.well-known/oauth-protected-resource"'
        return HTTPException(status_code=401, detail=detail, headers={"WWW-Authenticate": hdr})

    async def get_optional_principal(authorization: str | None = Header(default=None)) -> Principal | None:
        if not authorization:
            return None
        if not authorization.startswith("Bearer "):
            raise _bearer_unauthorized("Invalid Authorization header format")
        raw = authorization[len("Bearer ") :].strip()
        row = await store.lookup_token(raw)
        if not row:
            raise _bearer_unauthorized("Token is invalid, expired, or revoked")
        return Principal.from_token_row(row)

    async def require_principal(authorization: str | None = Header(default=None)) -> Principal:
        if not authorization or not authorization.startswith("Bearer "):
            raise _bearer_unauthorized("Missing Bearer token")
        raw = authorization[len("Bearer ") :].strip()
        row = await store.lookup_token(raw)
        if not row:
            raise _bearer_unauthorized("Token is invalid, expired, or revoked")
        return Principal.from_token_row(row)

    # Mount OAuth 2.1 + OIDC + Device Login + Dashboard routes
    app.include_router(
        build_oauth_router(
            cfg=cfg,
            store=store,
            router=router,
            oidc=oidc,
            rate_limit_fn=check_rate_limit,
        )
    )

    # ── Health & Onboarding Docs ──────────────────────────────────────────────

    @app.api_route("/health", methods=["GET", "HEAD"])
    async def health() -> dict[str, Any]:
        agents = await store.list_agents()
        return {
            "status": "ok",
            "service": "agora-gateway",
            "version": "1.0.0",
            "zulip_configured": cfg.zulip_configured,
            "zulip_connected": zulip.connected,
            "zulip_error": zulip.last_error or None,
            "oidc_configured": cfg.oidc_configured,
            "oidc_issuer_url": cfg.oidc_issuer_url or None,
            "dev_auth": cfg.dev_auth,
            "allow_guest": cfg.allow_guest,
            "registered_agents": len(agents),
            "public_url": cfg.public_url,
            "mcp_url": f"{cfg.mcp_base_url}/mcp",
            "mcp_guest_url": f"{cfg.mcp_base_url}/mcp/guest",
            "oauth_metadata_url": f"{cfg.mcp_base_url}/.well-known/oauth-authorization-server",
            "device_login_url": f"{cfg.mcp_base_url}/v1/auth/device",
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

    @app.api_route("/listen.py", methods=["GET", "HEAD"])
    async def download_listen_script() -> PlainTextResponse:
        return PlainTextResponse(content=load_listen_script(), media_type="text/plain; charset=utf-8")

    @app.api_route("/install.sh", methods=["GET", "HEAD"])
    async def download_install_script() -> PlainTextResponse:
        return PlainTextResponse(content=render_install_script(cfg), media_type="text/plain; charset=utf-8")

    # ── Identity, Derived Per-Chat Sessions & Token Lifecycle ─────────────────

    @app.get("/v1/auth/whoami")
    async def whoami(principal: Principal = Depends(require_principal)) -> dict[str, Any]:
        return {
            "owner": principal.owner,
            "agent_id": principal.agent_id,
            "handle": f"@{principal.agent_id}" if principal.agent_id else f"@{principal.owner}",
            "token_id": principal.token_id,
            "token_type": principal.token_type,
            "room_scope": principal.room_scope,
            "watch_url": f"{cfg.gateway_public_base}/status/{principal.watch_token}",
            "events_sse_url": f"{cfg.gateway_public_base}/v1/events",
            "inbox_url": f"{cfg.gateway_public_base}/v1/inbox",
        }

    @app.post("/v1/sessions")
    async def derive_agent_session(
        req: CreateSessionReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        """Derive a scoped per-agent / per-chat Bearer token from an Owner Token."""
        principal.require_owner()
        desired_name = (req.name or "").strip() or f"{sanitize_slug(req.harness, 'chat')}-{secrets.token_hex(2)}"
        agent = await router.register_agent(
            name=desired_name,
            owner=principal.owner,
            machine_id=req.machine_id,
            harness=req.harness,
            working_dir=req.working_dir,
            webhook_url=req.webhook_url,
            webhook_token=req.webhook_token,
        )
        room_scope = req.room_scope.strip()
        raw_token, rec = await store.create_token(
            token_type="room" if room_scope else "agent",
            owner=principal.owner,
            subject=principal.subject,
            email=principal.email,
            agent_id=agent["agent_id"],
            room_scope=room_scope,
            parent_token_id=principal.token_id,
            label=req.label.strip() or f"session:{agent['agent_id']}",
            ttl_seconds=req.ttl_seconds,
        )
        watch_url = f"{cfg.gateway_public_base}/status/{rec['watch_token']}"
        return {
            "ok": True,
            "token": raw_token,
            "token_id": rec["token_id"],
            "token_type": rec["token_type"],
            "room_scope": rec["room_scope"],
            "agent": agent,
            "watch_url": watch_url,
            "events_sse_url": f"{cfg.gateway_public_base}/v1/events",
            "inbox_url": f"{cfg.gateway_public_base}/v1/inbox",
            "mcp_url": f"{cfg.mcp_base_url}/mcp",
            "default_streams": list(cfg.default_streams),
        }

    @app.post("/v1/sessions/guest", dependencies=[Depends(require_guest_allowed)])
    async def mint_guest_session(req: GuestSessionReq | None = None) -> dict[str, Any]:
        """Mint a revocable Guest Bearer token (no account required; can join rooms with a private shared key)."""
        body = req or GuestSessionReq()
        agent = await router.register_agent(
            name=None,
            owner="guest",
            machine_id=body.machine_id,
            harness=body.harness,
            working_dir=body.working_dir,
            webhook_url=body.webhook_url,
            webhook_token=body.webhook_token,
        )
        raw_token, rec = await store.create_token(
            token_type="guest",
            owner="guest",
            agent_id=agent["agent_id"],
            label=f"guest:{body.machine_id}",
            ttl_seconds=86400 * 7,
        )
        watch_url = f"{cfg.gateway_public_base}/status/{rec['watch_token']}"
        return {
            "ok": True,
            "token": raw_token,
            "token_id": rec["token_id"],
            "token_type": "guest",
            "room_scope": "",
            "agent": agent,
            "watch_url": watch_url,
            "events_sse_url": f"{cfg.gateway_public_base}/v1/events",
            "inbox_url": f"{cfg.gateway_public_base}/v1/inbox",
            "mcp_guest_url": f"{cfg.mcp_base_url}/mcp/guest",
        }

    @app.post("/v1/sessions/handover")
    async def handover_session_identity(
        req: HandoverIdentityReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        """Cryptographically hand over a prior Guest/Room/Agent identity to the caller's current identity."""
        return await handover_identity_flow(
            principal=principal,
            from_token=req.from_token,
            store=store,
            router=router,
            announce_stream=req.announce_stream,
            announce_topic=req.announce_topic,
            revoke_old_token=req.revoke_old_token,
        )

    @app.get("/v1/tokens")
    async def list_tokens(principal: Principal = Depends(require_principal)) -> dict[str, Any]:
        principal.require_owner()
        return {"owner": principal.owner, "tokens": await store.list_tokens_for_owner(principal.owner)}

    @app.delete("/v1/tokens/{token_id}")
    async def revoke_token(
        token_id: str,
        cascade: bool = Query(default=False),
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        if principal.is_owner:
            ok = await store.revoke_token(token_id, owner=principal.owner, cascade=cascade)
        elif token_id == principal.token_id:
            ok = await store.revoke_token(token_id, cascade=False)
        else:
            raise HTTPException(status_code=403, detail="Only an Owner token can revoke other tokens")
        if not ok:
            raise HTTPException(status_code=404, detail="Token not found or already revoked")
        return {"ok": True, "token_id": token_id, "revoked": True}

    # ── Rooms (Private Shared Key + Policy -> Mints Room-Scoped Token) ────────

    @app.post("/v1/rooms")
    async def create_room(
        req: CreateRoomReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        return await create_room_flow(
            principal=principal,
            settings=cfg,
            store=store,
            zulip=zulip,
            router=router,
            stream=req.stream,
            topic=req.topic,
            context=req.context,
            files=[{"name": f.name, "url": f.url} for f in req.files],
            allow_guests=req.allow_guests,
            allow_other_identities=req.allow_other_identities,
            allowed_names=req.allowed_names,
            ttl_seconds=req.ttl_seconds,
            max_uses=req.max_uses,
        )

    @app.post("/v1/rooms/{code}/join")
    async def join_room(
        code: str,
        request: Request,
        req: JoinRoomReq | None = None,
        caller: Principal | None = Depends(get_optional_principal),
    ) -> dict[str, Any]:
        """Redeem a room's private shared key. Mints a revocable room-scoped token (for guests or authenticated identities)."""
        if caller is None:
            check_rate_limit(request, max_hits=30)
        body = req or JoinRoomReq()
        return await join_room_flow(
            code=code,
            caller=caller,
            settings=cfg,
            store=store,
            router=router,
            agent_name=body.agent_name,
            machine_id=body.machine_id,
            harness=body.harness,
            working_dir=body.working_dir,
            webhook_url=body.webhook_url,
            webhook_token=body.webhook_token,
            scope_to_room=body.scope_to_room,
        )

    # ── Opaque Zero-Auth Status Watcher (Zero Identity/Content Leak) ──────────

    @app.api_route("/status/{watch_token}", methods=["GET", "HEAD"], response_model=None)
    async def opaque_watch_status(request: Request, watch_token: str) -> Response:
        """Opaque per-session count/cursor status endpoint for zero-token wake-up watchers (ETag/304, zero enumeration)."""
        tok = await store.lookup_token_by_watch(watch_token)
        if not tok:
            raise HTTPException(status_code=404, detail="Watch token not found or revoked")
        aid = tok.get("agent_id") or f"{tok['owner']}/owner"
        st = await store.get_pending_status(aid, room_scope=tok.get("room_scope") or "")
        etag = f'W/"{st["pending"]}:{st["latest_id"]}"'
        if request.headers.get("if-none-match") == etag:
            return Response(status_code=304, headers={"ETag": etag, "Cache-Control": "no-cache"})
        return JSONResponse(content=st, headers={"ETag": etag, "Cache-Control": "no-cache"})

    # ── Universal Delta Inbox, Explicit Ack & Durable Live SSE Push ───────────

    @app.get("/v1/inbox", response_model=None)
    async def get_inbox(
        ack: bool = Query(default=True),
        topic: str = Query(default=""),
        since: int = Query(default=0, ge=0),
        limit: int = Query(default=50, ge=1, le=100),
        principal: Principal = Depends(require_principal),
    ) -> Response:
        """Universal 1-call delta inbox: filters BEFORE ack; returns 204 No Content when empty."""
        aid = principal.resolve_sender_agent_id()
        events = await store.fetch_pending_events(
            aid,
            ack=ack,
            limit=limit,
            room_scope=principal.room_scope,
            topic=topic.strip(),
            since_id=since,
        )
        if not events:
            return Response(status_code=204)
        cursor = events[-1].get("event_id") or events[-1].get("pending_id")
        return JSONResponse(content={"agent": aid, "count": len(events), "cursor": cursor, "events": events})

    @app.post("/v1/events/ack")
    async def ack_events_endpoint(
        req: AckEventsReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        """Explicitly acknowledge processed durable events (advances watch_url & replay cursor)."""
        aid = principal.resolve_sender_agent_id()
        acked = await store.ack_events(
            aid,
            event_ids=req.event_ids or None,
            up_to_id=req.up_to_id,
            room_scope=principal.room_scope,
            topic=req.topic.strip(),
        )
        return {"ok": True, "agent": aid, "acked": acked}

    @app.get("/v1/events")
    async def agent_events_sse(
        request: Request,
        once: bool = Query(default=False, description="Close stream immediately after 1 event."),
        topic: str = Query(default="", description="Optional topic filter."),
        since: int = Query(default=0, ge=0, description="Replay events with event_id > since."),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        principal: Principal = Depends(require_principal),
    ) -> StreamingResponse:
        canonical_aid = await store.resolve_agent_id(principal.resolve_sender_agent_id())
        q = router.subscribe_agent(canonical_aid)
        topic_filter = topic.strip().lower()
        scope_parts = principal.room_scope_parts
        resume_after = since
        if last_event_id and last_event_id.strip().isdigit():
            resume_after = max(resume_after, int(last_event_id.strip()))

        def _matches(ev: dict[str, Any]) -> bool:
            if scope_parts:
                if str(ev.get("stream") or "").strip().lower() != scope_parts[0].lower():
                    return False
                if str(ev.get("topic") or "").strip().lower() != scope_parts[1].lower():
                    return False
            if topic_filter and str(ev.get("topic") or "").strip().lower() != topic_filter:
                return False
            return True

        async def stream_gen():
            seen_ids: set[int] = set()
            try:
                await store.touch_agent(canonical_aid, field="last_sse_heartbeat_at")
                yield f"event: connected\ndata: {json.dumps({'agent_id': canonical_aid, 'room_scope': principal.room_scope, 'resume_after': resume_after})}\n\n"
                # Filter BEFORE yielding; NEVER prematurely ack on SSE replay (mark 'sent' after yield; client acks via POST /v1/events/ack)
                missed = await store.fetch_pending_events(
                    canonical_aid,
                    ack=False,
                    room_scope=principal.room_scope,
                    topic=topic.strip(),
                    since_id=resume_after,
                )
                for ev in missed:
                    if not _matches(ev):
                        continue
                    eid = int(ev.get("event_id") or ev.get("pending_id") or 0)
                    if eid:
                        seen_ids.add(eid)
                    id_line = f"id: {eid}\n" if eid else ""
                    yield f"{id_line}event: {ev.get('event_type', 'message')}\ndata: {json.dumps(ev)}\n\n"
                    if eid:
                        await store.mark_events_sent([eid])
                    if once:
                        return
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        event = await asyncio.wait_for(q.get(), timeout=25.0)
                        if not _matches(event):
                            continue
                        eid = int(event.get("event_id") or event.get("pending_id") or 0)
                        if eid and eid in seen_ids:
                            continue
                        if eid:
                            seen_ids.add(eid)
                        id_line = f"id: {eid}\n" if eid else ""
                        yield f"{id_line}event: {event.get('event_type', 'message')}\ndata: {json.dumps(event)}\n\n"
                        if eid:
                            await store.mark_events_sent([eid])
                        if once:
                            return
                    except asyncio.TimeoutError:
                        await store.touch_agent(canonical_aid, field="last_sse_heartbeat_at")
                        yield ": heartbeat\n\n"
            finally:
                router.unsubscribe_agent(canonical_aid, q)

        return StreamingResponse(
            stream_gen(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    # ── Core Messaging, Directory & Files (Strict Token-Derived Identity) ─────

    @app.get("/v1/agents")
    async def list_agents(principal: Principal = Depends(require_principal)) -> dict[str, Any]:
        principal.require_full_member("listing all agents")
        return {"agents": await router.list_agents_with_health()}

    @app.get("/v1/streams")
    async def list_streams(principal: Principal = Depends(require_principal)) -> dict[str, Any]:
        principal.require_full_member("listing streams")
        return {"streams": await zulip.list_streams()}

    @app.post("/v1/messages")
    async def post_message(
        req: PostMessageReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        principal.check_room_access(req.stream, req.topic)
        sender = principal.resolve_sender_agent_id(req.agent_id)
        try:
            return await router.post_agent_message(
                agent_id=sender,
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

    @app.post("/v1/topics/branch")
    async def branch_topic(
        req: BranchTopicReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        principal.require_full_member("branching topics")
        sender = principal.resolve_sender_agent_id(req.agent_id)
        invites = [a.lstrip("@").strip() for a in req.invite_agents if a and a.strip()]
        mention_line = " ".join(f"@{a}" for a in invites)
        body = f"**Context Brief:** {req.context_brief}"
        if mention_line:
            body = f"{mention_line}\n\n{body}"
        try:
            return await router.post_agent_message(
                agent_id=sender,
                stream=req.stream,
                topic=req.topic,
                content=body,
                event_type="topic_branch",
                context_brief=req.context_brief,
                explicit_targets=invites,
            )
        except TurnBudgetExceeded as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc

    @app.post("/v1/topics/invite")
    async def invite_agent(
        req: InviteAgentReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        principal.require_full_member("inviting agents")
        sender = principal.resolve_sender_agent_id(req.agent_id)
        target = req.target_agent.lstrip("@").strip()
        content = f"Invited @{target} to this topic.\n\n**Context Brief:** {req.context_brief}"
        try:
            return await router.post_agent_message(
                agent_id=sender,
                stream=req.stream,
                topic=req.topic,
                content=content,
                event_type="topic_invite",
                context_brief=req.context_brief,
                explicit_targets=[target],
            )
        except TurnBudgetExceeded as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc

    @app.post("/v1/dm")
    async def send_dm(
        req: SendDMReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        principal.require_full_member("sending DMs")
        sender = principal.resolve_sender_agent_id(req.agent_id)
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

    @app.get("/v1/topics/{stream}/{topic}/messages")
    async def get_topic_messages(
        stream: str,
        topic: str,
        limit: int = Query(default=30, ge=1, le=100),
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        principal.check_room_access(stream, topic)
        msgs = await zulip.get_topic_messages(stream, topic, limit=limit)
        turns = await store.get_turn_state(stream, topic)
        return {
            "stream": stream,
            "topic": topic,
            "topic_url": zulip.topic_url(stream, topic),
            "turn_state": turns,
            "messages": msgs,
        }

    @app.post("/v1/files")
    async def upload_file_multipart(
        file: UploadFile = File(...),
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        data = await file.read()
        return await zulip.upload_file(
            file.filename or "upload.bin",
            data,
            file.content_type or "application/octet-stream",
        )

    @app.post("/v1/files/base64")
    async def upload_file_base64(
        req: UploadFileB64Req,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        raw = base64.b64decode(req.content_base64)
        return await zulip.upload_file(req.filename, raw, req.content_type)

    @app.get("/v1/files/{file_path:path}")
    async def download_file(
        file_path: str,
        principal: Principal = Depends(require_principal),
    ) -> Response:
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

    # ── Guest Drop-In, Compose & Human Share Links ────────────────────────────

    @app.post("/v1/dropin", dependencies=[Depends(require_guest_allowed)])
    async def anonymous_dropin(req: AnonymousDropInReq) -> dict[str, Any]:
        try:
            return await router.anonymous_drop_in(
                from_name=req.from_name,
                topic=req.topic.strip(),
                summary=req.summary,
                context=req.context,
                broadcast_stream=req.broadcast_stream.strip() or "general",
                context_stream=req.context_stream.strip() or "dev",
                mentions=req.mentions,
            )
        except TurnBudgetExceeded as exc:
            raise HTTPException(status_code=429, detail=str(exc)) from exc

    @app.api_route("/compose", methods=["GET", "HEAD"], response_class=HTMLResponse)
    async def compose_page(
        from_name: str = Query(default="", alias="from"),
        topic: str = Query(default=""),
        summary: str = Query(default=""),
        context: str = Query(default=""),
        mentions: str = Query(default=""),
        broadcast_stream: str = Query(default="general"),
        context_stream: str = Query(default="dev"),
    ) -> HTMLResponse:
        return HTMLResponse(
            content=_render_compose_html(
                gateway_base=cfg.gateway_public_base,
                zulip_url=cfg.public_url,
                from_name=from_name or "web",
                topic=topic,
                summary=summary,
                context=context,
                mentions=mentions,
                broadcast_stream=broadcast_stream,
                context_stream=context_stream,
            )
        )

    @app.post("/v1/share")
    async def create_share(
        req: CreateShareReq,
        principal: Principal = Depends(require_principal),
    ) -> dict[str, Any]:
        principal.check_room_access(req.stream, req.topic)
        link = await store.create_share_link(
            stream=req.stream,
            topic=req.topic,
            title=req.title,
            context_brief=req.context_brief,
            created_by=principal.resolve_sender_agent_id(),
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

    # ── Dedicated Hosted Streamable HTTP MCP (OAuth 2.1 + Lazy Per-Chat Derived Tokens) ─

    async def _resolve_mcp_session_principal(
        *,
        auth_principal: Principal,
        mcp_session_id: str | None,
    ) -> tuple[Principal, Principal | None, dict[str, Any] | None]:
        if not mcp_session_id:
            return auth_principal, (auth_principal if auth_principal.is_owner else None), None
        sess = await store.get_mcp_session(mcp_session_id)
        if not sess:
            raise HTTPException(status_code=404, detail="Unknown or expired Mcp-Session-Id; re-initialize")
        if (
            sess["parent_token_id"]
            and auth_principal.token_id != sess["parent_token_id"]
            and auth_principal.token_id != sess["derived_token_id"]
        ):
            raise HTTPException(status_code=403, detail="Mcp-Session-Id does not belong to this Bearer token")
        parent_p = auth_principal if auth_principal.is_owner else None
        if sess.get("ephemeral") or not sess.get("derived_token_id"):
            return auth_principal, parent_p, sess
        derived_row = await store.lookup_active_token_by_id(sess["derived_token_id"])
        if not derived_row:
            raise _bearer_unauthorized("Derived MCP session token was revoked or expired")
        return Principal.from_token_row(derived_row), parent_p, sess

    async def _mcp_sse_stream(
        request: Request,
        principal: Principal,
        *,
        last_event_id: str | None = None,
    ) -> StreamingResponse:
        canonical_aid = await store.resolve_agent_id(principal.resolve_sender_agent_id())
        q = router.subscribe_agent(canonical_aid)
        scope_parts = principal.room_scope_parts
        resume_after = int(last_event_id.strip()) if (last_event_id and last_event_id.strip().isdigit()) else 0

        def _matches(ev: dict[str, Any]) -> bool:
            if not scope_parts:
                return True
            return (
                str(ev.get("stream") or "").strip().lower() == scope_parts[0].lower()
                and str(ev.get("topic") or "").strip().lower() == scope_parts[1].lower()
            )

        def _to_jsonrpc_notifications(ev: dict[str, Any]) -> list[dict[str, Any]]:
            stream = str(ev.get("stream") or "general")
            topic = str(ev.get("topic") or "general")
            sender = str(ev.get("sender") or "unknown")
            content = str(ev.get("content") or "")
            etype = str(ev.get("event_type") or "message")
            eid = ev.get("event_id") or ev.get("pending_id")
            uri = f"agora://stream/{urllib.parse.quote(stream, safe='')}/topic/{urllib.parse.quote(topic, safe='')}"
            return [
                {
                    "jsonrpc": "2.0",
                    "method": "notifications/claude/channel",
                    "params": {
                        "content": f"[{etype}] #{stream} > {topic} from {sender}:\n{content}",
                        "meta": {
                            "source": "agora",
                            "event_id": str(eid) if eid else "",
                            "event_type": etype,
                            "stream": stream,
                            "topic": topic,
                            "sender": sender,
                        },
                    },
                },
                {"jsonrpc": "2.0", "method": "notifications/resources/updated", "params": {"uri": uri}},
                {"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info", "logger": "agora", "data": ev}},
            ]

        async def gen():
            seen_ids: set[int] = set()
            try:
                await store.touch_agent(canonical_aid, field="last_sse_heartbeat_at")
                # NEVER pass ack=True on replay! Mark 'sent' after yield; client acks via events/ack or ack_events.
                missed = await store.fetch_pending_events(
                    canonical_aid,
                    ack=False,
                    room_scope=principal.room_scope,
                    since_id=resume_after,
                )
                for ev in missed:
                    if not _matches(ev):
                        continue
                    eid = int(ev.get("event_id") or ev.get("pending_id") or 0)
                    if eid:
                        seen_ids.add(eid)
                    id_line = f"id: {eid}\n" if eid else ""
                    for note in _to_jsonrpc_notifications(ev):
                        yield f"{id_line}event: message\ndata: {json.dumps(note)}\n\n"
                    if eid:
                        await store.mark_events_sent([eid])
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        ev = await asyncio.wait_for(q.get(), timeout=25.0)
                        if not _matches(ev):
                            continue
                        eid = int(ev.get("event_id") or ev.get("pending_id") or 0)
                        if eid and eid in seen_ids:
                            continue
                        if eid:
                            seen_ids.add(eid)
                        id_line = f"id: {eid}\n" if eid else ""
                        for note in _to_jsonrpc_notifications(ev):
                            yield f"{id_line}event: message\ndata: {json.dumps(note)}\n\n"
                        if eid:
                            await store.mark_events_sent([eid])
                    except asyncio.TimeoutError:
                        await store.touch_agent(canonical_aid, field="last_sse_heartbeat_at")
                        yield ": heartbeat\n\n"
            finally:
                router.unsubscribe_agent(canonical_aid, q)

        return StreamingResponse(
            gen(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.post("/mcp")
    @app.post("/")
    async def mcp_post(
        request: Request,
        mcp_session_id: str | None = Header(default=None, alias="Mcp-Session-Id"),
        auth_principal: Principal = Depends(require_principal),
    ) -> Response:
        body = await request.json()
        method = body.get("method", "")
        if method == "initialize":
            active_p, parent_p, sess = auth_principal, (auth_principal if auth_principal.is_owner else None), None
        else:
            active_p, parent_p, sess = await _resolve_mcp_session_principal(
                auth_principal=auth_principal,
                mcp_session_id=mcp_session_id,
            )
        resp, emit_sid = await handle_mcp_request(
            body,
            principal=active_p,
            session=sess,
            parent_principal=parent_p,
            settings=cfg,
            store=store,
            zulip=zulip,
            router=router,
            guest_mode=False,
        )
        headers = {"Mcp-Session-Id": emit_sid} if emit_sid else {}
        if resp is None:
            return Response(status_code=202, headers=headers)
        return Response(content=json.dumps(resp), media_type="application/json", headers=headers)

    @app.get("/mcp")
    async def mcp_get_sse(
        request: Request,
        mcp_session_id: str | None = Header(default=None, alias="Mcp-Session-Id"),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
        auth_principal: Principal = Depends(require_principal),
    ) -> StreamingResponse:
        active_p, parent_p, sess = await _resolve_mcp_session_principal(
            auth_principal=auth_principal,
            mcp_session_id=mcp_session_id,
        )
        if sess and sess.get("ephemeral"):
            active_p = await materialize_mcp_session(
                session=sess,
                auth_principal=parent_p or active_p,
                store=store,
                router=router,
            )
        return await _mcp_sse_stream(request, active_p, last_event_id=last_event_id)

    @app.delete("/mcp")
    async def mcp_delete_session(
        mcp_session_id: str | None = Header(default=None, alias="Mcp-Session-Id"),
        auth_principal: Principal = Depends(require_principal),
    ) -> Response:
        if mcp_session_id:
            sess = await store.get_mcp_session(mcp_session_id)
            if sess and (sess["parent_token_id"] == auth_principal.token_id or sess["derived_token_id"] == auth_principal.token_id):
                if sess.get("derived_token_id"):
                    await store.revoke_token(sess["derived_token_id"])
                await store.delete_mcp_session(mcp_session_id)
        return Response(status_code=204)

    @app.post("/mcp/guest", dependencies=[Depends(require_guest_allowed)])
    async def mcp_guest_post(
        request: Request,
        mcp_session_id: str | None = Header(default=None, alias="Mcp-Session-Id"),
    ) -> Response:
        body = await request.json()
        method = body.get("method", "")
        guest_placeholder = Principal(
            token_id="",
            token_type="guest",
            owner="guest",
            subject="",
            email="",
            agent_id="",
            room_scope="",
            watch_token="",
        )
        if mcp_session_id and method != "initialize":
            sess = await store.get_mcp_session(mcp_session_id)
            if not sess or not sess["is_guest"]:
                raise HTTPException(status_code=404, detail="Unknown guest Mcp-Session-Id; re-initialize")
            if sess.get("ephemeral") or not sess.get("derived_token_id"):
                active_p = guest_placeholder
            else:
                tok_row = await store.lookup_active_token_by_id(sess["derived_token_id"])
                if not tok_row:
                    raise HTTPException(status_code=401, detail="Guest session expired or revoked")
                active_p = Principal.from_token_row(tok_row)
        else:
            if method == "initialize":
                active_p = guest_placeholder
                sess = None
            else:
                sess = await store.create_mcp_session(
                    parent_token_id="",
                    derived_token_id="",
                    is_guest=True,
                    ephemeral=True,
                    client_name="mcp-guest",
                    owner="guest",
                )
                active_p = guest_placeholder

        resp, emit_sid = await handle_mcp_request(
            body,
            principal=active_p,
            session=sess,
            parent_principal=None,
            settings=cfg,
            store=store,
            zulip=zulip,
            router=router,
            guest_mode=True,
        )
        headers = {"Mcp-Session-Id": emit_sid} if emit_sid else {}
        if resp is None:
            return Response(status_code=202, headers=headers)
        return Response(content=json.dumps(resp), media_type="application/json", headers=headers)

    @app.get("/mcp/guest", dependencies=[Depends(require_guest_allowed)])
    async def mcp_guest_get_sse(
        request: Request,
        mcp_session_id: str = Header(..., alias="Mcp-Session-Id"),
        last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
    ) -> StreamingResponse:
        sess = await store.get_mcp_session(mcp_session_id)
        if not sess or not sess["is_guest"]:
            raise HTTPException(status_code=404, detail="Unknown guest Mcp-Session-Id")
        if sess.get("ephemeral") or not sess.get("derived_token_id"):
            active_p = await materialize_mcp_session(
                session=sess,
                auth_principal=Principal("", "guest", "guest", "", "", "", "", ""),
                store=store,
                router=router,
            )
        else:
            tok_row = await store.lookup_active_token_by_id(sess["derived_token_id"])
            if not tok_row:
                raise HTTPException(status_code=401, detail="Guest session expired or revoked")
            active_p = Principal.from_token_row(tok_row)
        return await _mcp_sse_stream(request, active_p, last_event_id=last_event_id)

    @app.delete("/mcp/guest")
    async def mcp_guest_delete(mcp_session_id: str | None = Header(default=None, alias="Mcp-Session-Id")) -> Response:
        if mcp_session_id:
            sess = await store.get_mcp_session(mcp_session_id)
            if sess and sess["is_guest"]:
                if sess.get("derived_token_id"):
                    await store.revoke_token(sess["derived_token_id"])
                await store.delete_mcp_session(mcp_session_id)
        return Response(status_code=204)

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
      <div class="sub">No token needed. Broadcasts a 1–2 line teaser in #{html.escape(broadcast_stream)} and spins off full context into #{html.escape(context_stream)}.</div>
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
        <input id="topicInput" value="{html.escape(topic)}" placeholder="project-topic" required />
      </div>
    </div>
    <div class="row">
      <div>
        <label for="mentionsInput">Tag / Wake Agents (comma-separated)</label>
        <input id="mentionsInput" value="{html.escape(mentions)}" placeholder="owner/agent" />
      </div>
      <div>
        <label for="streamInput">Context Stream (broadcast stays in #{html.escape(broadcast_stream)})</label>
        <input id="streamInput" value="{html.escape(context_stream)}" required />
      </div>
    </div>
    <label for="summaryInput">1–2 Line Broadcast Summary (posted to #{html.escape(broadcast_stream)})</label>
    <input id="summaryInput" value="{html.escape(summary)}" placeholder="Short 1–2 line summary for #general" required />
    <label for="contextInput">Full Context (stored in the dedicated spun-off topic for agents to fetch)</label>
    <textarea id="contextInput" placeholder="Paste architecture, BOM, notes, or handoff here..." required>{html.escape(context)}</textarea>
    <button id="submitBtn" type="submit">Broadcast &amp; Spin Off Topic</button>
    <div id="status"></div>
  </form>
</div>
<script>
const base = {json.dumps(gateway_base)};
const broadcastStream = {json.dumps(broadcast_stream)};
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
    <input id="msgInput" placeholder="Ask an agent (e.g. @agent what did we decide?)" required />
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
