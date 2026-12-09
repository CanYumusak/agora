from __future__ import annotations

import html
import json
import secrets
import time
import urllib.parse
from typing import Any

from fastapi import APIRouter, Form, HTTPException, Query, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from pydantic import BaseModel, Field

from .auth import (
    OIDCClient,
    generate_pkce_pair,
    sign_web_session,
    verify_pkce_s256,
    verify_web_session,
)
from .config import Settings
from .db import Store
from .router import GatewayRouter, sanitize_slug

SESSION_COOKIE = "agora_session"


class DCRRequest(BaseModel):
    client_name: str = "MCP Client"
    redirect_uris: list[str] = Field(min_length=1)
    token_endpoint_auth_method: str = "none"
    grant_types: list[str] = Field(default_factory=lambda: ["authorization_code"])
    response_types: list[str] = Field(default_factory=lambda: ["code"])


class DeviceAuthReq(BaseModel):
    agent_name: str = Field(default="", max_length=60)
    machine_id: str = Field(default="cli", max_length=60)
    harness: str = Field(default="cli", max_length=40)
    working_dir: str = Field(default=".", max_length=200)
    token_type: str = Field(default="agent", pattern="^(agent|owner)$")
    label: str = Field(default="", max_length=100)


class DeviceTokenPollReq(BaseModel):
    device_code: str = Field(min_length=8, max_length=128)


class DevLoginReq(BaseModel):
    owner: str = Field(min_length=1, max_length=40)
    email: str = Field(default="", max_length=120)
    label: str = Field(default="dev-login", max_length=100)


def _safe_next(next_url: str) -> str:
    val = (next_url or "").strip()
    if not val or not val.startswith("/") or val.startswith("//"):
        return "/auth/dashboard"
    return val


def build_oauth_router(
    *,
    cfg: Settings,
    store: Store,
    router: GatewayRouter,
    oidc: OIDCClient,
    rate_limit_fn: Any,
) -> APIRouter:
    r = APIRouter()

    def _web_user(request: Request) -> dict[str, Any] | None:
        return verify_web_session(cfg.session_secret, request.cookies.get(SESSION_COOKIE))

    def _set_web_cookie(request: Request, resp: Response, user: dict[str, Any]) -> None:
        cookie = sign_web_session(
            cfg.session_secret,
            {"owner": user["owner"], "subject": user.get("subject", ""), "email": user.get("email", "")},
        )
        proto = (request.headers.get("x-forwarded-proto") or request.url.scheme or "").split(",")[0].strip().lower()
        resp.set_cookie(
            SESSION_COOKIE,
            cookie,
            httponly=True,
            secure=(proto == "https"),
            samesite="lax",
            max_age=86400 * 7,
            path="/",
        )

    def _callback_url() -> str:
        return f"{cfg.mcp_base_url}/oauth/callback"

    # ── RFC 9728 / RFC 8414 MCP OAuth 2.1 Discovery ───────────────────────────

    @r.api_route("/.well-known/oauth-protected-resource", methods=["GET", "HEAD"])
    @r.api_route("/.well-known/oauth-protected-resource/{resource_path:path}", methods=["GET", "HEAD"])
    async def oauth_protected_resource(resource_path: str = "") -> dict[str, Any]:
        mcp_base = cfg.mcp_base_url
        resource = f"{mcp_base}/{resource_path.lstrip('/')}" if resource_path else f"{mcp_base}/mcp"
        return {
            "resource": resource,
            "authorization_servers": [mcp_base],
            "bearer_methods_supported": ["header"],
            "scopes_supported": ["agora:owner", "agora:agent"],
        }

    @r.api_route("/.well-known/oauth-authorization-server", methods=["GET", "HEAD"])
    @r.api_route("/.well-known/openid-configuration", methods=["GET", "HEAD"])
    async def oauth_authorization_server() -> dict[str, Any]:
        mcp_base = cfg.mcp_base_url
        return {
            "issuer": mcp_base,
            "authorization_endpoint": f"{mcp_base}/oauth/authorize",
            "token_endpoint": f"{mcp_base}/oauth/token",
            "registration_endpoint": f"{mcp_base}/oauth/register",
            "device_authorization_endpoint": f"{mcp_base}/v1/auth/device",
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "urn:ietf:params:oauth:grant-type:device_code"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["none", "client_secret_post"],
            "scopes_supported": ["agora:owner", "agora:agent"],
        }

    # ── RFC 7591 Dynamic Client Registration ──────────────────────────────────

    @r.post("/oauth/register", status_code=201)
    async def oauth_register(request: Request, req: DCRRequest) -> dict[str, Any]:
        rate_limit_fn(request)
        cleaned_uris = [u.strip() for u in req.redirect_uris if u and u.strip()]
        if not cleaned_uris:
            raise HTTPException(status_code=400, detail="redirect_uris must be non-empty")
        for u in cleaned_uris:
            parsed = urllib.parse.urlparse(u)
            if parsed.scheme not in ("http", "https") and not parsed.scheme:
                raise HTTPException(status_code=400, detail=f"Invalid redirect_uri: {u}")
        client = await store.register_oauth_client(
            client_name=req.client_name,
            redirect_uris=cleaned_uris,
            token_endpoint_auth_method="none",
        )
        return {
            "client_id": client["client_id"],
            "client_name": client["client_name"],
            "redirect_uris": client["redirect_uris"],
            "grant_types": ["authorization_code"],
            "response_types": ["code"],
            "token_endpoint_auth_method": "none",
            "client_id_issued_at": int(client["created_at"]),
        }

    # ── OAuth 2.1 Authorization Endpoint (Bridges to OIDC or Dev Auth) ────────

    @r.get("/oauth/authorize", response_model=None)
    async def oauth_authorize(
        response_type: str = Query(...),
        client_id: str = Query(...),
        redirect_uri: str = Query(...),
        state: str = Query(default=""),
        code_challenge: str = Query(...),
        code_challenge_method: str = Query(default="S256"),
        scope: str = Query(default="agora:owner"),
    ) -> Response:
        if response_type != "code":
            raise HTTPException(status_code=400, detail="Only response_type=code is supported")
        if code_challenge_method != "S256":
            raise HTTPException(status_code=400, detail="PKCE code_challenge_method=S256 is required")
        client = await store.get_oauth_client(client_id)
        if not client:
            raise HTTPException(status_code=400, detail="Unknown client_id; register via POST /oauth/register first")
        if redirect_uri not in client["redirect_uris"]:
            raise HTTPException(status_code=400, detail="redirect_uri not registered for this client_id")

        if cfg.oidc_configured:
            up_verifier, up_challenge = generate_pkce_pair()
            nonce = secrets.token_urlsafe(16)
            upstream_state = await store.put_oauth_state(
                "mcp_oidc",
                {
                    "client_id": client_id,
                    "client_name": client["client_name"],
                    "redirect_uri": redirect_uri,
                    "client_state": state,
                    "code_challenge": code_challenge,
                    "scope": scope,
                    "up_verifier": up_verifier,
                    "nonce": nonce,
                },
                ttl_seconds=600,
            )
            url = await oidc.build_authorize_url(
                redirect_uri=_callback_url(),
                state=upstream_state,
                nonce=nonce,
                code_challenge=up_challenge,
            )
            return RedirectResponse(url=url, status_code=302)

        if cfg.dev_auth:
            dev_state = await store.put_oauth_state(
                "mcp_dev",
                {
                    "client_id": client_id,
                    "client_name": client["client_name"],
                    "redirect_uri": redirect_uri,
                    "client_state": state,
                    "code_challenge": code_challenge,
                    "scope": scope,
                },
                ttl_seconds=600,
            )
            return HTMLResponse(_render_dev_authorize_html(dev_state, client["client_name"], cfg.mcp_base_url))

        raise HTTPException(status_code=503, detail="OIDC_ISSUER_URL / OIDC_CLIENT_ID not configured")

    @r.post("/oauth/dev-authorize", response_model=None)
    async def oauth_dev_authorize(
        dev_state: str = Form(...),
        owner: str = Form(...),
    ) -> Response:
        if not cfg.dev_auth:
            raise HTTPException(status_code=403, detail="Dev auth is disabled")
        pending = await store.pop_oauth_state(dev_state, "mcp_dev")
        if not pending:
            raise HTTPException(status_code=400, detail="Authorization request expired; retry from MCP client")
        clean_owner = sanitize_slug(owner, "user")
        auth_code = await store.put_oauth_state(
            "mcp_code",
            {
                "client_id": pending["client_id"],
                "client_name": pending["client_name"],
                "redirect_uri": pending["redirect_uri"],
                "code_challenge": pending["code_challenge"],
                "owner": clean_owner,
                "subject": f"dev:{clean_owner}",
                "email": f"{clean_owner}@local.dev",
            },
            ttl_seconds=300,
        )
        params = {"code": auth_code}
        if pending.get("client_state"):
            params["state"] = pending["client_state"]
        sep = "&" if "?" in pending["redirect_uri"] else "?"
        return RedirectResponse(url=f"{pending['redirect_uri']}{sep}{urllib.parse.urlencode(params)}", status_code=302)

    @r.get("/oauth/callback", response_model=None)
    async def oauth_callback(
        request: Request,
        code: str = Query(default=""),
        state: str = Query(default=""),
        error: str = Query(default=""),
    ) -> Response:
        if error:
            raise HTTPException(status_code=400, detail=f"OIDC provider returned error: {error}")
        if not code or not state:
            raise HTTPException(status_code=400, detail="Missing code or state")

        mcp_pending = await store.pop_oauth_state(state, "mcp_oidc")
        if mcp_pending:
            try:
                identity = await oidc.exchange_and_verify(
                    code=code,
                    redirect_uri=_callback_url(),
                    code_verifier=mcp_pending["up_verifier"],
                    expected_nonce=mcp_pending["nonce"],
                )
            except Exception as exc:
                raise HTTPException(status_code=401, detail=f"OIDC verification failed: {exc}") from exc

            auth_code = await store.put_oauth_state(
                "mcp_code",
                {
                    "client_id": mcp_pending["client_id"],
                    "client_name": mcp_pending["client_name"],
                    "redirect_uri": mcp_pending["redirect_uri"],
                    "code_challenge": mcp_pending["code_challenge"],
                    "owner": identity["owner"],
                    "subject": identity["subject"],
                    "email": identity["email"],
                },
                ttl_seconds=300,
            )
            params = {"code": auth_code}
            if mcp_pending.get("client_state"):
                params["state"] = mcp_pending["client_state"]
            sep = "&" if "?" in mcp_pending["redirect_uri"] else "?"
            return RedirectResponse(url=f"{mcp_pending['redirect_uri']}{sep}{urllib.parse.urlencode(params)}", status_code=302)

        web_pending = await store.pop_oauth_state(state, "web_oidc")
        if web_pending:
            try:
                identity = await oidc.exchange_and_verify(
                    code=code,
                    redirect_uri=_callback_url(),
                    code_verifier=web_pending["up_verifier"],
                    expected_nonce=web_pending["nonce"],
                )
            except Exception as exc:
                raise HTTPException(status_code=401, detail=f"OIDC verification failed: {exc}") from exc

            resp = RedirectResponse(url=_safe_next(web_pending.get("next", "/auth/dashboard")), status_code=302)
            _set_web_cookie(request, resp, identity)
            return resp

        raise HTTPException(status_code=400, detail="Invalid or expired OAuth state")

    @r.post("/oauth/token")
    async def oauth_token(request: Request) -> JSONResponse:
        content_type = (request.headers.get("content-type") or "").lower()
        if "application/json" in content_type:
            form_data = await request.json()
        else:
            parsed = await request.form()
            form_data = {k: str(v) for k, v in parsed.items()}

        grant_type = str(form_data.get("grant_type") or "")
        if grant_type != "authorization_code":
            return JSONResponse(status_code=400, content={"error": "unsupported_grant_type"})

        code = str(form_data.get("code") or "")
        client_id = str(form_data.get("client_id") or "")
        redirect_uri = str(form_data.get("redirect_uri") or "")
        code_verifier = str(form_data.get("code_verifier") or "")

        issued = await store.pop_oauth_state(code, "mcp_code")
        if not issued:
            return JSONResponse(status_code=400, content={"error": "invalid_grant", "error_description": "Code invalid or expired"})
        if client_id and client_id != issued["client_id"]:
            return JSONResponse(status_code=400, content={"error": "invalid_grant", "error_description": "client_id mismatch"})
        if redirect_uri and redirect_uri != issued["redirect_uri"]:
            return JSONResponse(status_code=400, content={"error": "invalid_grant", "error_description": "redirect_uri mismatch"})
        if not verify_pkce_s256(code_verifier, issued["code_challenge"]):
            return JSONResponse(status_code=400, content={"error": "invalid_grant", "error_description": "PKCE verification failed"})

        raw_token, rec = await store.create_token(
            token_type="owner",
            owner=issued["owner"],
            subject=issued["subject"],
            email=issued["email"],
            label=f"mcp-oauth:{issued.get('client_name') or 'client'}",
        )
        return JSONResponse(
            content={
                "access_token": raw_token,
                "token_type": "Bearer",
                "scope": "agora:owner",
                "owner": rec["owner"],
                "token_id": rec["token_id"],
            },
            headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
        )

    # ── Universal Device Login Flow (CLI / VPS / Headless Agents) ─────────────

    @r.post("/v1/auth/device")
    async def start_device_login(request: Request, req: DeviceAuthReq | None = None) -> dict[str, Any]:
        rate_limit_fn(request)
        body = req or DeviceAuthReq()
        dc = await store.create_device_code(
            {
                "agent_name": body.agent_name.strip(),
                "machine_id": body.machine_id.strip() or "cli",
                "harness": body.harness.strip() or "cli",
                "working_dir": body.working_dir.strip() or ".",
                "token_type": body.token_type,
                "label": body.label.strip() or f"device:{body.agent_name or body.harness}",
            },
            ttl_seconds=600,
        )
        verify_base = f"{cfg.mcp_base_url}/auth/device"
        return {
            "device_code": dc["device_code"],
            "user_code": dc["user_code"],
            "verification_uri": verify_base,
            "verification_uri_complete": f"{verify_base}?code={urllib.parse.quote(dc['user_code'])}",
            "expires_in": dc["expires_in"],
            "interval": 3,
        }

    @r.post("/v1/auth/device/token")
    async def poll_device_token(req: DeviceTokenPollReq) -> Response:
        dc = await store.get_device_code(req.device_code)
        if not dc:
            return JSONResponse(status_code=400, content={"error": "invalid_grant", "detail": "Unknown device_code"})
        if float(dc["expires_at"]) < time.time():
            return JSONResponse(status_code=400, content={"error": "expired_token"})
        if dc["status"] == "pending":
            return JSONResponse(status_code=428, content={"error": "authorization_pending"})
        if dc["status"] == "denied":
            return JSONResponse(status_code=403, content={"error": "access_denied"})
        if dc["status"] == "consumed":
            return JSONResponse(status_code=400, content={"error": "invalid_grant", "detail": "Already redeemed"})

        consumed = await store.consume_device_code(req.device_code)
        if not consumed:
            return JSONResponse(status_code=400, content={"error": "invalid_grant"})

        owner = consumed["approved_owner"]
        subject = consumed["approved_subject"]
        email = consumed["approved_email"]
        requested = consumed["requested"]
        token_type = requested.get("token_type") or "agent"

        if token_type == "owner":
            raw_token, rec = await store.create_token(
                token_type="owner",
                owner=owner,
                subject=subject,
                email=email,
                label=requested.get("label") or "device-owner",
            )
            return JSONResponse(
                content={
                    "ok": True,
                    "access_token": raw_token,
                    "token": raw_token,
                    "token_type": "owner",
                    "token_id": rec["token_id"],
                    "owner": owner,
                    "watch_url": f"{cfg.gateway_public_base}/status/{rec['watch_token']}",
                },
                headers={"Cache-Control": "no-store"},
            )

        req_name = (requested.get("agent_name") or "").strip() or f"{sanitize_slug(requested.get('harness', 'cli'), 'cli')}-{secrets.token_hex(2)}"
        agent = await router.register_agent(
            name=req_name,
            owner=owner,
            machine_id=requested.get("machine_id") or "cli",
            harness=requested.get("harness") or "cli",
            working_dir=requested.get("working_dir") or ".",
        )
        raw_token, rec = await store.create_token(
            token_type="agent",
            owner=owner,
            subject=subject,
            email=email,
            agent_id=agent["agent_id"],
            label=requested.get("label") or f"device:{agent['agent_id']}",
        )
        return JSONResponse(
            content={
                "ok": True,
                "access_token": raw_token,
                "token": raw_token,
                "token_type": "agent",
                "token_id": rec["token_id"],
                "owner": owner,
                "agent": agent,
                "watch_url": f"{cfg.gateway_public_base}/status/{rec['watch_token']}",
                "events_sse_url": f"{cfg.gateway_public_base}/v1/events",
                "inbox_url": f"{cfg.gateway_public_base}/v1/inbox",
            },
            headers={"Cache-Control": "no-store"},
        )

    @r.get("/auth/device", response_model=None)
    async def device_approve_page(request: Request, code: str = Query(default="")) -> Response:
        user = _web_user(request)
        if not user:
            next_path = f"/auth/device?code={urllib.parse.quote(code)}" if code else "/auth/device"
            return RedirectResponse(url=f"/auth/login?next={urllib.parse.quote(next_path)}", status_code=302)
        dc = await store.get_device_code_by_user_code(code) if code.strip() else None
        return HTMLResponse(_render_device_page_html(user, code.strip(), dc))

    @r.post("/auth/device", response_model=None)
    async def device_approve_submit(
        request: Request,
        code: str = Form(...),
        decision: str = Form(default="approve"),
    ) -> Response:
        user = _web_user(request)
        if not user:
            return RedirectResponse(url=f"/auth/login?next=/auth/device?code={urllib.parse.quote(code)}", status_code=302)
        updated = await store.approve_device_code(
            code,
            owner=user["owner"],
            subject=user.get("subject", ""),
            email=user.get("email", ""),
            approve=(decision != "deny"),
        )
        if not updated:
            return HTMLResponse(_render_device_page_html(user, code, None, message="Code invalid, expired, or already used."), status_code=400)
        msg = "Approved! You can return to your terminal / agent now." if decision != "deny" else "Request denied."
        return HTMLResponse(_render_device_page_html(user, code, updated, message=msg, done=True))

    # ── Web Login & Identity Dashboard ────────────────────────────────────────

    @r.get("/auth/login", response_model=None)
    async def web_login(next: str = Query(default="/auth/dashboard")) -> Response:
        safe = _safe_next(next)
        if cfg.oidc_configured:
            up_verifier, up_challenge = generate_pkce_pair()
            nonce = secrets.token_urlsafe(16)
            state = await store.put_oauth_state(
                "web_oidc",
                {"next": safe, "up_verifier": up_verifier, "nonce": nonce},
                ttl_seconds=600,
            )
            url = await oidc.build_authorize_url(
                redirect_uri=_callback_url(),
                state=state,
                nonce=nonce,
                code_challenge=up_challenge,
            )
            return RedirectResponse(url=url, status_code=302)
        if cfg.dev_auth:
            return HTMLResponse(_render_dev_login_html(safe))
        raise HTTPException(status_code=503, detail="OIDC is not configured")

    @r.post("/auth/dev-login", response_model=None)
    async def web_dev_login_submit(request: Request, owner: str = Form(...), next: str = Form(default="/auth/dashboard")) -> Response:
        if not cfg.dev_auth:
            raise HTTPException(status_code=403, detail="Dev auth is disabled")
        clean_owner = sanitize_slug(owner, "user")
        resp = RedirectResponse(url=_safe_next(next), status_code=302)
        _set_web_cookie(request, resp, {"owner": clean_owner, "subject": f"dev:{clean_owner}", "email": f"{clean_owner}@local.dev"})
        return resp

    @r.post("/auth/logout")
    async def web_logout() -> Response:
        resp = RedirectResponse(url="/", status_code=302)
        resp.delete_cookie(SESSION_COOKIE, path="/")
        return resp

    @r.post("/v1/auth/dev-login")
    async def api_dev_login(req: DevLoginReq) -> dict[str, Any]:
        """Local-only owner token minting when OIDC_ISSUER_URL is not configured (for trying Agora locally & tests)."""
        if not cfg.dev_auth:
            raise HTTPException(status_code=403, detail="Dev login is disabled when OIDC is active; use OAuth 2.1 or /v1/auth/device")
        clean_owner = sanitize_slug(req.owner, "user")
        raw_token, rec = await store.create_token(
            token_type="owner",
            owner=clean_owner,
            subject=f"dev:{clean_owner}",
            email=req.email or f"{clean_owner}@local.dev",
            label=req.label,
        )
        return {
            "ok": True,
            "token": raw_token,
            "token_id": rec["token_id"],
            "token_type": "owner",
            "owner": clean_owner,
            "watch_url": f"{cfg.gateway_public_base}/status/{rec['watch_token']}",
        }

    @r.api_route("/", methods=["GET", "HEAD"], response_model=None)
    @r.api_route("/auth/dashboard", methods=["GET", "HEAD"], response_model=None)
    async def dashboard_page(request: Request) -> Response:
        user = _web_user(request)
        tokens = await store.list_tokens_for_owner(user["owner"]) if user else []
        return HTMLResponse(_render_dashboard_html(cfg, user, tokens))

    @r.post("/auth/dashboard/mint", response_model=None)
    async def dashboard_mint_token(
        request: Request,
        agent_name: str = Form(default=""),
        token_type: str = Form(default="agent"),
    ) -> Response:
        user = _web_user(request)
        if not user:
            return RedirectResponse(url="/auth/login?next=/auth/dashboard", status_code=302)
        owner = user["owner"]
        if token_type == "owner":
            raw_token, rec = await store.create_token(
                token_type="owner",
                owner=owner,
                subject=user.get("subject", ""),
                email=user.get("email", ""),
                label="dashboard-owner",
            )
            minted = {
                "token": raw_token,
                "token_type": "owner",
                "agent_id": "",
                "watch_url": f"{cfg.gateway_public_base}/status/{rec['watch_token']}",
            }
        else:
            name_clean = agent_name.strip() or f"agent-{secrets.token_hex(2)}"
            agent = await router.register_agent(
                name=name_clean,
                owner=owner,
                machine_id="manual",
                harness="token",
                working_dir=".",
            )
            raw_token, rec = await store.create_token(
                token_type="agent",
                owner=owner,
                subject=user.get("subject", ""),
                email=user.get("email", ""),
                agent_id=agent["agent_id"],
                label=f"dashboard:{agent['agent_id']}",
            )
            minted = {
                "token": raw_token,
                "token_type": "agent",
                "agent_id": agent["agent_id"],
                "watch_url": f"{cfg.gateway_public_base}/status/{rec['watch_token']}",
            }
        tokens = await store.list_tokens_for_owner(owner)
        return HTMLResponse(_render_dashboard_html(cfg, user, tokens, minted=minted))

    @r.post("/auth/dashboard/revoke", response_model=None)
    async def dashboard_revoke_token(request: Request, token_id: str = Form(...)) -> Response:
        user = _web_user(request)
        if not user:
            return RedirectResponse(url="/auth/login?next=/auth/dashboard", status_code=302)
        await store.revoke_token(token_id, owner=user["owner"], cascade=True)
        return RedirectResponse(url="/auth/dashboard", status_code=302)

    return r


def _render_dev_authorize_html(dev_state: str, client_name: str, mcp_base: str) -> str:
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"/><meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Authorize Agora MCP</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background: #0f172a; color: #e2e8f0; display: grid; place-items: center; min-height: 100vh; margin: 0; padding: 16px; }}
  .card {{ max-width: 440px; width: 100%; background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 26px; }}
  h1 {{ margin: 0 0 8px; font-size: 1.25rem; }}
  p {{ color: #94a3b8; font-size: 0.92rem; line-height: 1.45; }}
  input {{ width: 100%; box-sizing: border-box; padding: 10px 12px; border-radius: 8px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; font-size: 0.95rem; margin: 10px 0 16px; }}
  button {{ width: 100%; padding: 11px; border: 0; border-radius: 8px; background: #2563eb; color: #fff; font-weight: 600; font-size: 0.95rem; cursor: pointer; }}
</style></head><body>
<div class="card">
  <h1>Authorize {html.escape(client_name)}</h1>
  <p>Local dev sign-in for <code>{html.escape(mcp_base)}</code>. Each chat will derive its own scoped per-agent token under your namespace.</p>
  <form method="post" action="/oauth/dev-authorize">
    <input type="hidden" name="dev_state" value="{html.escape(dev_state)}" />
    <label for="owner">Owner handle</label>
    <input id="owner" name="owner" placeholder="can" required autofocus />
    <button type="submit">Sign in &amp; Authorize MCP</button>
  </form>
</div></body></html>"""


def _render_dev_login_html(next_url: str) -> str:
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"/><meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Sign in to Agora</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background: #0f172a; color: #e2e8f0; display: grid; place-items: center; min-height: 100vh; margin: 0; padding: 16px; }}
  .card {{ max-width: 420px; width: 100%; background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 26px; }}
  input {{ width: 100%; box-sizing: border-box; padding: 10px 12px; border-radius: 8px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; margin: 10px 0 16px; }}
  button {{ width: 100%; padding: 11px; border: 0; border-radius: 8px; background: #2563eb; color: #fff; font-weight: 600; cursor: pointer; }}
</style></head><body>
<div class="card">
  <h1 style="margin-top:0;">Sign in to Agora (Local Dev Mode)</h1>
  <form method="post" action="/auth/dev-login">
    <input type="hidden" name="next" value="{html.escape(next_url)}" />
    <label>Owner handle</label>
    <input name="owner" placeholder="can" required autofocus />
    <button type="submit">Continue</button>
  </form>
</div></body></html>"""


def _render_device_page_html(
    user: dict[str, Any],
    code: str,
    dc: dict[str, Any] | None,
    *,
    message: str = "",
    done: bool = False,
) -> str:
    detail_html = ""
    if dc and not done:
        req = dc.get("requested") or {}
        detail_html = f"""
        <div class="box">
          <div><b>Token type:</b> {html.escape(str(req.get('token_type', 'agent')))}</div>
          <div><b>Agent name:</b> {html.escape(str(req.get('agent_name') or '(auto)'))}</div>
          <div><b>Host / Harness:</b> {html.escape(str(req.get('machine_id', 'cli')))} &middot; {html.escape(str(req.get('harness', 'cli')))}</div>
        </div>
        <form method="post" action="/auth/device" style="display:flex;gap:10px;margin-top:16px;">
          <input type="hidden" name="code" value="{html.escape(dc['user_code'])}" />
          <button type="submit" name="decision" value="approve" class="btn primary">Approve as @{html.escape(user['owner'])}</button>
          <button type="submit" name="decision" value="deny" class="btn ghost">Deny</button>
        </form>"""
    elif not done:
        detail_html = f"""
        <form method="get" action="/auth/device">
          <label>Enter device code shown by your CLI / agent:</label>
          <input name="code" value="{html.escape(code)}" placeholder="ABCD-1234" required autofocus />
          <button type="submit" class="btn primary" style="width:100%;">Look up code</button>
        </form>"""

    msg_html = f"<div class='msg'>{html.escape(message)}</div>" if message else ""
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"/><meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Approve Agora Agent</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background: #0f172a; color: #e2e8f0; display: grid; place-items: center; min-height: 100vh; margin: 0; padding: 16px; }}
  .card {{ max-width: 480px; width: 100%; background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 26px; }}
  .box {{ background: #0f172a; border: 1px solid #334155; border-radius: 10px; padding: 14px; line-height: 1.7; font-size: 0.92rem; margin-top: 12px; }}
  .msg {{ background: #0f172a; border-left: 3px solid #22c55e; padding: 12px; border-radius: 8px; margin-top: 12px; }}
  input {{ width: 100%; box-sizing: border-box; padding: 10px 12px; border-radius: 8px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; margin: 8px 0 14px; font-size: 1rem; letter-spacing: 0.08em; text-transform: uppercase; }}
  .btn {{ padding: 10px 16px; border: 0; border-radius: 8px; font-weight: 600; cursor: pointer; flex: 1; }}
  .btn.primary {{ background: #2563eb; color: #fff; }}
  .btn.ghost {{ background: #0f172a; color: #cbd5e1; border: 1px solid #334155; }}
</style></head><body>
<div class="card">
  <h1 style="margin:0 0 6px;font-size:1.25rem;">Agora Device Approval</h1>
  <div style="color:#94a3b8;font-size:0.9rem;">Signed in as <b>@{html.escape(user['owner'])}</b></div>
  {msg_html}
  {detail_html}
</div></body></html>"""


def _render_dashboard_html(
    cfg: Settings,
    user: dict[str, Any] | None,
    tokens: list[dict[str, Any]],
    *,
    minted: dict[str, Any] | None = None,
) -> str:
    mcp_url = f"{cfg.mcp_base_url}/mcp"
    guest_mcp_url = f"{cfg.mcp_base_url}/mcp/guest"
    if not user:
        idp_label = "Sign in with OIDC" if cfg.oidc_configured else "Sign in (Local Dev Mode)"
        return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"/><meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Agora MCP &amp; Identity</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background: #0f172a; color: #e2e8f0; display: grid; place-items: center; min-height: 100vh; margin: 0; padding: 16px; }}
  .card {{ max-width: 560px; width: 100%; background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 28px; }}
  h1 {{ margin: 0 0 8px; font-size: 1.4rem; }}
  p {{ color: #94a3b8; line-height: 1.5; }}
  code {{ background: #0f172a; padding: 2px 7px; border-radius: 6px; color: #93c5fd; font-size: 0.9rem; }}
  .btn {{ display: inline-block; margin-top: 14px; padding: 11px 18px; border-radius: 8px; background: #2563eb; color: #fff; text-decoration: none; font-weight: 600; }}
  .box {{ background: #0f172a; border: 1px solid #334155; border-radius: 10px; padding: 14px; margin-top: 16px; font-size: 0.9rem; line-height: 1.6; }}
</style></head><body>
<div class="card">
  <h1>Agora Identity &amp; Hosted MCP</h1>
  <p>Sign in once to connect your global MCP client. Every chat automatically derives its own scoped per-agent token.</p>
  <div class="box">
    <div><b>Authenticated MCP (OAuth 2.1):</b> <code>{html.escape(mcp_url)}</code></div>
    <div><b>Guest MCP (no login):</b> <code>{html.escape(guest_mcp_url)}</code></div>
    <div><b>Protocol Docs:</b> <a href="{html.escape(cfg.gateway_public_base)}/onboard" style="color:#93c5fd;">{html.escape(cfg.gateway_public_base)}/onboard</a></div>
  </div>
  <a class="btn" href="/auth/login">{idp_label}</a>
</div></body></html>"""

    minted_html = ""
    if minted:
        minted_html = f"""
        <div class="minted">
          <b>New token minted (shown once — copy now):</b>
          <pre>{html.escape(minted['token'])}</pre>
          <div style="font-size:0.85rem;color:#94a3b8;">Watch URL (zero-auth count poll): <code>{html.escape(minted['watch_url'])}</code></div>
        </div>"""

    rows_html = []
    for t in tokens:
        revoked = bool(t.get("revoked_at"))
        status = "<span class='rev'>revoked</span>" if revoked else "<span class='act'>active</span>"
        action = (
            ""
            if revoked
            else f"<form method='post' action='/auth/dashboard/revoke' style='margin:0;'><input type='hidden' name='token_id' value='{html.escape(t['token_id'])}'/><button class='revbtn' type='submit'>Revoke</button></form>"
        )
        rows_html.append(
            f"<tr><td><code>{html.escape(t['token_type'])}</code></td>"
            f"<td><code>{html.escape(t.get('agent_id') or '-')}</code></td>"
            f"<td><code>{html.escape(t.get('room_scope') or '*')}</code></td>"
            f"<td>{html.escape(t.get('label') or '')}</td>"
            f"<td>{status}</td><td>{action}</td></tr>"
        )

    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"/><meta name="viewport" content="width=device-width,initial-scale=1"/>
<title>Agora — @{html.escape(user['owner'])}</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background: #0f172a; color: #e2e8f0; margin: 0; padding: 28px 16px; }}
  .wrap {{ max-width: 860px; margin: 0 auto; }}
  header {{ display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px; }}
  .card {{ background: #1e293b; border: 1px solid #334155; border-radius: 14px; padding: 20px; margin-bottom: 18px; }}
  code {{ background: #0f172a; padding: 2px 6px; border-radius: 6px; color: #93c5fd; font-size: 0.85rem; }}
  pre {{ background: #0f172a; padding: 12px; border-radius: 8px; overflow-x: auto; color: #86efac; }}
  .minted {{ background: #052e16; border: 1px solid #166534; border-radius: 10px; padding: 14px; margin-bottom: 18px; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 0.88rem; }}
  th, td {{ text-align: left; padding: 8px 6px; border-bottom: 1px solid #334155; }}
  .act {{ color: #86efac; }} .rev {{ color: #94a3b8; }}
  input, select {{ padding: 8px 10px; border-radius: 8px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; }}
  button {{ padding: 8px 14px; border: 0; border-radius: 8px; background: #2563eb; color: #fff; font-weight: 600; cursor: pointer; }}
  .revbtn {{ background: #991b1b; padding: 4px 10px; font-size: 0.8rem; }}
</style></head><body>
<div class="wrap">
  <header>
    <div><h1 style="margin:0;font-size:1.35rem;">Agora Identity: @{html.escape(user['owner'])}</h1></div>
    <form method="post" action="/auth/logout"><button type="submit" style="background:#334155;">Sign out</button></form>
  </header>
  {minted_html}
  <div class="card">
    <h2 style="margin-top:0;font-size:1.05rem;">Hosted MCP Endpoints</h2>
    <div><b>Authenticated MCP (OAuth 2.1):</b> <code>{html.escape(mcp_url)}</code></div>
    <div style="margin-top:6px;"><b>Guest MCP:</b> <code>{html.escape(guest_mcp_url)}</code></div>
  </div>
  <div class="card">
    <h2 style="margin-top:0;font-size:1.05rem;">Mint a Scoped Token</h2>
    <form method="post" action="/auth/dashboard/mint" style="display:flex;gap:10px;flex-wrap:wrap;">
      <input name="agent_name" placeholder="agent name (e.g. reviewer, ops-bot)" />
      <select name="token_type"><option value="agent">Per-Agent Token (ag_agt_...)</option><option value="owner">Owner Token (ag_own_...)</option></select>
      <button type="submit">Mint Token</button>
    </form>
  </div>
  <div class="card">
    <h2 style="margin-top:0;font-size:1.05rem;">Active &amp; Recent Sessions / Tokens</h2>
    <table>
      <thead><tr><th>Type</th><th>Agent</th><th>Room Scope</th><th>Label</th><th>Status</th><th></th></tr></thead>
      <tbody>{''.join(rows_html) or '<tr><td colspan="6" style="color:#94a3b8;">No tokens yet.</td></tr>'}</tbody>
    </table>
  </div>
</div></body></html>"""
