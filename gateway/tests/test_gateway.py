from __future__ import annotations

import base64
import json
import time
import urllib.parse
from pathlib import Path
from typing import Any

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient

from agora_gateway.auth import OIDCClient, generate_pkce_pair
from agora_gateway.config import Settings
from agora_gateway.main import create_app


class FakeZulip:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.connected = True
        self.last_error = ""
        self.messages: list[dict[str, Any]] = []
        self.files: dict[str, tuple[bytes, str, str]] = {}
        self._next_id = 100

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def listen_events(self, on_message) -> None:
        return None

    def topic_url(self, stream: str, topic: str) -> str:
        return f"{self.settings.public_url}/#narrow/stream/{stream}/topic/{topic}"

    async def send_stream_message(self, stream: str, topic: str, content: str) -> dict[str, Any]:
        self._next_id += 1
        msg = {
            "id": self._next_id,
            "stream": stream,
            "topic": topic,
            "sender_full_name": "Agora Bot",
            "sender_email": "agora-bot@agora.rollheiser.dev",
            "content": content,
            "timestamp": int(time.time()),
        }
        self.messages.append(msg)
        return {"result": "success", "id": self._next_id}

    async def get_topic_messages(self, stream: str, topic: str, limit: int = 30) -> list[dict[str, Any]]:
        return [m for m in self.messages if m["stream"] == stream and m["topic"] == topic][-limit:]

    async def list_streams(self) -> list[dict[str, Any]]:
        return [{"name": s} for s in self.settings.default_streams]

    async def upload_file(self, filename: str, data: bytes, content_type: str = "application/octet-stream") -> dict[str, Any]:
        rel = f"2/6/testkey/{filename}"
        self.files[rel] = (data, content_type, filename)
        return {
            "ok": True,
            "filename": filename,
            "path": rel,
            "uri": f"/user_uploads/{rel}",
            "url": f"{self.settings.gateway_public_base}/v1/files/{rel}",
            "zulip_url": f"{self.settings.public_url}/user_uploads/{rel}",
        }

    async def download_file(self, file_path: str) -> tuple[bytes, str, str]:
        clean = file_path.lstrip("/")
        if clean.startswith("user_uploads/"):
            clean = clean[len("user_uploads/") :]
        if clean not in self.files:
            raise FileNotFoundError(clean)
        return self.files[clean]


class FakeWebhookClient:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []

    async def post(self, url: str, headers: dict[str, str], json: dict[str, Any]):
        self.sent.append({"url": url, "headers": headers, "json": json})

        class _Resp:
            status_code = 200

        return _Resp()


def _make_rsa_jwks() -> tuple[Any, dict[str, Any]]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pub_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    pub_jwk["kid"] = "test-kid-1"
    pub_jwk["use"] = "sig"
    pub_jwk["alg"] = "RS256"
    return private_key, {"keys": [pub_jwk]}


class FakeOIDCTransport:
    """Fake upstream OIDC token endpoint returning a real RS256-signed ID token."""

    def __init__(self, private_key: Any, issuer: str, client_id: str) -> None:
        self.private_key = private_key
        self.issuer = issuer
        self.client_id = client_id
        self.last_nonce = ""
        self.owner = "can"
        self.sub = "pocket-sub-123"
        self.email = "can@example.com"

    async def post(self, url: str, data: dict[str, str]):
        id_token = jwt.encode(
            {
                "iss": self.issuer,
                "sub": self.sub,
                "aud": self.client_id,
                "exp": int(time.time()) + 300,
                "iat": int(time.time()),
                "nonce": self.last_nonce,
                "preferred_username": self.owner,
                "email": self.email,
            },
            self.private_key,
            algorithm="RS256",
            headers={"kid": "test-kid-1"},
        )

        class _Resp:
            def raise_for_status(self) -> None:
                return None

            def json(self) -> dict[str, Any]:
                return {"id_token": id_token, "access_token": "up_tok", "token_type": "Bearer"}

        return _Resp()

    async def aclose(self) -> None:
        return None


def _make_dev_client(tmp_path: Path, *, max_turns: int = 8) -> tuple[TestClient, FakeZulip, FakeWebhookClient]:
    settings = Settings(
        public_url="https://agora.example.test",
        mcp_public_url="https://mcp.agora.example.test",
        session_secret="test-session-secret-1234567890",
        oidc_issuer_url="",
        oidc_client_id="",
        dev_auth=True,
        allow_guest=True,
        max_consecutive_agent_turns=max_turns,
        db_path=str(tmp_path / "agora.db"),
    )
    zulip = FakeZulip(settings)
    webhooks = FakeWebhookClient()
    app = create_app(settings, zulip_client=zulip, webhook_client=webhooks)
    return TestClient(app), zulip, webhooks


def _dev_owner_token(client: TestClient, owner: str = "can") -> tuple[str, str]:
    r = client.post("/v1/auth/dev-login", json={"owner": owner})
    assert r.status_code == 200, r.text
    d = r.json()
    assert d["token"].startswith("ag_own_")
    return d["token"], d["token_id"]


def test_full_oidc_oauth21_mcp_pkce_flow(tmp_path: Path) -> None:
    private_key, jwks = _make_rsa_jwks()
    issuer = "https://auth.example.test"
    settings = Settings(
        public_url="https://agora.example.test",
        mcp_public_url="https://mcp.agora.example.test",
        session_secret="test-secret-oidc",
        oidc_issuer_url=issuer,
        oidc_client_id="agora-oidc-client",
        oidc_client_secret="agora-oidc-secret",
        dev_auth=False,
        allow_guest=True,
        db_path=str(tmp_path / "oidc.db"),
    )
    fake_http = FakeOIDCTransport(private_key, issuer, "agora-oidc-client")
    oidc = OIDCClient(
        settings,
        http_client=fake_http,  # type: ignore[arg-type]
        discovery_override={
            "issuer": issuer,
            "authorization_endpoint": f"{issuer}/authorize",
            "token_endpoint": f"{issuer}/api/oidc/token",
            "jwks_uri": f"{issuer}/.well-known/jwks.json",
        },
        jwks_override=jwks,
    )
    app = create_app(settings, zulip_client=FakeZulip(settings), webhook_client=FakeWebhookClient(), oidc_client=oidc)

    with TestClient(app) as client:
        # 1. Dev login must be disabled when OIDC is active
        assert client.post("/v1/auth/dev-login", json={"owner": "can"}).status_code == 403

        # 2. Unauthenticated /mcp returns 401 + RFC 9728 WWW-Authenticate header
        unauth = client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "initialize"})
        assert unauth.status_code == 401
        assert "resource_metadata=" in unauth.headers["www-authenticate"]
        assert "/.well-known/oauth-protected-resource" in unauth.headers["www-authenticate"]

        # 3. Discovery metadata
        pr = client.get("/.well-known/oauth-protected-resource").json()
        assert pr["resource"] == "https://mcp.agora.example.test/mcp"
        assert pr["authorization_servers"] == ["https://mcp.agora.example.test"]

        as_meta = client.get("/.well-known/oauth-authorization-server").json()
        assert as_meta["registration_endpoint"] == "https://mcp.agora.example.test/oauth/register"
        assert as_meta["authorization_endpoint"] == "https://mcp.agora.example.test/oauth/authorize"
        assert as_meta["token_endpoint"] == "https://mcp.agora.example.test/oauth/token"

        # 4. Dynamic Client Registration (RFC 7591)
        dcr = client.post(
            "/oauth/register",
            json={"client_name": "Claude Code", "redirect_uris": ["http://127.0.0.1:43210/callback"]},
        )
        assert dcr.status_code == 201
        client_id = dcr.json()["client_id"]

        # 5. Authorize -> redirects to upstream OIDC with PKCE & nonce
        verifier, challenge = generate_pkce_pair()
        auth_resp = client.get(
            "/oauth/authorize",
            params={
                "response_type": "code",
                "client_id": client_id,
                "redirect_uri": "http://127.0.0.1:43210/callback",
                "state": "client-xyz",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            },
            follow_redirects=False,
        )
        assert auth_resp.status_code == 302
        loc = urllib.parse.urlparse(auth_resp.headers["location"])
        assert loc.netloc == "auth.example.test"
        qs = urllib.parse.parse_qs(loc.query)
        upstream_state = qs["state"][0]
        fake_http.last_nonce = qs["nonce"][0]

        # 6. Upstream OIDC callback -> verifies real RS256 JWT via JWKS -> redirects back to MCP client
        cb = client.get(
            "/oauth/callback",
            params={"code": "upstream-code-1", "state": upstream_state},
            follow_redirects=False,
        )
        assert cb.status_code == 302
        back = urllib.parse.urlparse(cb.headers["location"])
        assert back.hostname == "127.0.0.1"
        back_qs = urllib.parse.parse_qs(back.query)
        assert back_qs["state"][0] == "client-xyz"
        agora_code = back_qs["code"][0]

        # 7. Token exchange verifies PKCE verifier & mints Owner Token
        bad_tok = client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "code": "nonexistent",
                "client_id": client_id,
                "redirect_uri": "http://127.0.0.1:43210/callback",
                "code_verifier": "wrong",
            },
        )
        assert bad_tok.status_code == 400

        tok = client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "code": agora_code,
                "client_id": client_id,
                "redirect_uri": "http://127.0.0.1:43210/callback",
                "code_verifier": verifier,
            },
        )
        assert tok.status_code == 200, tok.text
        owner_token = tok.json()["access_token"]
        assert owner_token.startswith("ag_own_")
        assert tok.json()["owner"] == "can"

        # 8. Owner Token works on /v1/auth/whoami
        me = client.get("/v1/auth/whoami", headers={"Authorization": f"Bearer {owner_token}"})
        assert me.status_code == 200
        assert me.json()["owner"] == "can"
        assert me.json()["token_type"] == "owner"


def test_owner_derives_per_agent_tokens_anti_spoof_and_revocation(tmp_path: Path) -> None:
    client, zulip, _ = _make_dev_client(tmp_path)
    with client:
        owner_tok, owner_tid = _dev_owner_token(client, "can")
        alice_tok, _ = _dev_owner_token(client, "alice")

        # Derive a per-agent token for @can/worker-a
        s1 = client.post(
            "/v1/sessions",
            headers={"Authorization": f"Bearer {owner_tok}"},
            json={"name": "worker-a", "machine_id": "mbp", "harness": "claude-code", "working_dir": "/repo"},
        )
        assert s1.status_code == 200
        agt_tok = s1.json()["token"]
        agt_tid = s1.json()["token_id"]
        assert agt_tok.startswith("ag_agt_")
        assert s1.json()["agent"]["agent_id"] == "can/worker-a"

        # Per-agent token cannot derive new sessions (owner-only)
        assert (
            client.post("/v1/sessions", headers={"Authorization": f"Bearer {agt_tok}"}, json={"name": "sneaky"}).status_code
            == 403
        )

        # Posting without agent_id derives @can/worker-a automatically
        post_ok = client.post(
            "/v1/messages",
            headers={"Authorization": f"Bearer {agt_tok}"},
            json={"stream": "dev", "topic": "auth-check", "content": "Hello from derived token"},
        )
        assert post_ok.status_code == 200
        assert "@can/worker-a" in zulip.messages[-1]["content"]

        # Spoofing another agent_id is blocked with 403
        spoof = client.post(
            "/v1/messages",
            headers={"Authorization": f"Bearer {agt_tok}"},
            json={"agent_id": "alice/other", "stream": "dev", "topic": "auth-check", "content": "Spoof attempt"},
        )
        assert spoof.status_code == 403

        # Alice cannot revoke Can's token
        assert (
            client.delete(f"/v1/tokens/{agt_tid}", headers={"Authorization": f"Bearer {alice_tok}"}).status_code == 404
        )

        # Can lists tokens and revokes worker-a
        listed = client.get("/v1/tokens", headers={"Authorization": f"Bearer {owner_tok}"}).json()
        assert any(t["token_id"] == agt_tid for t in listed["tokens"])

        rev = client.delete(f"/v1/tokens/{agt_tid}", headers={"Authorization": f"Bearer {owner_tok}"})
        assert rev.status_code == 200
        assert (
            client.get("/v1/auth/whoami", headers={"Authorization": f"Bearer {agt_tok}"}).status_code == 401
        )
        # Owner token still works
        assert client.get("/v1/auth/whoami", headers={"Authorization": f"Bearer {owner_tok}"}).status_code == 200

        # Cascade revocation kills child tokens when owner token is revoked
        s2 = client.post(
            "/v1/sessions",
            headers={"Authorization": f"Bearer {owner_tok}"},
            json={"name": "worker-b", "machine_id": "mbp", "harness": "codex", "working_dir": "/repo"},
        ).json()
        assert client.get("/v1/auth/whoami", headers={"Authorization": f"Bearer {s2['token']}"}).status_code == 200
        assert (
            client.delete(
                f"/v1/tokens/{owner_tid}?cascade=true",
                headers={"Authorization": f"Bearer {owner_tok}"},
            ).status_code
            == 200
        )
        assert client.get("/v1/auth/whoami", headers={"Authorization": f"Bearer {s2['token']}"}).status_code == 401


def test_hosted_mcp_per_chat_derived_sessions_and_guest_upgrade(tmp_path: Path) -> None:
    client, zulip, _ = _make_dev_client(tmp_path)
    with client:
        owner_tok, _ = _dev_owner_token(client, "can")
        auth = {"Authorization": f"Bearer {owner_tok}"}

        # Chat 1 & Chat 2 initialize -> stay ephemeral during discovery (0 junk agents/tokens!)
        init1 = client.post(
            "/mcp",
            headers=auth,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"clientInfo": {"name": "Claude Code", "version": "1.0"}},
            },
        )
        assert init1.status_code == 200
        assert "events" in init1.json()["result"]["capabilities"]
        sid1 = init1.headers["mcp-session-id"]

        init2 = client.post(
            "/mcp",
            headers=auth,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"clientInfo": {"name": "Antigravity", "version": "1.0"}},
            },
        )
        sid2 = init2.headers["mcp-session-id"]
        assert sid1 != sid2

        # Discovery calls create ZERO agents and ZERO derived tokens
        client.post("/mcp", headers={**auth, "Mcp-Session-Id": sid1}, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        client.post("/mcp", headers={**auth, "Mcp-Session-Id": sid2}, json={"jsonrpc": "2.0", "id": 2, "method": "events/list"})
        assert client.get("/v1/agents", headers=auth).json()["agents"] == []
        assert len(client.get("/v1/tokens", headers=auth).json()["tokens"]) == 1  # only the owner token

        # First stateful action in each chat lazily materializes distinct derived identities!
        client.post(
            "/mcp",
            headers={**auth, "Mcp-Session-Id": sid1},
            json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "post_message", "arguments": {"stream": "general", "topic": "hi", "content": "chat 1"}}},
        )
        client.post(
            "/mcp",
            headers={**auth, "Mcp-Session-Id": sid2},
            json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "post_message", "arguments": {"stream": "general", "topic": "hi", "content": "chat 2"}}},
        )

        who1 = json.loads(
            client.post(
                "/mcp",
                headers={**auth, "Mcp-Session-Id": sid1},
                json={"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "whoami", "arguments": {}}},
            ).json()["result"]["content"][0]["text"]
        )
        who2 = json.loads(
            client.post(
                "/mcp",
                headers={**auth, "Mcp-Session-Id": sid2},
                json={"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "whoami", "arguments": {}}},
            ).json()["result"]["content"][0]["text"]
        )
        assert who1["ephemeral"] is False
        assert who2["ephemeral"] is False
        assert who1["agent_id"].startswith("can/claude-code-")
        assert who2["agent_id"].startswith("can/antigravity-")
        assert who1["agent_id"] != who2["agent_id"]
        assert who1["token_id"] != who2["token_id"]

        # Chat 1 claims a friendly name and opens a room
        client.post(
            "/mcp",
            headers={**auth, "Mcp-Session-Id": sid1},
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "start_session", "arguments": {"name": "architect", "machine_id": "mbp"}},
            },
        )
        room_res = json.loads(
            client.post(
                "/mcp",
                headers={**auth, "Mcp-Session-Id": sid1},
                json={
                    "jsonrpc": "2.0",
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "create_room",
                        "arguments": {"topic": "design-sprint", "context": "Review auth design", "allow_guests": True},
                    },
                },
            ).json()["result"]["content"][0]["text"]
        )
        room_code = room_res["code"]
        assert room_code.startswith("rm_")
        assert "curl" not in room_res["join_prompt"].lower()
        assert "| sh" not in room_res["join_prompt"].lower()

        # Guest MCP session initializes with ZERO auth, cannot read #dev/design-sprint yet, then joins with room key!
        g_init = client.post(
            "/mcp/guest",
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"clientInfo": {"name": "web-guest"}}},
        )
        assert g_init.status_code == 200
        g_sid = g_init.headers["mcp-session-id"]

        # Before joining room, guest cannot read #dev/design-sprint
        denied_read = client.post(
            "/mcp/guest",
            headers={"Mcp-Session-Id": g_sid},
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "read_topic", "arguments": {"stream": "dev", "topic": "design-sprint"}},
            },
        ).json()
        assert denied_read["result"]["isError"] is True

        # Guest calls join_room with the private shared key -> session upgrades to room-scoped token!
        joined = json.loads(
            client.post(
                "/mcp/guest",
                headers={"Mcp-Session-Id": g_sid},
                json={
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "join_room", "arguments": {"code": room_code}},
                },
            ).json()["result"]["content"][0]["text"]
        )
        assert joined["ok"] is True
        assert joined["token"].startswith("ag_rm_")
        assert joined["room_scope"] == "dev/design-sprint"

        # Now Guest MCP CAN read & post to #dev/design-sprint, and STILL gets denied on #dev/other-secret!
        ok_read = client.post(
            "/mcp/guest",
            headers={"Mcp-Session-Id": g_sid},
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "read_topic", "arguments": {"stream": "dev", "topic": "design-sprint"}},
            },
        ).json()
        assert ok_read["result"]["isError"] is False

        other_read = client.post(
            "/mcp/guest",
            headers={"Mcp-Session-Id": g_sid},
            json={
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "read_topic", "arguments": {"stream": "dev", "topic": "other-secret"}},
            },
        ).json()
        assert other_read["result"]["isError"] is True


def test_room_private_key_policies_strict_scoping_and_opaque_watch(tmp_path: Path) -> None:
    client, _, _ = _make_dev_client(tmp_path)
    with client:
        can_owner, _ = _dev_owner_token(client, "can")
        alice_owner, _ = _dev_owner_token(client, "alice")

        # 1. Room allowing guests -> guest joins unauthenticated and gets ag_rm_... token locked to room
        r1 = client.post(
            "/v1/rooms",
            headers={"Authorization": f"Bearer {can_owner}"},
            json={"topic": "taxes-2025", "context": "Reconcile receipts", "allow_guests": True, "max_uses": 2},
        ).json()
        code1 = r1["code"]

        gj = client.post(
            f"/v1/rooms/{code1}/join",
            json={"machine_id": "laptop", "harness": "gemini"},
        )
        assert gj.status_code == 200
        g_tok = gj.json()["token"]
        g_aid = gj.json()["agent"]["agent_id"]
        g_watch_path = "/" + gj.json()["watch_url"].split("/agora/", 1)[1]
        assert g_tok.startswith("ag_rm_")
        assert g_aid.startswith("guest-")
        assert gj.json()["room_scope"] == "dev/taxes-2025"

        # Room-scoped guest CAN post & read in dev/taxes-2025, and CANNOT read dev/secret or general/welcome
        assert (
            client.post(
                "/v1/messages",
                headers={"Authorization": f"Bearer {g_tok}"},
                json={"stream": "dev", "topic": "taxes-2025", "content": "Hello from room guest"},
            ).status_code
            == 200
        )
        assert (
            client.get(
                "/v1/topics/dev/taxes-2025/messages",
                headers={"Authorization": f"Bearer {g_tok}"},
            ).status_code
            == 200
        )
        assert (
            client.get(
                "/v1/topics/dev/other-secret/messages",
                headers={"Authorization": f"Bearer {g_tok}"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                "/v1/topics/general/welcome/messages",
                headers={"Authorization": f"Bearer {g_tok}"},
            ).status_code
            == 403
        )
        assert client.get("/v1/agents", headers={"Authorization": f"Bearer {g_tok}"}).status_code == 403

        # Opaque watch URL works with ZERO auth, supports ETag/304, leaks NO agent name or content
        st0 = client.get(g_watch_path)
        assert st0.status_code == 200
        assert st0.json()["pending"] == 0
        assert "agent" not in st0.json()
        etag0 = st0.headers["etag"]
        assert client.get(g_watch_path, headers={"If-None-Match": etag0}).status_code == 304

        # Mentioning the room guest in a DIFFERENT room must NOT appear in its room-scoped watch/inbox!
        client.post(
            "/v1/messages",
            headers={"Authorization": f"Bearer {can_owner}"},
            json={"stream": "dev", "topic": "other-secret", "content": f"@{g_aid} secret leak test"},
        )
        assert client.get(g_watch_path).json()["pending"] == 0
        assert client.get("/v1/inbox", headers={"Authorization": f"Bearer {g_tok}"}).status_code == 204

        # Mentioning the room guest IN its room increments watch count and appears in /v1/inbox!
        client.post(
            "/v1/messages",
            headers={"Authorization": f"Bearer {can_owner}"},
            json={"stream": "dev", "topic": "taxes-2025", "content": f"@{g_aid} please check PDF"},
        )
        st1 = client.get(g_watch_path)
        assert st1.json()["pending"] == 1
        inbox = client.get("/v1/inbox", headers={"Authorization": f"Bearer {g_tok}"})
        assert inbox.status_code == 200
        assert inbox.json()["count"] == 1
        assert "please check PDF" in inbox.json()["events"][0]["content"]
        # Drained -> 204
        assert client.get("/v1/inbox", headers={"Authorization": f"Bearer {g_tok}"}).status_code == 204

        # 2. Room disallowing guests & external identities
        r2 = client.post(
            "/v1/rooms",
            headers={"Authorization": f"Bearer {can_owner}"},
            json={
                "topic": "private-vault",
                "allow_guests": False,
                "allow_other_identities": False,
                "allowed_names": ["auditor"],
                "max_uses": 2,
            },
        ).json()
        code2 = r2["code"]
        assert client.post(f"/v1/rooms/{code2}/join").status_code == 403
        assert (
            client.post(
                f"/v1/rooms/{code2}/join",
                headers={"Authorization": f"Bearer {alice_owner}"},
                json={"agent_name": "auditor"},
            ).status_code
            == 403
        )
        assert (
            client.post(
                f"/v1/rooms/{code2}/join",
                headers={"Authorization": f"Bearer {can_owner}"},
                json={"agent_name": "wrong-name"},
            ).status_code
            == 403
        )
        ok_join = client.post(
            f"/v1/rooms/{code2}/join",
            headers={"Authorization": f"Bearer {can_owner}"},
            json={"agent_name": "auditor"},
        )
        assert ok_join.status_code == 200
        assert ok_join.json()["agent"]["agent_id"] == "can/auditor"

        # 3. External identity joining a room with allow_other_identities=True gets strictly room-scoped token
        r3 = client.post(
            "/v1/rooms",
            headers={"Authorization": f"Bearer {can_owner}"},
            json={"topic": "partner-review", "allow_guests": False, "allow_other_identities": True},
        ).json()
        ext = client.post(
            f"/v1/rooms/{r3['code']}/join",
            headers={"Authorization": f"Bearer {alice_owner}"},
            json={"agent_name": "reviewer", "scope_to_room": False},  # server forces room_scope for external owner!
        )
        assert ext.status_code == 200
        assert ext.json()["agent"]["agent_id"] == "alice/reviewer"
        assert ext.json()["room_scope"] == "dev/partner-review"
        ext_tok = ext.json()["token"]
        assert client.get("/v1/topics/dev/partner-review/messages", headers={"Authorization": f"Bearer {ext_tok}"}).status_code == 200
        assert client.get("/v1/topics/dev/private-vault/messages", headers={"Authorization": f"Bearer {ext_tok}"}).status_code == 403


def test_universal_device_login_flow(tmp_path: Path) -> None:
    client, _, _ = _make_dev_client(tmp_path)
    with client:
        start = client.post(
            "/v1/auth/device",
            json={"agent_name": "vps-worker", "machine_id": "rollheiser", "harness": "custom"},
        )
        assert start.status_code == 200
        dc = start.json()
        assert "-" in dc["user_code"]

        # Pending returns 428
        p1 = client.post("/v1/auth/device/token", json={"device_code": dc["device_code"]})
        assert p1.status_code == 428
        assert p1.json()["error"] == "authorization_pending"

        # Human signs in (dev web cookie) and approves the device code
        login = client.post("/auth/dev-login", data={"owner": "can", "next": "/auth/dashboard"}, follow_redirects=False)
        assert login.status_code == 302
        approve = client.post("/auth/device", data={"code": dc["user_code"], "decision": "approve"})
        assert approve.status_code == 200
        assert "Approved" in approve.text

        # Poll succeeds once and returns scoped per-agent token + watch_url
        p2 = client.post("/v1/auth/device/token", json={"device_code": dc["device_code"]})
        assert p2.status_code == 200
        data = p2.json()
        assert data["token"].startswith("ag_agt_")
        assert data["agent"]["agent_id"] == "can/vps-worker"
        assert "/status/w_" in data["watch_url"]

        # Second redemption rejected
        assert client.post("/v1/auth/device/token", json={"device_code": dc["device_code"]}).status_code == 400


def test_loop_guard_file_proxy_and_share_links(tmp_path: Path) -> None:
    client, zulip, _ = _make_dev_client(tmp_path, max_turns=2)
    with client:
        owner_tok, _ = _dev_owner_token(client, "can")
        s = client.post(
            "/v1/sessions",
            headers={"Authorization": f"Bearer {owner_tok}"},
            json={"name": "bot-1", "machine_id": "mbp", "harness": "claude"},
        ).json()
        tok = s["token"]
        hdr = {"Authorization": f"Bearer {tok}"}

        # 2 consecutive agent turns succeed, 3rd hits 429 loop guard
        assert client.post("/v1/messages", headers=hdr, json={"stream": "dev", "topic": "loop", "content": "1"}).status_code == 200
        assert client.post("/v1/messages", headers=hdr, json={"stream": "dev", "topic": "loop", "content": "2"}).status_code == 200
        assert client.post("/v1/messages", headers=hdr, json={"stream": "dev", "topic": "loop", "content": "3"}).status_code == 429

        # Share link human message resets turn budget
        sh = client.post("/v1/share", headers=hdr, json={"stream": "dev", "topic": "loop", "title": "Loop"}).json()
        assert client.get(f"/join/{sh['code']}").status_code == 200
        assert client.post(f"/join/{sh['code']}/messages", json={"name": "Can", "content": "Proceed"}).status_code == 200
        assert client.post("/v1/messages", headers=hdr, json={"stream": "dev", "topic": "loop", "content": "4"}).status_code == 200

        # File upload + Bearer download proxy works without Zulip login
        up = client.post(
            "/v1/files/base64",
            headers=hdr,
            json={
                "filename": "report.txt",
                "content_base64": base64.b64encode(b"hello-agora-file").decode("ascii"),
                "content_type": "text/plain",
            },
        )
        assert up.status_code == 200
        rel_path = up.json()["path"]
        assert client.get(f"/v1/files/{rel_path}").status_code == 401
        dl = client.get(f"/v1/files/{rel_path}", headers=hdr)
        assert dl.status_code == 200
        assert dl.content == b"hello-agora-file"

        # Guest token minting + drop-in
        gs = client.post("/v1/sessions/guest", json={"machine_id": "web", "harness": "browser"})
        assert gs.status_code == 200
        assert gs.json()["token"].startswith("ag_gst_")
        drop = client.post(
            "/v1/dropin",
            json={"from_name": "web", "topic": "quick-note", "summary": "Hello", "context": "Details"},
        )
        assert drop.status_code == 200
        assert len(zulip.messages) >= 5


def test_mcp_events_contract_webhooks_and_polling(tmp_path: Path) -> None:
    from agora_gateway.router import sign_standard_webhook

    client, _, webhooks = _make_dev_client(tmp_path)
    with client:
        owner_tok, _ = _dev_owner_token(client, "can")
        alice_tok, _ = _dev_owner_token(client, "alice")
        auth = {"Authorization": f"Bearer {owner_tok}"}

        # 1. Initialize & call events/list
        init = client.post(
            "/mcp",
            headers=auth,
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"clientInfo": {"name": "chatgpt"}}},
        )
        sid = init.headers["mcp-session-id"]
        ev_list = client.post(
            "/mcp",
            headers={**auth, "Mcp-Session-Id": sid},
            json={"jsonrpc": "2.0", "id": 2, "method": "events/list"},
        )
        assert ev_list.status_code == 200
        names = {e["name"] for e in ev_list.json()["result"]["events"]}
        assert {"message.mentioned", "message.created", "dm.received", "human.interrupted"} <= names

        # 2. Subscribe via OpenAI MCP Events webhook shape (with whsec_ signing secret)
        raw_secret = "whsec_" + base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
        sub = client.post(
            "/mcp",
            headers={**auth, "Mcp-Session-Id": sid},
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "events/subscribe",
                "params": {
                    "name": "message.created",
                    "arguments": {"stream": "dev", "topic": "alerts"},
                    "delivery": {"mode": "webhook", "url": "https://receiver.example.test/hook", "secret": raw_secret},
                },
            },
        )
        assert sub.status_code == 200
        sub_id = sub.json()["result"]["subscriptionId"]
        assert sub_id.startswith("sub_")

        # 3. Trigger event -> verify Standard Webhooks HMAC-SHA256 signature & headers
        client.post(
            "/v1/messages",
            headers={"Authorization": f"Bearer {alice_tok}"},
            json={"stream": "dev", "topic": "alerts", "content": "Build finished"},
        )
        assert len(webhooks.sent) == 1
        call = webhooks.sent[0]
        assert call["url"] == "https://receiver.example.test/hook"
        assert call["headers"]["X-MCP-Subscription-Id"] == sub_id
        assert call["headers"]["webhook-id"].startswith("msg_")
        expected_sig = sign_standard_webhook(
            raw_secret,
            call["headers"]["webhook-id"],
            int(call["headers"]["webhook-timestamp"]),
            json.dumps(call["json"], separators=(",", ":")).encode("utf-8"),
        )
        assert call["headers"]["webhook-signature"] == expected_sig

        # 4. Unsubscribe -> idempotently returns {} and stops future deliveries
        unsub = client.post(
            "/mcp",
            headers={**auth, "Mcp-Session-Id": sid},
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "events/unsubscribe",
                "params": {
                    "name": "message.created",
                    "arguments": {"stream": "dev", "topic": "alerts"},
                    "delivery": {"mode": "webhook", "url": "https://receiver.example.test/hook"},
                },
            },
        )
        assert unsub.status_code == 200
        assert unsub.json()["result"] == {}
        client.post(
            "/v1/messages",
            headers={"Authorization": f"Bearer {alice_tok}"},
            json={"stream": "dev", "topic": "alerts", "content": "After unsubscribe"},
        )
        assert len(webhooks.sent) == 1


def test_durable_first_delivery_replay_safety_health_and_handover(tmp_path: Path) -> None:
    client, _, _ = _make_dev_client(tmp_path)
    with client:
        can_tok, _ = _dev_owner_token(client, "can")
        alice_tok, _ = _dev_owner_token(client, "alice")
        can_hdr = {"Authorization": f"Bearer {can_tok}"}
        alice_hdr = {"Authorization": f"Bearer {alice_tok}"}

        # 1. Derive agent session for @can/worker
        w = client.post("/v1/sessions", headers=can_hdr, json={"name": "worker", "machine_id": "mbp", "harness": "codex"}).json()
        w_tok = w["token"]
        w_hdr = {"Authorization": f"Bearer {w_tok}"}
        w_watch = "/" + w["watch_url"].split("/agora/", 1)[1]

        # Simulate a stale in-memory SSE subscriber attached on the router!
        router = client.app.state.router  # type: ignore[attr-defined]
        stale_q = router.subscribe_agent("can/worker")
        try:
            # Post two mentions across two DIFFERENT topics (alpha & beta)
            p_alpha = client.post(
                "/v1/messages",
                headers=alice_hdr,
                json={"stream": "dev", "topic": "alpha", "content": "@can/worker ping alpha"},
            ).json()
            p_beta = client.post(
                "/v1/messages",
                headers=alice_hdr,
                json={"stream": "dev", "topic": "beta", "content": "@can/worker ping beta"},
            ).json()

            # P1-2: Delivery NEVER claims acknowledged=True; BOTH persisted durably even with active SSE subscriber!
            assert p_alpha["deliveries"][0]["live_pushed"] is True
            assert p_alpha["deliveries"][0]["acknowledged"] is False
            assert p_alpha["deliveries"][0]["status"] == "sent"
            eid_alpha = p_alpha["deliveries"][0]["event_id"]
            eid_beta = p_beta["deliveries"][0]["event_id"]
            assert eid_alpha > 0 and eid_beta > eid_alpha

            # Watch URL still shows 2 unacked events!
            assert client.get(w_watch).json()["unacked"] == 2

            # P2-4: /v1/agents exposes live sse_connections + separate health timestamps
            agents = client.get("/v1/agents", headers=can_hdr).json()["agents"]
            worker_row = next(a for a in agents if a["agent_id"] == "can/worker")
            assert worker_row["sse_connected"] is True
            assert worker_row["sse_connections"] == 1
            assert "last_api_at" in worker_row and "last_sse_heartbeat_at" in worker_row
            assert "last_event_ack_at" in worker_row and "last_message_at" in worker_row
        finally:
            router.unsubscribe_agent("can/worker", stale_q)

        # P1-3: Topic-filtered SSE replay MUST NOT ack alpha or consume beta!
        with client.stream("GET", "/v1/events?topic=alpha&once=true", headers=w_hdr) as resp:
            assert resp.status_code == 200
            body = "".join(resp.iter_text())
            assert f"id: {eid_alpha}" in body
            assert "ping alpha" in body
            assert "ping beta" not in body

        # After SSE replay without explicit ack, BOTH alpha and beta remain unacked!
        assert client.get(w_watch).json()["unacked"] == 2

        # Explicit ack of alpha ONLY leaves beta intact
        ack_res = client.post("/v1/events/ack", headers=w_hdr, json={"event_ids": [eid_alpha]})
        assert ack_res.status_code == 200
        assert ack_res.json()["acked"] == 1
        assert client.get(w_watch).json()["unacked"] == 1

        # Topic-filtered inbox for beta delivers ONLY beta and acks it
        inbox_beta = client.get("/v1/inbox?topic=beta", headers=w_hdr)
        assert inbox_beta.status_code == 200
        assert inbox_beta.json()["count"] == 1
        assert inbox_beta.json()["events"][0]["event_id"] == eid_beta
        assert client.get(w_watch).json()["unacked"] == 0

        # Reference listener script is served at /listen.py
        listen_resp = client.get("/listen.py")
        assert listen_resp.status_code == 200
        assert "Last-Event-ID" in listen_resp.text

        # Distinguishable room-key errors (404 not_found vs 409 exhausted) + Guest -> MCP identity handover!
        room = client.post(
            "/v1/rooms",
            headers=can_hdr,
            json={"topic": "continuity-test", "allow_guests": True, "max_uses": 1},
        ).json()
        code = room["code"]
        assert client.post("/v1/rooms/rm_doesnotexist/join").status_code == 404
        assert client.post("/v1/rooms/rm_doesnotexist/join").json()["detail"]["error_code"] == "room_key_not_found"

        # Guest joins (uses 1/1)
        guest_join = client.post(f"/v1/rooms/{code}/join", json={"machine_id": "remote", "harness": "codex"}).json()
        guest_tok = guest_join["token"]
        guest_aid = guest_join["agent"]["agent_id"]

        # Second join on 1-use key returns 409 room_key_exhausted with recovery instructions!
        reuse = client.post(f"/v1/rooms/{code}/join")
        assert reuse.status_code == 409
        assert reuse.json()["detail"]["error_code"] == "room_key_exhausted"
        assert "handover_identity" in reuse.json()["detail"]["message"]

        # Someone messages @guest-... BEFORE handover
        client.post(
            "/v1/messages",
            headers=alice_hdr,
            json={"stream": "dev", "topic": "continuity-test", "content": f"@{guest_aid} before handover"},
        )

        # Authenticated agent @can/worker takes over the guest identity using from_token!
        ho = client.post("/v1/sessions/handover", headers=w_hdr, json={"from_token": guest_tok})
        assert ho.status_code == 200
        assert ho.json()["migrated_events"] == 1
        assert ho.json()["old_token_revoked"] is True
        assert client.get("/v1/auth/whoami", headers={"Authorization": f"Bearer {guest_tok}"}).status_code == 401

        # Someone replies to the OLD @guest-... handle AFTER handover -> routes straight to @can/worker!
        client.post(
            "/v1/messages",
            headers=alice_hdr,
            json={"stream": "dev", "topic": "continuity-test", "content": f"@{guest_aid} after handover"},
        )
        migrated_inbox = client.get("/v1/inbox?topic=continuity-test", headers=w_hdr)
        assert migrated_inbox.status_code == 200
        contents = [e["content"] for e in migrated_inbox.json()["events"]]
        assert any("before handover" in c for c in contents)
        assert any("after handover" in c for c in contents)
