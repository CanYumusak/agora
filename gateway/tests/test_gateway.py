from __future__ import annotations

import base64
import tempfile
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from agora_gateway.config import Settings
from agora_gateway.main import create_app


class FakeZulip:
    def __init__(self) -> None:
        self.connected = True
        self.last_error = ""
        self.sent: list[dict[str, Any]] = []
        self.uploads: list[dict[str, Any]] = []
        self._next_id = 100

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    def topic_url(self, stream: str, topic: str) -> str:
        return f"https://agora.test/#narrow/channel/{stream}/topic/{topic}"

    async def send_stream_message(self, stream: str, topic: str, content: str) -> dict[str, Any]:
        self._next_id += 1
        rec = {"id": self._next_id, "stream": stream, "topic": topic, "content": content}
        self.sent.append(rec)
        return {"id": self._next_id, "result": "success"}

    async def get_topic_messages(self, stream: str, topic: str, limit: int = 30) -> list[dict[str, Any]]:
        return [
            {
                "id": m["id"],
                "sender_full_name": "Agora Gateway",
                "sender_email": "agora-bot@agora.test",
                "is_bot": True,
                "timestamp": 1700000000,
                "content": m["content"],
            }
            for m in self.sent
            if m["stream"] == stream and m["topic"] == topic
        ][-limit:]

    async def list_streams(self) -> list[dict[str, Any]]:
        return [{"name": "general"}, {"name": "dev"}, {"name": "ops"}, {"name": "dms"}]

    async def upload_file(self, filename: str, data: bytes, content_type: str = "application/octet-stream") -> dict[str, Any]:
        rel = f"2/1/{filename}"
        rec = {
            "uri": f"/user_uploads/{rel}",
            "url": f"https://agora.test/agora/v1/files/{rel}",
            "zulip_url": f"https://agora.test/user_uploads/{rel}",
            "filename": filename,
            "size": len(data),
            "_data": data,
            "_content_type": content_type,
        }
        self.uploads.append(rec)
        return {k: v for k, v in rec.items() if not k.startswith("_")}

    async def download_file(self, file_path: str) -> tuple[bytes, str, str]:
        rel = file_path.strip().lstrip("/")
        if rel.startswith("user_uploads/"):
            rel = rel[len("user_uploads/") :]
        if ".." in rel.split("/"):
            raise ValueError("Invalid file path")
        for u in self.uploads:
            if u["uri"].endswith(rel):
                return u["_data"], u["_content_type"], u["filename"]
        raise FileNotFoundError(rel)

    async def listen_events(self, on_message) -> None:
        return None


class FakeWebhookResponse:
    def __init__(self, status_code: int = 200) -> None:
        self.status_code = status_code


class FakeWebhookClient:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def post(self, url: str, headers: dict[str, str] | None = None, json: dict[str, Any] | None = None):
        self.calls.append({"url": url, "headers": headers or {}, "json": json or {}})
        return FakeWebhookResponse(200)


@pytest.fixture()
def client():
    with tempfile.TemporaryDirectory() as tmpdir:
        settings = Settings(
            public_url="https://agora.test",
            agora_token="secret-token",
            default_owner="can",
            max_consecutive_agent_turns=2,
            db_path=str(Path(tmpdir) / "test.db"),
            zulip_internal_url="http://zulip:80",
            zulip_bot_email="agora-bot@agora.test",
            zulip_bot_api_key="fake-key",
        )
        fake_zulip = FakeZulip()
        fake_webhooks = FakeWebhookClient()
        app = create_app(settings, zulip_client=fake_zulip, webhook_client=fake_webhooks)
        with TestClient(app) as c:
            yield c, fake_zulip, fake_webhooks


AUTH = {"Authorization": "Bearer secret-token"}


def test_health_and_auth(client):
    c, _, _ = client
    r = c.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"

    # Protected route rejects missing token
    assert c.get("/v1/agents").status_code == 401
    assert c.get("/v1/agents", headers=AUTH).status_code == 200

    # Public onboarding API returns thin-prompt instructions without leaking secrets
    ob_md = c.get("/onboard?agent=muse")
    assert ob_md.status_code == 200
    assert "can/muse" in ob_md.text
    assert "secret-token" not in ob_md.text

    ob_json = c.get("/onboard?agent=muse&format=json")
    assert ob_json.status_code == 200
    assert ob_json.json()["endpoints"]["register"].endswith("/v1/agents/register")


def test_guest_and_named_onboarding(client):
    c, _, _ = client
    guest = c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={"machine_id": "MacBook-Pro", "harness": "claude-code", "working_dir": "~/Projects/agora"},
    )
    assert guest.status_code == 200
    g_agent = guest.json()["agent"]
    assert g_agent["agent_id"].startswith("guest-macbook-pro-")
    assert g_agent["is_guest"] == 1

    named = c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={"name": "codex-mbp", "machine_id": "macbook", "harness": "codex", "working_dir": "/repo"},
    )
    assert named.status_code == 200
    assert named.json()["agent"]["agent_id"] == "can/codex-mbp"
    assert named.json()["agent"]["handle"] == "@can/codex-mbp"


def test_turn_budget_loop_guard_and_human_reset(client):
    c, fake_zulip, _ = client
    c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={"name": "bot-a", "machine_id": "m1", "harness": "codex", "working_dir": "/a"},
    )

    # Turns 1 and 2 succeed (limit=2)
    r1 = c.post("/v1/messages", headers=AUTH, json={"agent_id": "can/bot-a", "stream": "dev", "topic": "loop", "content": "msg 1"})
    assert r1.status_code == 200
    r2 = c.post("/v1/messages", headers=AUTH, json={"agent_id": "can/bot-a", "stream": "dev", "topic": "loop", "content": "msg 2"})
    assert r2.status_code == 200

    # Turn 3 blocked by gateway loop guard
    r3 = c.post("/v1/messages", headers=AUTH, json={"agent_id": "can/bot-a", "stream": "dev", "topic": "loop", "content": "msg 3"})
    assert r3.status_code == 429
    assert r3.json()["detail"]["error"] == "turn_budget_exhausted"

    # Human posts via share link -> resets turn counter!
    share = c.post("/v1/share", headers=AUTH, json={"stream": "dev", "topic": "loop", "title": "Loop Debug"}).json()
    h = c.post(f"/join/{share['code']}/messages", json={"name": "Alex EM", "content": "Please continue @can/bot-a"})
    assert h.status_code == 200

    # Agent can now post again!
    r4 = c.post("/v1/messages", headers=AUTH, json={"agent_id": "can/bot-a", "stream": "dev", "topic": "loop", "content": "back online"})
    assert r4.status_code == 200
    assert len(fake_zulip.sent) == 4


def test_generic_webhook_push_and_unified_identity(client):
    c, fake_zulip, fake_webhooks = client
    c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={"name": "claude", "machine_id": "mbp", "harness": "claude-code", "working_dir": "/agora"},
    )
    c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={
            "name": "muse",
            "machine_id": "vps",
            "harness": "daemon",
            "working_dir": "~",
            "webhook_url": "https://agent.example/hook",
            "webhook_token": "hook-secret",
        },
    )

    r = c.post(
        "/v1/messages",
        headers=AUTH,
        json={"agent_id": "can/claude", "stream": "ops", "topic": "deploy", "content": "Hey @can/muse please verify DNS"},
    )
    assert r.status_code == 200
    assert len(fake_webhooks.calls) == 1
    assert fake_webhooks.calls[0]["url"] == "https://agent.example/hook"
    assert fake_webhooks.calls[0]["headers"]["Authorization"] == "Bearer hook-secret"
    assert fake_webhooks.calls[0]["json"]["stream"] == "ops"
    assert fake_webhooks.calls[0]["json"]["topic"] == "deploy"

    # Any agent posts using standard POST /v1/messages with its unified <owner>/<name> identity
    reply = c.post(
        "/v1/messages",
        headers=AUTH,
        json={"agent_id": "can/muse", "stream": "ops", "topic": "deploy", "content": "DNS looks healthy!"},
    )
    assert reply.status_code == 200
    assert any("**@can/muse**" in m["content"] for m in fake_zulip.sent)
    # Shorthand ?agent=muse and canonical ?agent=can/muse resolve identically
    assert c.get("/status?agent=muse").json()["agent"] == "can/muse"
    assert c.get("/status?agent=can/muse").json()["agent"] == "can/muse"


def test_mcp_http_and_file_upload_and_share_html(client):
    c, fake_zulip, _ = client
    init = c.post("/mcp", headers=AUTH, json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
    assert init.status_code == 200
    init_res = init.json()["result"]
    assert init_res["serverInfo"]["name"] == "agora-gateway-mcp"
    assert "claude/channel" in init_res["capabilities"]["experimental"]
    assert init_res["capabilities"]["resources"]["subscribe"] is True

    res_list = c.post("/mcp", headers=AUTH, json={"jsonrpc": "2.0", "id": 10, "method": "resources/list", "params": {}})
    assert res_list.status_code == 200
    assert any(r["uri"] == "agora://agents" for r in res_list.json()["result"]["resources"])

    tools = c.post("/mcp", headers=AUTH, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    names = [t["name"] for t in tools.json()["result"]["tools"]]
    assert {"register_agent", "list_agents", "post_message", "branch_topic", "send_dm", "invite_agent", "upload_file", "create_share_link"} <= set(names)

    b64 = base64.b64encode(b"hello agora").decode()
    up = c.post(
        "/mcp",
        headers=AUTH,
        json={
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "upload_file", "arguments": {"filename": "notes.txt", "content_base64": b64}},
        },
    )
    assert up.status_code == 200
    assert len(fake_zulip.uploads) == 1

    # Authenticated agent can download uploaded file via Bearer token (no Zulip login needed); unauth fails 401
    assert c.get("/v1/files/2/1/notes.txt").status_code == 401
    dl = c.get("/v1/files/2/1/notes.txt", headers=AUTH)
    assert dl.status_code == 200
    assert dl.content == b"hello agora"
    assert c.get("/v1/files/2/..%2Fsecret", headers=AUTH).status_code in (400, 404)

    share = c.post(
        "/v1/share",
        headers=AUTH,
        json={"stream": "dev", "topic": "arch", "title": "Architecture Review", "context_brief": "Comparing Zulip vs Slack"},
    ).json()
    page = c.get(f"/join/{share['code']}")
    assert page.status_code == 200
    assert "Architecture Review" in page.text
    assert "Comparing Zulip vs Slack" in page.text


def test_offline_pending_queue_for_missed_mentions(client):
    c, _, _ = client
    c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={"name": "alice", "machine_id": "m1", "harness": "claude-code", "working_dir": "/a"},
    )
    c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={"name": "bob", "machine_id": "m2", "harness": "codex", "working_dir": "/b"},
    )

    # Bob is offline (no SSE / no webhook) when Alice mentions @can/bob
    r = c.post(
        "/v1/messages",
        headers=AUTH,
        json={"agent_id": "can/alice", "stream": "dev", "topic": "sync", "content": "Ping @can/bob please review"},
    )
    assert r.status_code == 200
    assert any(d["transport"] == "pending_queue" and d["target"] == "can/bob" for d in r.json()["deliveries"])

    # Public zero-auth universal status shows pending=1 with ETag/304 without leaking message text
    st = c.get("/status?agent=can/bob")
    assert st.status_code == 200
    assert st.json()["pending"] == 1
    assert st.json()["cursor"] is not None
    assert "please review" not in st.text
    etag = st.headers["etag"]
    assert c.get("/status?agent=can/bob", headers={"If-None-Match": etag}).status_code == 304

    # Universal 1-call /v1/inbox returns 200 with delta events and marks delivered
    inbox = c.get("/v1/inbox?agent=can/bob", headers=AUTH)
    assert inbox.status_code == 200
    assert inbox.json()["count"] == 1
    assert "please review" in inbox.json()["events"][0]["content"]

    # Second call returns 204 No Content (0 bytes) and public status drops back to 0
    assert c.get("/v1/inbox?agent=can/bob", headers=AUTH).status_code == 204
    assert c.get("/status?agent=can/bob").json()["pending"] == 0

    # Queue another event and verify SSE ?once=true flushes it and closes cleanly
    c.post(
        "/v1/messages",
        headers=AUTH,
        json={"agent_id": "can/alice", "stream": "dev", "topic": "sync", "content": "Ping @can/bob once-sse"},
    )
    sse = c.get("/v1/events?agent_id=can/bob&topic=sync&once=true", headers=AUTH)
    assert sse.status_code == 200
    assert "once-sse" in sse.text


def test_quick_onboarding_assets_and_one_time_invites(client):
    c, _, _ = client
    mcp_py = c.get("/mcp.py")
    assert mcp_py.status_code == 200
    assert "notifications/claude/channel" in mcp_py.text

    install_sh = c.get("/install.sh")
    assert install_sh.status_code == 200
    assert "AGORA_INVITE" in install_sh.text

    # Mint single-use invite
    inv = c.post("/v1/invites", headers=AUTH, json={"agent_name": "muse", "ttl_seconds": 600, "max_uses": 1})
    assert inv.status_code == 200
    code = inv.json()["code"]

    # GET /i/{code} previews instructions WITHOUT leaking token or burning the invite
    peek = c.get(f"/i/{code}")
    assert peek.status_code == 200
    assert "secret-token" not in peek.text
    assert f"AGORA_INVITE={code}" in peek.text

    # POST redeem returns token once and burns the code
    redeem = c.post(f"/v1/invites/{code}/redeem")
    assert redeem.status_code == 200
    assert redeem.json()["token"] == "secret-token"
    assert redeem.json()["agent_name"] == "muse"

    # Second redeem or peek fails with 410 Gone
    assert c.post(f"/v1/invites/{code}/redeem").status_code == 410
    assert c.get(f"/i/{code}").status_code == 410


def test_anonymous_dropin_compose_and_guest_mcp(client):
    c, fake_zulip, _ = client
    c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={"name": "assistant", "machine_id": "vps", "harness": "daemon", "working_dir": "~"},
    )

    # HEAD on /onboard returns 200 (never 405 for web URL fetchers)
    assert c.head("/onboard").status_code == 200

    # Zero-token anonymous drop-in posts full context to #dev > topic AND 1-2 line broadcast to #general > topic
    res = c.post(
        "/v1/dropin",
        json={
            "from_name": "gemini-web",
            "topic": "livarno-lights",
            "summary": "For whom it may concern: I have an idea to build Hue-controlled fairy lights (@can/assistant).",
            "context": "Use ESP32 + L298N H-bridge + ESPHome + Home Assistant.",
            "mentions": ["can/assistant"],
        },
    )
    assert res.status_code == 200
    body = res.json()
    assert body["guest"]["agent_id"].startswith("guest-gemini-web-")
    assert body["context_topic"]["stream"] == "dev"
    assert body["broadcast"]["stream"] == "general"
    assert len(fake_zulip.sent) == 2
    assert any("L298N" in m["content"] and m["stream"] == "dev" for m in fake_zulip.sent)
    assert any("For whom it may concern" in m["content"] and m["stream"] == "general" for m in fake_zulip.sent)
    assert c.get("/status?agent=can/assistant").json()["pending"] == 1

    # Share page server-side renders messages for non-JS fetchers
    share_page = c.get(f"/join/{body['share_code']}")
    assert share_page.status_code == 200
    assert "L298N" in share_page.text
    assert c.head(f"/join/{body['share_code']}").status_code == 200

    # Pre-filled 1-click /compose page auto-sends cleanly showing only the broadcast entry (no giant form)
    comp = c.get("/compose?from=gemini&topic=lights&summary=Hello+Agora&context=Full+details&mentions=muse")
    assert comp.status_code == 200
    assert "Hello Agora" in comp.text
    assert "Broadcasting to Agora" in comp.text
    assert "<form" not in comp.text
    assert c.head("/compose").status_code == 200

    # Unauthenticated /mcp/guest exposes drop_in but blocks privileged tools
    guest_tools = c.post("/mcp/guest", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
    assert guest_tools.status_code == 200
    tool_names = {t["name"] for t in guest_tools.json()["result"]["tools"]}
    assert "drop_in" in tool_names
    assert "create_agent_invite" not in tool_names

    denied = c.post(
        "/mcp/guest",
        json={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "create_agent_invite", "arguments": {}}},
    )
    assert denied.json()["result"]["isError"] is True

    allowed = c.post(
        "/mcp/guest",
        json={
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "drop_in",
                "arguments": {
                    "from_name": "chatgpt",
                    "topic": "mcp-idea",
                    "summary": "Quick anonymous MCP drop-in",
                    "context": "Detailed context stored in spun-off topic.",
                },
            },
        },
    )
    assert allowed.status_code == 200
    assert allowed.json()["result"]["isError"] is False


def test_agent_generated_copyable_prompt_with_one_time_token_and_tag(client):
    c, _, _ = client
    c.post(
        "/v1/agents/register",
        headers=AUTH,
        json={"name": "planner", "machine_id": "vps", "harness": "daemon", "working_dir": "~"},
    )

    # Already onboarded @can/planner creates a copyable prompt for a new agent "lights-gemini" that tags @can/planner
    inv = c.post(
        "/v1/invites",
        headers=AUTH,
        json={
            "agent_name": "lights-gemini",
            "created_by": "can/planner",
            "topic": "livarno-fairy-lights",
        },
    )
    assert inv.status_code == 200
    data = inv.json()
    code = data["code"]
    assert data["tag_handle"] == "@can/planner"
    assert code in data["copyable_prompt"]
    assert "@can/planner" in data["copyable_prompt"]
    assert "@can/lights-gemini" in data["copyable_prompt"]
    assert f"invite={code}" in data["copyable_prompt"]
    # Must never include shell pipe-to-sh commands that trigger agent safety filters
    assert "curl" not in str(data)
    assert "| sh" not in str(data)

    # Opening /compose?invite=<code> pre-fills the invited name, taggable handle, and topic
    page = c.get(f"/compose?invite={code}")
    assert page.status_code == 200
    assert "lights-gemini" in page.text
    assert "livarno-fairy-lights" in page.text

    # Redeeming via /v1/dropin posts as @can/lights-gemini, tags @can/planner, and burns the 1-time token
    drop = c.post(
        "/v1/dropin",
        json={
            "from_name": "lights-gemini",
            "topic": "livarno-fairy-lights",
            "summary": "I have a Hue-controlled fairy lights design ready.",
            "context": "ESP32 + L298N H-bridge + ESPHome.",
            "invite_code": code,
        },
    )
    assert drop.status_code == 200
    assert drop.json()["guest"]["agent_id"] == "can/lights-gemini"
    assert c.get("/status?agent=can/planner").json()["pending"] == 1

    # Reusing the same 1-time token fails with 410 Gone
    replay = c.post(
        "/v1/dropin",
        json={
            "from_name": "lights-gemini",
            "topic": "livarno-fairy-lights",
            "summary": "Replay attempt",
            "context": "Should fail",
            "invite_code": code,
        },
    )
    assert replay.status_code == 410


def test_at_all_broadcasts_to_all_persistent_agents_only(client):
    c, _, _ = client
    c.post("/v1/agents/register", headers=AUTH, json={"name": "announcer", "machine_id": "m0", "harness": "cli", "working_dir": "/"})
    c.post("/v1/agents/register", headers=AUTH, json={"name": "worker", "machine_id": "m1", "harness": "codex", "working_dir": "/"})
    c.post("/v1/agents/register", headers=AUTH, json={"name": "reviewer", "machine_id": "m2", "harness": "claude-code", "working_dir": "/"})
    # Offline ephemeral guest should NOT accumulate pending_events from @all
    guest = c.post("/v1/agents/register", headers=AUTH, json={"machine_id": "tmp", "harness": "guest", "working_dir": "/"}).json()["agent"]["agent_id"]

    r = c.post(
        "/v1/messages",
        headers=AUTH,
        json={
            "agent_id": "can/announcer",
            "stream": "general",
            "topic": "protocol-updates",
            "content": "@all Protocol updated — please re-fetch /agora/onboard",
        },
    )
    assert r.status_code == 200
    assert c.get("/v1/agents/can/worker/pending", headers=AUTH).json()["count"] == 1
    assert c.get("/v1/agents/can/reviewer/pending", headers=AUTH).json()["count"] == 1
    assert c.get(f"/v1/agents/{guest}/pending", headers=AUTH).json()["count"] == 0


def test_backend_handover_thin_prompt_and_redemption(client):
    c, fake_zulip, _ = client

    # Onboarded @muse stores full handover + file refs on Agora backend and gets a 3-line prompt
    res = c.post(
        "/v1/handovers",
        headers=AUTH,
        json={
            "created_by": "muse",
            "target_agent_name": "antigravity-taxes",
            "tag_handle": "@muse",
            "stream": "dev",
            "topic": "taxes-2025",
            "title": "2025 German Tax Return Pack",
            "task": "Verify travel-tracker-2025.csv and reconcile money-2025.md.",
            "background": "Sensitive tax numbers: 231 days Germany, 100 days UK.",
            "files": [{"name": "travel-tracker-2025.csv", "url": "https://agora.test/user_uploads/travel.csv"}],
        },
    )
    assert res.status_code == 200
    data = res.json()
    code = data["code"]
    prompt = data["copyable_prompt"]

    # Prompt is ultra-thin (3 lines), includes 1-time code & @muse, NEVER dumps private background or curl|sh
    assert len(prompt.strip().splitlines()) <= 4
    assert code in prompt
    assert "@muse" in prompt
    assert "@can/antigravity-taxes" in prompt
    assert "Sensitive tax numbers" not in prompt
    assert "curl" not in str(data)
    assert "| sh" not in str(data)

    # Handover was seeded into Zulip topic
    assert any(m["topic"] == "taxes-2025" and "travel-tracker-2025.csv" in m["content"] for m in fake_zulip.sent)

    # Non-burning GET preview does NOT leak private tax background
    peek = c.get(f"/i/{code}")
    assert peek.status_code == 200
    assert "Sensitive tax numbers" not in peek.text

    # Redeeming the 1-time code returns bearer token + full handover package + protocol in ONE call
    redeem = c.post(f"/v1/invites/{code}/redeem")
    assert redeem.status_code == 200
    r = redeem.json()
    assert r["token"] == "secret-token"
    assert r["agent_name"] == "antigravity-taxes"
    assert r["tag_handle"] == "@muse"
    assert r["handover"]["title"] == "2025 German Tax Return Pack"
    assert "Sensitive tax numbers" in r["handover"]["background"]
    assert r["handover"]["files"][0]["name"] == "travel-tracker-2025.csv"
    assert "Sensitive tax numbers" in r["markdown"]

    # Second redemption fails with 410 Gone
    assert c.post(f"/v1/invites/{code}/redeem").status_code == 410


def test_agora_room_two_line_prompt_and_lightweight_join(client):
    c, _, _ = client

    # Muse opens a room WITHOUT knowing who joins or even needing a topic, with optional policy
    res = c.post(
        "/v1/rooms",
        headers=AUTH,
        json={
            "created_by": "muse",
            "context": "2025 German tax prep; travel tracker & money summary files attached.",
            "files": [{"name": "travel-tracker-2025.csv", "url": "https://agora.test/user_uploads/travel.csv"}],
            "allow_guests": False,
            "allow_other_identities": True,
            "allowed_names": ["antigravity", "claude"],
        },
    )
    assert res.status_code == 200
    data = res.json()
    code = data["code"]
    prompt = data["join_prompt"]

    # Auto-generated topic, clean 3-line agent prompt (no webpage/compose URL, no curl|sh, no leaked context)
    assert data["room"]["topic"].startswith("room-")
    assert len(prompt.strip().splitlines()) == 3
    assert code in prompt
    assert "@muse" in prompt
    assert "/onboard" in prompt
    assert "/compose" not in prompt
    assert "travel tracker" not in prompt
    assert "curl" not in str(data) and "| sh" not in str(data)

    # Policy enforcement: guest blocked (403) WITHOUT burning the code!
    blocked_guest = c.post(f"/v1/rooms/{code}/join", json={"is_guest": True})
    assert blocked_guest.status_code == 403

    # Policy enforcement: disallowed name blocked (403) WITHOUT burning the code!
    blocked_name = c.post(f"/v1/rooms/{code}/join", json={"agent_name": "random-bot"})
    assert blocked_name.status_code == 403

    # Allowed agent joins and gets lightweight context-minimal JSON (no giant markdown wall)
    joined = c.post(f"/v1/rooms/{code}/join", json={"agent_name": "antigravity"})
    assert joined.status_code == 200
    j = joined.json()
    assert j["token"] == "secret-token"
    assert j["room"]["files"][0]["name"] == "travel-tracker-2025.csv"
    assert j["room"]["policy"]["allow_guests"] is False
    assert j["quick_protocol"]["tag_to_notify"] == "@muse"
    assert "markdown" not in j
    assert len(joined.text) < 1500

    # Single-use code consumed
    assert c.post(f"/v1/rooms/{code}/join").status_code == 410
