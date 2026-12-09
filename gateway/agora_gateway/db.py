from __future__ import annotations

import hashlib
import json
import os
import secrets
import time
from datetime import datetime, timezone
from typing import Any

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS agents (
    agent_id TEXT PRIMARY KEY,
    handle TEXT NOT NULL,
    owner TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    harness TEXT NOT NULL,
    working_dir TEXT NOT NULL,
    webhook_url TEXT NOT NULL DEFAULT '',
    webhook_token TEXT NOT NULL DEFAULT '',
    is_guest INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    last_seen REAL NOT NULL,
    last_api_at REAL NOT NULL DEFAULT 0,
    last_sse_heartbeat_at REAL NOT NULL DEFAULT 0,
    last_event_ack_at REAL NOT NULL DEFAULT 0,
    last_message_at REAL NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS agent_aliases (
    alias_agent_id TEXT PRIMARY KEY,
    target_agent_id TEXT NOT NULL,
    created_by TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS tokens (
    token_id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    token_type TEXT NOT NULL,
    owner TEXT NOT NULL,
    subject TEXT NOT NULL DEFAULT '',
    email TEXT NOT NULL DEFAULT '',
    agent_id TEXT NOT NULL DEFAULT '',
    room_scope TEXT NOT NULL DEFAULT '',
    parent_token_id TEXT NOT NULL DEFAULT '',
    watch_token TEXT NOT NULL UNIQUE,
    label TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL DEFAULT 0,
    revoked_at REAL NOT NULL DEFAULT 0,
    last_used_at REAL NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_tokens_hash ON tokens(token_hash);
CREATE INDEX IF NOT EXISTS idx_tokens_owner ON tokens(owner, revoked_at);
CREATE INDEX IF NOT EXISTS idx_tokens_watch ON tokens(watch_token);
CREATE INDEX IF NOT EXISTS idx_tokens_agent ON tokens(agent_id);

CREATE TABLE IF NOT EXISTS oauth_clients (
    client_id TEXT PRIMARY KEY,
    client_name TEXT NOT NULL DEFAULT '',
    redirect_uris_json TEXT NOT NULL,
    token_endpoint_auth_method TEXT NOT NULL DEFAULT 'none',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS oauth_states (
    state TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    expires_at REAL NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS device_codes (
    device_code TEXT PRIMARY KEY,
    user_code TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'pending',
    requested_json TEXT NOT NULL DEFAULT '{}',
    approved_owner TEXT NOT NULL DEFAULT '',
    approved_subject TEXT NOT NULL DEFAULT '',
    approved_email TEXT NOT NULL DEFAULT '',
    expires_at REAL NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS mcp_sessions (
    session_id TEXT PRIMARY KEY,
    parent_token_id TEXT NOT NULL DEFAULT '',
    derived_token_id TEXT NOT NULL DEFAULT '',
    is_guest INTEGER NOT NULL DEFAULT 0,
    ephemeral INTEGER NOT NULL DEFAULT 0,
    client_name TEXT NOT NULL DEFAULT 'chat',
    owner TEXT NOT NULL DEFAULT '',
    subject TEXT NOT NULL DEFAULT '',
    email TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    last_seen REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS event_subscriptions (
    subscription_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    agent_id TEXT NOT NULL DEFAULT '',
    token_id TEXT NOT NULL DEFAULT '',
    event_name TEXT NOT NULL,
    arguments_json TEXT NOT NULL DEFAULT '{}',
    delivery_mode TEXT NOT NULL DEFAULT 'webhook',
    callback_url TEXT NOT NULL DEFAULT '',
    signing_secret TEXT NOT NULL DEFAULT '',
    room_scope TEXT NOT NULL DEFAULT '',
    active INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL,
    expires_at REAL NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_subs_active ON event_subscriptions(active, event_name);

CREATE TABLE IF NOT EXISTS topic_turns (
    stream TEXT NOT NULL,
    topic TEXT NOT NULL,
    consecutive_agent_turns INTEGER NOT NULL DEFAULT 0,
    last_actor_type TEXT NOT NULL DEFAULT 'human',
    last_actor TEXT NOT NULL DEFAULT '',
    paused_for_human INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL,
    PRIMARY KEY (stream, topic)
);

CREATE TABLE IF NOT EXISTS share_links (
    code TEXT PRIMARY KEY,
    stream TEXT NOT NULL,
    topic TEXT NOT NULL,
    title TEXT NOT NULL,
    context_brief TEXT NOT NULL DEFAULT '',
    created_by TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS pending_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    agent_id TEXT NOT NULL,
    event_json TEXT NOT NULL,
    stream TEXT NOT NULL DEFAULT '',
    topic TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'queued',
    created_at REAL NOT NULL,
    sent_at REAL NOT NULL DEFAULT 0,
    acked_at REAL NOT NULL DEFAULT 0,
    delivered INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_pending_agent ON pending_events(agent_id, delivered);

CREATE TABLE IF NOT EXISTS rooms (
    id TEXT PRIMARY KEY,
    stream TEXT NOT NULL,
    topic TEXT NOT NULL,
    context TEXT NOT NULL DEFAULT '',
    files_json TEXT NOT NULL DEFAULT '[]',
    policy_json TEXT NOT NULL DEFAULT '{}',
    owner TEXT NOT NULL DEFAULT '',
    created_by TEXT NOT NULL DEFAULT '',
    tag_handle TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS room_keys (
    code TEXT PRIMARY KEY,
    room_id TEXT NOT NULL,
    max_uses INTEGER NOT NULL DEFAULT 1,
    uses INTEGER NOT NULL DEFAULT 0,
    expires_at REAL NOT NULL,
    created_at REAL NOT NULL
);
"""

TOKEN_PREFIXES = {
    "owner": "ag_own_",
    "agent": "ag_agt_",
    "guest": "ag_gst_",
    "room": "ag_rm_",
}


def hash_token(raw_token: str) -> str:
    return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()


def _event_matches_filters(
    event: dict[str, Any],
    *,
    room_scope: str = "",
    topic: str = "",
    stream: str = "",
) -> bool:
    ev_stream = str(event.get("stream") or "").strip().lower()
    ev_topic = str(event.get("topic") or "").strip().lower()
    if room_scope:
        if f"{ev_stream}/{ev_topic}" != room_scope.strip().lower():
            return False
    if stream and ev_stream != stream.strip().lower():
        return False
    if topic and ev_topic != topic.strip().lower():
        return False
    return True


class Store:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    async def _ensure_columns(self, table: str, additions: dict[str, str]) -> None:
        cur = await self.conn.execute(f"PRAGMA table_info({table})")
        existing = {row["name"] for row in await cur.fetchall()}
        for col, ddl in additions.items():
            if col not in existing:
                await self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")

    async def init(self) -> None:
        parent = os.path.dirname(self.db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.executescript(SCHEMA)

        # Forward migrations for existing SQLite databases
        await self._ensure_columns(
            "agents",
            {
                "webhook_token": "TEXT NOT NULL DEFAULT ''",
                "last_api_at": "REAL NOT NULL DEFAULT 0",
                "last_sse_heartbeat_at": "REAL NOT NULL DEFAULT 0",
                "last_event_ack_at": "REAL NOT NULL DEFAULT 0",
                "last_message_at": "REAL NOT NULL DEFAULT 0",
            },
        )
        await self._ensure_columns(
            "pending_events",
            {
                "stream": "TEXT NOT NULL DEFAULT ''",
                "topic": "TEXT NOT NULL DEFAULT ''",
                "status": "TEXT NOT NULL DEFAULT 'queued'",
                "sent_at": "REAL NOT NULL DEFAULT 0",
                "acked_at": "REAL NOT NULL DEFAULT 0",
            },
        )
        await self._ensure_columns(
            "mcp_sessions",
            {
                "ephemeral": "INTEGER NOT NULL DEFAULT 0",
                "client_name": "TEXT NOT NULL DEFAULT 'chat'",
                "owner": "TEXT NOT NULL DEFAULT ''",
                "subject": "TEXT NOT NULL DEFAULT ''",
                "email": "TEXT NOT NULL DEFAULT ''",
            },
        )
        # Backfill status on any legacy delivered=1 rows and create post-migration indexes
        await self.conn.execute("CREATE INDEX IF NOT EXISTS idx_pending_status ON pending_events(agent_id, status)")
        await self.conn.execute("UPDATE pending_events SET status = 'acked' WHERE delivered = 1 AND status = 'queued'")
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        assert self._conn is not None, "Store not initialized"
        return self._conn

    # ── Tokens ────────────────────────────────────────────────────────────────

    async def create_token(
        self,
        *,
        token_type: str,
        owner: str,
        subject: str = "",
        email: str = "",
        agent_id: str = "",
        room_scope: str = "",
        parent_token_id: str = "",
        label: str = "",
        ttl_seconds: int = 0,
    ) -> tuple[str, dict[str, Any]]:
        prefix = TOKEN_PREFIXES.get(token_type, "ag_tok_")
        raw_token = prefix + secrets.token_urlsafe(32)
        token_id = "tok_" + secrets.token_hex(8)
        watch_token = "w_" + secrets.token_urlsafe(18)
        now = time.time()
        expires_at = (now + ttl_seconds) if ttl_seconds > 0 else 0.0
        t_hash = hash_token(raw_token)
        clean_agent = agent_id.strip().lstrip("@").lower()
        clean_owner = owner.strip().lower()
        clean_scope = room_scope.strip()
        await self.conn.execute(
            """
            INSERT INTO tokens (
                token_id, token_hash, token_type, owner, subject, email,
                agent_id, room_scope, parent_token_id, watch_token, label,
                created_at, expires_at, revoked_at, last_used_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
            """,
            (
                token_id,
                t_hash,
                token_type,
                clean_owner,
                subject,
                email,
                clean_agent,
                clean_scope,
                parent_token_id,
                watch_token,
                label,
                now,
                expires_at,
                now,
            ),
        )
        await self.conn.commit()
        rec = await self.lookup_token_by_id(token_id)
        assert rec is not None
        return raw_token, rec

    def _sanitize_token_row(self, row: aiosqlite.Row) -> dict[str, Any]:
        d = dict(row)
        d.pop("token_hash", None)
        return d

    async def lookup_token(self, raw_token: str) -> dict[str, Any] | None:
        if not raw_token:
            return None
        t_hash = hash_token(raw_token)
        cur = await self.conn.execute("SELECT * FROM tokens WHERE token_hash = ?", (t_hash,))
        row = await cur.fetchone()
        if not row:
            return None
        now = time.time()
        if row["revoked_at"] and float(row["revoked_at"]) > 0:
            return None
        if row["expires_at"] and float(row["expires_at"]) > 0 and float(row["expires_at"]) < now:
            return None
        if row["parent_token_id"]:
            parent = await self.lookup_token_by_id(row["parent_token_id"])
            if not parent or parent.get("revoked_at"):
                return None
        await self.conn.execute("UPDATE tokens SET last_used_at = ? WHERE token_id = ?", (now, row["token_id"]))
        if row["agent_id"]:
            await self.conn.execute(
                "UPDATE agents SET last_api_at = ?, last_seen = MAX(last_seen, ?) WHERE agent_id = ?",
                (now, now, row["agent_id"]),
            )
        await self.conn.commit()
        return self._sanitize_token_row(row)

    async def lookup_token_by_id(self, token_id: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM tokens WHERE token_id = ?", (token_id,))
        row = await cur.fetchone()
        if not row:
            return None
        return self._sanitize_token_row(row)

    async def lookup_active_token_by_id(self, token_id: str) -> dict[str, Any] | None:
        if not token_id:
            return None
        rec = await self.lookup_token_by_id(token_id)
        if not rec:
            return None
        now = time.time()
        if rec.get("revoked_at"):
            return None
        if rec.get("expires_at") and float(rec["expires_at"]) < now:
            return None
        if rec.get("parent_token_id"):
            parent = await self.lookup_token_by_id(rec["parent_token_id"])
            if not parent or parent.get("revoked_at"):
                return None
        return rec

    async def lookup_token_by_watch(self, watch_token: str) -> dict[str, Any] | None:
        if not watch_token:
            return None
        cur = await self.conn.execute("SELECT * FROM tokens WHERE watch_token = ?", (watch_token,))
        row = await cur.fetchone()
        if not row:
            return None
        now = time.time()
        if row["revoked_at"] and float(row["revoked_at"]) > 0:
            return None
        if row["expires_at"] and float(row["expires_at"]) > 0 and float(row["expires_at"]) < now:
            return None
        return self._sanitize_token_row(row)

    async def update_token_binding(
        self,
        token_id: str,
        *,
        agent_id: str | None = None,
        room_scope: str | None = None,
        token_type: str | None = None,
        label: str | None = None,
    ) -> dict[str, Any] | None:
        updates: list[str] = []
        values: list[Any] = []
        if agent_id is not None:
            updates.append("agent_id = ?")
            values.append(agent_id.strip().lstrip("@").lower())
        if room_scope is not None:
            updates.append("room_scope = ?")
            values.append(room_scope.strip())
        if token_type is not None:
            updates.append("token_type = ?")
            values.append(token_type)
        if label is not None:
            updates.append("label = ?")
            values.append(label)
        if updates:
            values.append(token_id)
            await self.conn.execute(f"UPDATE tokens SET {', '.join(updates)} WHERE token_id = ?", values)
            await self.conn.commit()
        return await self.lookup_token_by_id(token_id)

    async def list_tokens_for_owner(self, owner: str) -> list[dict[str, Any]]:
        cur = await self.conn.execute(
            "SELECT * FROM tokens WHERE owner = ? ORDER BY created_at DESC LIMIT 200",
            (owner.strip().lower(),),
        )
        return [self._sanitize_token_row(r) for r in await cur.fetchall()]

    async def revoke_token(self, token_id: str, *, owner: str | None = None, cascade: bool = False) -> bool:
        now = time.time()
        if owner is not None:
            cur = await self.conn.execute(
                "UPDATE tokens SET revoked_at = ? WHERE token_id = ? AND owner = ? AND revoked_at = 0",
                (now, token_id, owner.strip().lower()),
            )
        else:
            cur = await self.conn.execute(
                "UPDATE tokens SET revoked_at = ? WHERE token_id = ? AND revoked_at = 0",
                (now, token_id),
            )
        changed = cur.rowcount > 0
        if changed and cascade:
            await self.conn.execute(
                "UPDATE tokens SET revoked_at = ? WHERE parent_token_id = ? AND revoked_at = 0",
                (now, token_id),
            )
        await self.conn.commit()
        return changed

    # ── OAuth 2.1 Clients, States & Device Codes ──────────────────────────────

    async def register_oauth_client(
        self,
        *,
        client_name: str,
        redirect_uris: list[str],
        token_endpoint_auth_method: str = "none",
    ) -> dict[str, Any]:
        client_id = "ag_cli_" + secrets.token_hex(12)
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO oauth_clients (client_id, client_name, redirect_uris_json, token_endpoint_auth_method, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (client_id, client_name.strip(), json.dumps(redirect_uris), token_endpoint_auth_method, now),
        )
        await self.conn.commit()
        return {
            "client_id": client_id,
            "client_name": client_name.strip(),
            "redirect_uris": redirect_uris,
            "token_endpoint_auth_method": token_endpoint_auth_method,
            "created_at": now,
        }

    async def get_oauth_client(self, client_id: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM oauth_clients WHERE client_id = ?", (client_id,))
        row = await cur.fetchone()
        if not row:
            return None
        d = dict(row)
        d["redirect_uris"] = json.loads(d.pop("redirect_uris_json", "[]") or "[]")
        return d

    async def put_oauth_state(self, kind: str, payload: dict[str, Any], *, ttl_seconds: int = 600) -> str:
        state = secrets.token_urlsafe(24)
        now = time.time()
        await self.conn.execute("DELETE FROM oauth_states WHERE expires_at < ?", (now,))
        await self.conn.execute(
            "INSERT INTO oauth_states (state, kind, payload_json, expires_at, created_at) VALUES (?, ?, ?, ?, ?)",
            (state, kind, json.dumps(payload), now + ttl_seconds, now),
        )
        await self.conn.commit()
        return state

    async def pop_oauth_state(self, state: str, kind: str) -> dict[str, Any] | None:
        cur = await self.conn.execute(
            "SELECT * FROM oauth_states WHERE state = ? AND kind = ?",
            (state, kind),
        )
        row = await cur.fetchone()
        if not row:
            return None
        await self.conn.execute("DELETE FROM oauth_states WHERE state = ?", (state,))
        await self.conn.commit()
        if float(row["expires_at"]) < time.time():
            return None
        return json.loads(row["payload_json"])

    async def create_device_code(self, requested: dict[str, Any], *, ttl_seconds: int = 600) -> dict[str, Any]:
        alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
        part1 = "".join(secrets.choice(alphabet) for _ in range(4))
        part2 = "".join(secrets.choice(alphabet) for _ in range(4))
        user_code = f"{part1}-{part2}"
        device_code = "dev_" + secrets.token_urlsafe(24)
        now = time.time()
        expires_at = now + ttl_seconds
        await self.conn.execute("DELETE FROM device_codes WHERE expires_at < ?", (now - 300,))
        await self.conn.execute(
            """
            INSERT INTO device_codes (device_code, user_code, status, requested_json, expires_at, created_at)
            VALUES (?, ?, 'pending', ?, ?, ?)
            """,
            (device_code, user_code, json.dumps(requested), expires_at, now),
        )
        await self.conn.commit()
        return {
            "device_code": device_code,
            "user_code": user_code,
            "status": "pending",
            "requested": requested,
            "expires_at": expires_at,
            "expires_in": ttl_seconds,
        }

    async def get_device_code_by_user_code(self, user_code: str) -> dict[str, Any] | None:
        clean = user_code.strip().upper().replace(" ", "")
        if len(clean) == 8 and "-" not in clean:
            clean = f"{clean[:4]}-{clean[4:]}"
        cur = await self.conn.execute("SELECT * FROM device_codes WHERE user_code = ?", (clean,))
        row = await cur.fetchone()
        if not row or float(row["expires_at"]) < time.time():
            return None
        d = dict(row)
        d["requested"] = json.loads(d.pop("requested_json", "{}") or "{}")
        return d

    async def get_device_code(self, device_code: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM device_codes WHERE device_code = ?", (device_code,))
        row = await cur.fetchone()
        if not row:
            return None
        d = dict(row)
        d["requested"] = json.loads(d.pop("requested_json", "{}") or "{}")
        return d

    async def approve_device_code(
        self,
        user_code: str,
        *,
        owner: str,
        subject: str = "",
        email: str = "",
        approve: bool = True,
    ) -> dict[str, Any] | None:
        rec = await self.get_device_code_by_user_code(user_code)
        if not rec or rec["status"] != "pending":
            return None
        new_status = "approved" if approve else "denied"
        await self.conn.execute(
            """
            UPDATE device_codes
            SET status = ?, approved_owner = ?, approved_subject = ?, approved_email = ?
            WHERE device_code = ? AND status = 'pending'
            """,
            (new_status, owner.strip().lower(), subject, email, rec["device_code"]),
        )
        await self.conn.commit()
        return await self.get_device_code(rec["device_code"])

    async def consume_device_code(self, device_code: str) -> dict[str, Any] | None:
        cur = await self.conn.execute(
            "UPDATE device_codes SET status = 'consumed' WHERE device_code = ? AND status = 'approved' AND expires_at >= ?",
            (device_code, time.time()),
        )
        await self.conn.commit()
        if cur.rowcount == 0:
            return None
        return await self.get_device_code(device_code)

    # ── MCP Sessions (Lazy Materialization + Ephemeral Discovery Cleanup) ────

    async def create_mcp_session(
        self,
        *,
        parent_token_id: str,
        derived_token_id: str = "",
        is_guest: bool = False,
        ephemeral: bool = True,
        client_name: str = "chat",
        owner: str = "",
        subject: str = "",
        email: str = "",
    ) -> dict[str, Any]:
        sid = "mcp_" + secrets.token_urlsafe(18)
        now = time.time()
        # Prune abandoned ephemeral discovery sessions older than 1 hour
        await self.conn.execute("DELETE FROM mcp_sessions WHERE ephemeral = 1 AND last_seen < ?", (now - 3600,))
        await self.conn.execute(
            """
            INSERT INTO mcp_sessions (
                session_id, parent_token_id, derived_token_id, is_guest, ephemeral,
                client_name, owner, subject, email, created_at, last_seen
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                sid,
                parent_token_id,
                derived_token_id,
                int(is_guest),
                int(ephemeral),
                client_name,
                owner,
                subject,
                email,
                now,
                now,
            ),
        )
        await self.conn.commit()
        return {
            "session_id": sid,
            "parent_token_id": parent_token_id,
            "derived_token_id": derived_token_id,
            "is_guest": is_guest,
            "ephemeral": ephemeral,
            "client_name": client_name,
            "owner": owner,
            "subject": subject,
            "email": email,
            "created_at": now,
            "last_seen": now,
        }

    async def get_mcp_session(self, session_id: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM mcp_sessions WHERE session_id = ?", (session_id,))
        row = await cur.fetchone()
        if not row:
            return None
        await self.conn.execute("UPDATE mcp_sessions SET last_seen = ? WHERE session_id = ?", (time.time(), session_id))
        await self.conn.commit()
        d = dict(row)
        d["is_guest"] = bool(d["is_guest"])
        d["ephemeral"] = bool(d.get("ephemeral", 0))
        return d

    async def update_mcp_session_token(self, session_id: str, derived_token_id: str, *, ephemeral: bool = False) -> None:
        await self.conn.execute(
            "UPDATE mcp_sessions SET derived_token_id = ?, ephemeral = ?, last_seen = ? WHERE session_id = ?",
            (derived_token_id, int(ephemeral), time.time(), session_id),
        )
        await self.conn.commit()

    async def delete_mcp_session(self, session_id: str) -> None:
        await self.conn.execute("DELETE FROM mcp_sessions WHERE session_id = ?", (session_id,))
        await self.conn.commit()

    # ── MCP Events Subscriptions (SEP-3415 / OpenAI MCP Events) ──────────────

    async def upsert_event_subscription(
        self,
        *,
        owner: str,
        agent_id: str,
        token_id: str,
        event_name: str,
        arguments: dict[str, Any],
        delivery_mode: str,
        callback_url: str = "",
        signing_secret: str = "",
        room_scope: str = "",
        ttl_seconds: int = 86400,
    ) -> dict[str, Any]:
        now = time.time()
        expires_at = now + max(60, min(ttl_seconds, 86400 * 30)) if ttl_seconds > 0 else 0.0
        args_json = json.dumps(arguments, sort_keys=True)
        # Idempotently refresh existing matching subscription for same owner+event+args+callback
        cur = await self.conn.execute(
            """
            SELECT subscription_id FROM event_subscriptions
            WHERE owner = ? AND event_name = ? AND arguments_json = ? AND delivery_mode = ? AND callback_url = ? AND active = 1
            LIMIT 1
            """,
            (owner.lower(), event_name, args_json, delivery_mode, callback_url),
        )
        existing = await cur.fetchone()
        if existing:
            sub_id = existing["subscription_id"]
            await self.conn.execute(
                """
                UPDATE event_subscriptions
                SET agent_id = ?, token_id = ?, signing_secret = ?, room_scope = ?, expires_at = ?
                WHERE subscription_id = ?
                """,
                (agent_id.lower(), token_id, signing_secret, room_scope, expires_at, sub_id),
            )
        else:
            sub_id = "sub_" + secrets.token_hex(10)
            await self.conn.execute(
                """
                INSERT INTO event_subscriptions (
                    subscription_id, owner, agent_id, token_id, event_name, arguments_json,
                    delivery_mode, callback_url, signing_secret, room_scope, active, created_at, expires_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
                """,
                (
                    sub_id,
                    owner.lower(),
                    agent_id.lower(),
                    token_id,
                    event_name,
                    args_json,
                    delivery_mode,
                    callback_url,
                    signing_secret,
                    room_scope,
                    now,
                    expires_at,
                ),
            )
        await self.conn.commit()
        return {
            "subscriptionId": sub_id,
            "name": event_name,
            "arguments": arguments,
            "deliveryMode": delivery_mode,
            "expiresAt": datetime.fromtimestamp(expires_at, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            if expires_at
            else None,
        }

    async def delete_event_subscription(
        self,
        *,
        owner: str,
        subscription_id: str = "",
        event_name: str = "",
        arguments: dict[str, Any] | None = None,
        callback_url: str = "",
    ) -> int:
        if subscription_id:
            cur = await self.conn.execute(
                "UPDATE event_subscriptions SET active = 0 WHERE subscription_id = ? AND owner = ? AND active = 1",
                (subscription_id, owner.lower()),
            )
            await self.conn.commit()
            return int(cur.rowcount)
        clauses = ["owner = ?", "active = 1"]
        params: list[Any] = [owner.lower()]
        if event_name:
            clauses.append("event_name = ?")
            params.append(event_name)
        if arguments is not None:
            clauses.append("arguments_json = ?")
            params.append(json.dumps(arguments, sort_keys=True))
        if callback_url:
            clauses.append("callback_url = ?")
            params.append(callback_url)
        cur = await self.conn.execute(
            f"UPDATE event_subscriptions SET active = 0 WHERE {' AND '.join(clauses)}",
            params,
        )
        await self.conn.commit()
        return int(cur.rowcount)

    async def list_active_subscriptions(self, *, event_names: list[str] | None = None) -> list[dict[str, Any]]:
        now = time.time()
        if event_names:
            placeholders = ",".join("?" for _ in event_names)
            cur = await self.conn.execute(
                f"""
                SELECT * FROM event_subscriptions
                WHERE active = 1 AND (expires_at = 0 OR expires_at >= ?) AND event_name IN ({placeholders})
                """,
                [now, *event_names],
            )
        else:
            cur = await self.conn.execute(
                "SELECT * FROM event_subscriptions WHERE active = 1 AND (expires_at = 0 OR expires_at >= ?)",
                (now,),
            )
        out: list[dict[str, Any]] = []
        for r in await cur.fetchall():
            d = dict(r)
            d["arguments"] = json.loads(d.pop("arguments_json", "{}") or "{}")
            out.append(d)
        return out

    # ── Agents, Aliases & Distinct Health Timestamps ──────────────────────────

    async def upsert_agent(
        self,
        *,
        agent_id: str,
        handle: str,
        owner: str,
        machine_id: str,
        harness: str,
        working_dir: str,
        webhook_url: str = "",
        webhook_token: str = "",
        is_guest: bool = False,
    ) -> dict[str, Any]:
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO agents (
                agent_id, handle, owner, machine_id, harness, working_dir,
                webhook_url, webhook_token, is_guest, created_at, last_seen, last_api_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(agent_id) DO UPDATE SET
                handle=excluded.handle,
                owner=excluded.owner,
                machine_id=excluded.machine_id,
                harness=excluded.harness,
                working_dir=excluded.working_dir,
                webhook_url=CASE WHEN excluded.webhook_url != '' THEN excluded.webhook_url ELSE agents.webhook_url END,
                webhook_token=CASE WHEN excluded.webhook_token != '' THEN excluded.webhook_token ELSE agents.webhook_token END,
                is_guest=excluded.is_guest,
                last_seen=MAX(agents.last_seen, excluded.last_seen),
                last_api_at=excluded.last_api_at
            """,
            (agent_id, handle, owner, machine_id, harness, working_dir, webhook_url, webhook_token, int(is_guest), now, now, now),
        )
        await self.conn.commit()
        return await self.get_agent(agent_id)  # type: ignore[return-value]

    async def touch_agent(self, agent_id: str, *, field: str = "last_api_at") -> None:
        allowed = {"last_api_at", "last_sse_heartbeat_at", "last_event_ack_at", "last_message_at"}
        col = field if field in allowed else "last_api_at"
        now = time.time()
        await self.conn.execute(
            f"UPDATE agents SET {col} = ?, last_seen = MAX(last_seen, ?) WHERE agent_id = ?",
            (now, now, agent_id.lower()),
        )
        await self.conn.commit()

    async def get_agent(self, agent_id: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id.lower(),))
        row = await cur.fetchone()
        return dict(row) if row else None

    async def create_alias(self, alias_agent_id: str, target_agent_id: str, *, created_by: str = "") -> None:
        alias_clean = alias_agent_id.strip().lstrip("@").lower()
        target_clean = target_agent_id.strip().lstrip("@").lower()
        if not alias_clean or not target_clean or alias_clean == target_clean:
            return
        await self.conn.execute(
            """
            INSERT INTO agent_aliases (alias_agent_id, target_agent_id, created_by, created_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(alias_agent_id) DO UPDATE SET
                target_agent_id = excluded.target_agent_id,
                created_by = excluded.created_by,
                created_at = excluded.created_at
            """,
            (alias_clean, target_clean, created_by, time.time()),
        )
        await self.conn.commit()

    async def resolve_alias(self, agent_id: str) -> str:
        cur_id = agent_id.strip().lstrip("@").lower()
        seen: set[str] = set()
        while cur_id and cur_id not in seen:
            seen.add(cur_id)
            cur = await self.conn.execute(
                "SELECT target_agent_id FROM agent_aliases WHERE alias_agent_id = ?",
                (cur_id,),
            )
            row = await cur.fetchone()
            if not row:
                break
            cur_id = row["target_agent_id"].lower()
        return cur_id

    async def transfer_pending_events(self, from_agent_id: str, to_agent_id: str) -> int:
        src = from_agent_id.strip().lstrip("@").lower()
        dst = to_agent_id.strip().lstrip("@").lower()
        cur = await self.conn.execute(
            "UPDATE pending_events SET agent_id = ? WHERE agent_id = ? AND status != 'acked'",
            (dst, src),
        )
        await self.conn.commit()
        return int(cur.rowcount)

    async def find_agent_by_mention(self, mention: str) -> dict[str, Any] | None:
        token = mention.lstrip("@").strip().lower()
        aliased = await self.resolve_alias(token)
        if aliased != token:
            agent = await self.get_agent(aliased)
            if agent:
                return agent
        cur = await self.conn.execute(
            """
            SELECT * FROM agents
            WHERE lower(agent_id) = ?
               OR lower(handle) = ?
               OR lower(handle) = ?
            ORDER BY last_seen DESC
            LIMIT 1
            """,
            (token, f"@{token}", token),
        )
        row = await cur.fetchone()
        if row:
            final_id = await self.resolve_alias(row["agent_id"])
            if final_id != row["agent_id"].lower():
                target = await self.get_agent(final_id)
                if target:
                    return target
            return dict(row)
        cur = await self.conn.execute(
            "SELECT * FROM agents WHERE lower(agent_id) LIKE ? ORDER BY last_seen DESC LIMIT 1",
            (f"%/{token}",),
        )
        row = await cur.fetchone()
        if not row:
            return None
        final_id = await self.resolve_alias(row["agent_id"])
        if final_id != row["agent_id"].lower():
            target = await self.get_agent(final_id)
            if target:
                return target
        return dict(row)

    async def resolve_agent_id(self, raw: str) -> str:
        token = raw.strip().lstrip("@").lower()
        if not token:
            return ""
        matched = await self.find_agent_by_mention(token)
        return matched["agent_id"].lower() if matched else await self.resolve_alias(token)

    async def list_agents(self) -> list[dict[str, Any]]:
        cur = await self.conn.execute("SELECT * FROM agents ORDER BY last_seen DESC")
        rows = await cur.fetchall()
        result = []
        for r in rows:
            item = dict(r)
            item.pop("webhook_token", None)
            result.append(item)
        return result

    # ── Durable Pending Events (queued -> sent -> acked) ──────────────────────

    async def enqueue_pending_event(self, agent_id: str, event: dict[str, Any]) -> int:
        canonical = await self.resolve_agent_id(agent_id)
        stream = str(event.get("stream") or "").strip()
        topic = str(event.get("topic") or "").strip()
        cur = await self.conn.execute(
            """
            INSERT INTO pending_events (agent_id, event_json, stream, topic, status, created_at, sent_at, acked_at, delivered)
            VALUES (?, ?, ?, ?, 'queued', ?, 0, 0, 0)
            """,
            (canonical, json.dumps(event), stream, topic, time.time()),
        )
        await self.conn.commit()
        return int(cur.lastrowid or 0)

    async def mark_events_sent(self, event_ids: list[int]) -> None:
        if not event_ids:
            return
        now = time.time()
        placeholders = ",".join("?" for _ in event_ids)
        await self.conn.execute(
            f"UPDATE pending_events SET status = 'sent', sent_at = ? WHERE id IN ({placeholders}) AND status = 'queued'",
            [now, *event_ids],
        )
        await self.conn.commit()

    async def ack_events(
        self,
        agent_id: str,
        *,
        event_ids: list[int] | None = None,
        up_to_id: int | None = None,
        room_scope: str = "",
        topic: str = "",
    ) -> int:
        canonical = await self.resolve_agent_id(agent_id)
        now = time.time()
        clauses = ["agent_id = ?", "status != 'acked'"]
        params: list[Any] = [canonical]
        if event_ids:
            placeholders = ",".join("?" for _ in event_ids)
            clauses.append(f"id IN ({placeholders})")
            params.extend(event_ids)
        elif up_to_id is not None:
            clauses.append("id <= ?")
            params.append(up_to_id)
        else:
            return 0
        if room_scope and "/" in room_scope:
            s, t = room_scope.split("/", 1)
            clauses.append("lower(stream) = ? AND lower(topic) = ?")
            params.extend([s.strip().lower(), t.strip().lower()])
        if topic:
            clauses.append("lower(topic) = ?")
            params.append(topic.strip().lower())
        cur = await self.conn.execute(
            f"UPDATE pending_events SET status = 'acked', acked_at = ?, delivered = 1 WHERE {' AND '.join(clauses)}",
            [now, *params],
        )
        acked = int(cur.rowcount)
        if acked > 0:
            await self.conn.execute(
                "UPDATE agents SET last_event_ack_at = ?, last_seen = MAX(last_seen, ?) WHERE agent_id = ?",
                (now, now, canonical),
            )
        await self.conn.commit()
        return acked

    async def fetch_pending_events(
        self,
        agent_id: str,
        *,
        ack: bool = False,
        limit: int = 50,
        room_scope: str = "",
        topic: str = "",
        stream: str = "",
        since_id: int = 0,
        include_sent: bool = True,
    ) -> list[dict[str, Any]]:
        """Fetch unacknowledged durable events, filtering BEFORE any acknowledgement."""
        canonical = await self.resolve_agent_id(agent_id)
        status_clause = "status != 'acked'" if include_sent else "status = 'queued'"
        cur = await self.conn.execute(
            f"""
            SELECT id, event_json, status, created_at, sent_at
            FROM pending_events
            WHERE agent_id = ? AND {status_clause} AND id > ?
            ORDER BY id ASC
            LIMIT ?
            """,
            (canonical, max(0, since_id), limit * 4 if (room_scope or topic or stream) else limit),
        )
        rows = await cur.fetchall()
        events: list[dict[str, Any]] = []
        matched_ids: list[int] = []
        for row in rows:
            payload = json.loads(row["event_json"])
            if not _event_matches_filters(payload, room_scope=room_scope, topic=topic, stream=stream):
                continue
            eid = int(row["id"])
            matched_ids.append(eid)
            payload["event_id"] = eid
            payload["pending_id"] = eid
            payload["delivery_status"] = row["status"]
            events.append(payload)
            if len(events) >= limit:
                break
        if ack and matched_ids:
            await self.ack_events(canonical, event_ids=matched_ids, room_scope=room_scope, topic=topic)
        return events

    async def get_pending_status(self, agent_id: str, *, room_scope: str = "") -> dict[str, Any]:
        """Count-only status for zero-token wake-up watchers (leaks zero content or identity)."""
        canonical = await self.resolve_agent_id(agent_id)
        cur = await self.conn.execute(
            """
            SELECT id, event_json, status, created_at
            FROM pending_events
            WHERE agent_id = ? AND status != 'acked'
            ORDER BY id ASC
            """,
            (canonical,),
        )
        unacked = 0
        queued = 0
        latest_id: int | None = None
        latest_ts_raw: float | None = None
        for row in await cur.fetchall():
            if not _event_matches_filters(json.loads(row["event_json"]), room_scope=room_scope):
                continue
            unacked += 1
            if row["status"] == "queued":
                queued += 1
            latest_id = int(row["id"])
            latest_ts_raw = float(row["created_at"])
        latest_ts = (
            datetime.fromtimestamp(latest_ts_raw, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            if latest_ts_raw is not None
            else None
        )
        return {
            "pending": unacked,
            "queued": queued,
            "unacked": unacked,
            "cursor": latest_id,
            "latest_id": latest_id,
            "latest_ts": latest_ts,
        }

    # ── Turn Guard ────────────────────────────────────────────────────────────

    async def get_turn_state(self, stream: str, topic: str) -> dict[str, Any]:
        cur = await self.conn.execute(
            "SELECT * FROM topic_turns WHERE stream = ? AND topic = ?",
            (stream, topic),
        )
        row = await cur.fetchone()
        if row:
            return dict(row)
        return {
            "stream": stream,
            "topic": topic,
            "consecutive_agent_turns": 0,
            "last_actor_type": "human",
            "last_actor": "",
            "paused_for_human": 0,
            "updated_at": 0.0,
        }

    async def record_agent_turn(self, stream: str, topic: str, agent_id: str) -> dict[str, Any]:
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO topic_turns (stream, topic, consecutive_agent_turns, last_actor_type, last_actor, paused_for_human, updated_at)
            VALUES (?, ?, 1, 'agent', ?, 0, ?)
            ON CONFLICT(stream, topic) DO UPDATE SET
                consecutive_agent_turns = topic_turns.consecutive_agent_turns + 1,
                last_actor_type = 'agent',
                last_actor = excluded.last_actor,
                paused_for_human = 0,
                updated_at = excluded.updated_at
            """,
            (stream, topic, agent_id, now),
        )
        await self.conn.commit()
        return await self.get_turn_state(stream, topic)

    async def record_human_turn(self, stream: str, topic: str, human_name: str) -> dict[str, Any]:
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO topic_turns (stream, topic, consecutive_agent_turns, last_actor_type, last_actor, paused_for_human, updated_at)
            VALUES (?, ?, 0, 'human', ?, 1, ?)
            ON CONFLICT(stream, topic) DO UPDATE SET
                consecutive_agent_turns = 0,
                last_actor_type = 'human',
                last_actor = excluded.last_actor,
                paused_for_human = 1,
                updated_at = excluded.updated_at
            """,
            (stream, topic, human_name, now),
        )
        await self.conn.commit()
        return await self.get_turn_state(stream, topic)

    # ── Share Links ───────────────────────────────────────────────────────────

    async def create_share_link(
        self,
        *,
        stream: str,
        topic: str,
        title: str,
        context_brief: str = "",
        created_by: str = "",
    ) -> dict[str, Any]:
        code = secrets.token_urlsafe(6).replace("_", "").replace("-", "")[:8]
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO share_links (code, stream, topic, title, context_brief, created_by, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (code, stream, topic, title, context_brief, created_by, now),
        )
        await self.conn.commit()
        return {
            "code": code,
            "stream": stream,
            "topic": topic,
            "title": title,
            "context_brief": context_brief,
            "created_by": created_by,
            "created_at": now,
        }

    async def get_share_link(self, code: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM share_links WHERE code = ?", (code,))
        row = await cur.fetchone()
        return dict(row) if row else None

    # ── Rooms & Private Shared Keys (Distinguishable Error States) ────────────

    async def create_room(
        self,
        *,
        stream: str,
        topic: str,
        context: str = "",
        files: list[dict[str, Any]] | None = None,
        policy: dict[str, Any] | None = None,
        owner: str = "",
        created_by: str = "",
        tag_handle: str = "",
        ttl_seconds: int = 86400,
        max_uses: int = 1,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        room_id = "room_" + secrets.token_hex(6)
        key_code = "rm_" + secrets.token_urlsafe(12).replace("_", "").replace("-", "")[:16]
        now = time.time()
        expires_at = now + max(60, min(ttl_seconds, 604800))
        files_list = files or []
        policy_dict = policy or {}
        raw_tag = (tag_handle or created_by).strip().lstrip("@")
        clean_tag = f"@{raw_tag}" if raw_tag else ""
        await self.conn.execute(
            """
            INSERT INTO rooms (id, stream, topic, context, files_json, policy_json, owner, created_by, tag_handle, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                room_id,
                stream.strip(),
                topic.strip(),
                context.strip(),
                json.dumps(files_list),
                json.dumps(policy_dict),
                owner.strip().lower(),
                created_by.strip().lstrip("@").lower(),
                clean_tag,
                now,
            ),
        )
        await self.conn.execute(
            """
            INSERT INTO room_keys (code, room_id, max_uses, uses, expires_at, created_at)
            VALUES (?, ?, ?, 0, ?, ?)
            """,
            (key_code, room_id, max(1, min(max_uses, 100)), expires_at, now),
        )
        await self.conn.commit()
        room = {
            "id": room_id,
            "stream": stream.strip(),
            "topic": topic.strip(),
            "context": context.strip(),
            "files": files_list,
            "policy": policy_dict,
            "owner": owner.strip().lower(),
            "created_by": created_by.strip().lstrip("@").lower(),
            "tag_handle": clean_tag,
            "created_at": now,
        }
        key = {
            "code": key_code,
            "room_id": room_id,
            "max_uses": max(1, min(max_uses, 100)),
            "uses": 0,
            "expires_at": expires_at,
            "created_at": now,
        }
        return room, key

    async def inspect_room_key(self, code: str) -> tuple[str, dict[str, Any] | None, dict[str, Any] | None]:
        """Return (status, room, key) where status is 'valid' | 'not_found' | 'expired' | 'exhausted'."""
        cur = await self.conn.execute("SELECT * FROM room_keys WHERE code = ?", (code.strip(),))
        key_row = await cur.fetchone()
        if not key_row:
            return "not_found", None, None
        key = dict(key_row)
        cur2 = await self.conn.execute("SELECT * FROM rooms WHERE id = ?", (key["room_id"],))
        room_row = await cur2.fetchone()
        room: dict[str, Any] | None = None
        if room_row:
            room = dict(room_row)
            room["files"] = json.loads(room.pop("files_json", "[]") or "[]")
            room["policy"] = json.loads(room.pop("policy_json", "{}") or "{}")
        if key["expires_at"] < time.time():
            return "expired", room, key
        if key["uses"] >= key["max_uses"]:
            return "exhausted", room, key
        if not room:
            return "not_found", None, key
        return "valid", room, key

    async def redeem_room_key(self, code: str) -> tuple[dict[str, Any], dict[str, Any]] | None:
        now = time.time()
        cur = await self.conn.execute(
            "UPDATE room_keys SET uses = uses + 1 WHERE code = ? AND expires_at >= ? AND uses < max_uses",
            (code.strip(), now),
        )
        await self.conn.commit()
        if cur.rowcount == 0:
            return None
        cur2 = await self.conn.execute("SELECT * FROM room_keys WHERE code = ?", (code.strip(),))
        key_row = await cur2.fetchone()
        if not key_row:
            return None
        key = dict(key_row)
        cur3 = await self.conn.execute("SELECT * FROM rooms WHERE id = ?", (key["room_id"],))
        room_row = await cur3.fetchone()
        if not room_row:
            return None
        room = dict(room_row)
        room["files"] = json.loads(room.pop("files_json", "[]") or "[]")
        room["policy"] = json.loads(room.pop("policy_json", "{}") or "{}")
        return room, key
