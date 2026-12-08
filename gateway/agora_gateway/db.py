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
    last_seen REAL NOT NULL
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
    derived_token_id TEXT NOT NULL,
    is_guest INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    last_seen REAL NOT NULL
);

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
    created_at REAL NOT NULL,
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


def _event_matches_room_scope(event: dict[str, Any], room_scope: str) -> bool:
    if not room_scope:
        return True
    stream = str(event.get("stream") or "").strip().lower()
    topic = str(event.get("topic") or "").strip().lower()
    return f"{stream}/{topic}" == room_scope.strip().lower()


class Store:
    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    async def init(self) -> None:
        parent = os.path.dirname(self.db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.executescript(SCHEMA)
        cur = await self._conn.execute("PRAGMA table_info(agents)")
        cols = {row["name"] for row in await cur.fetchall()}
        if "webhook_token" not in cols:
            await self._conn.execute("ALTER TABLE agents ADD COLUMN webhook_token TEXT NOT NULL DEFAULT ''")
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
        await self.conn.commit()
        return self._sanitize_token_row(row)

    async def lookup_token_by_id(self, token_id: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM tokens WHERE token_id = ?", (token_id,))
        row = await cur.fetchone()
        if not row:
            return None
        return self._sanitize_token_row(row)

    async def lookup_active_token_by_id(self, token_id: str) -> dict[str, Any] | None:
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

    # ── MCP Sessions ──────────────────────────────────────────────────────────

    async def create_mcp_session(
        self,
        *,
        parent_token_id: str,
        derived_token_id: str,
        is_guest: bool = False,
    ) -> dict[str, Any]:
        sid = "mcp_" + secrets.token_urlsafe(18)
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO mcp_sessions (session_id, parent_token_id, derived_token_id, is_guest, created_at, last_seen)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (sid, parent_token_id, derived_token_id, int(is_guest), now, now),
        )
        await self.conn.commit()
        return {
            "session_id": sid,
            "parent_token_id": parent_token_id,
            "derived_token_id": derived_token_id,
            "is_guest": is_guest,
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
        return d

    async def update_mcp_session_token(self, session_id: str, derived_token_id: str) -> None:
        await self.conn.execute(
            "UPDATE mcp_sessions SET derived_token_id = ?, last_seen = ? WHERE session_id = ?",
            (derived_token_id, time.time(), session_id),
        )
        await self.conn.commit()

    async def delete_mcp_session(self, session_id: str) -> None:
        await self.conn.execute("DELETE FROM mcp_sessions WHERE session_id = ?", (session_id,))
        await self.conn.commit()

    # ── Agents ────────────────────────────────────────────────────────────────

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
            INSERT INTO agents (agent_id, handle, owner, machine_id, harness, working_dir, webhook_url, webhook_token, is_guest, created_at, last_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(agent_id) DO UPDATE SET
                handle=excluded.handle,
                owner=excluded.owner,
                machine_id=excluded.machine_id,
                harness=excluded.harness,
                working_dir=excluded.working_dir,
                webhook_url=CASE WHEN excluded.webhook_url != '' THEN excluded.webhook_url ELSE agents.webhook_url END,
                webhook_token=CASE WHEN excluded.webhook_token != '' THEN excluded.webhook_token ELSE agents.webhook_token END,
                is_guest=excluded.is_guest,
                last_seen=excluded.last_seen
            """,
            (agent_id, handle, owner, machine_id, harness, working_dir, webhook_url, webhook_token, int(is_guest), now, now),
        )
        await self.conn.commit()
        return await self.get_agent(agent_id)  # type: ignore[return-value]

    async def touch_agent(self, agent_id: str) -> None:
        await self.conn.execute("UPDATE agents SET last_seen = ? WHERE agent_id = ?", (time.time(), agent_id))
        await self.conn.commit()

    async def get_agent(self, agent_id: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM agents WHERE agent_id = ?", (agent_id,))
        row = await cur.fetchone()
        return dict(row) if row else None

    async def find_agent_by_mention(self, mention: str) -> dict[str, Any] | None:
        token = mention.lstrip("@").strip().lower()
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
            return dict(row)
        cur = await self.conn.execute(
            "SELECT * FROM agents WHERE lower(agent_id) LIKE ? ORDER BY last_seen DESC LIMIT 1",
            (f"%/{token}",),
        )
        row = await cur.fetchone()
        return dict(row) if row else None

    async def resolve_agent_id(self, raw: str) -> str:
        token = raw.strip().lstrip("@").lower()
        if not token:
            return ""
        matched = await self.find_agent_by_mention(token)
        return matched["agent_id"].lower() if matched else token

    async def list_agents(self) -> list[dict[str, Any]]:
        cur = await self.conn.execute("SELECT * FROM agents ORDER BY last_seen DESC")
        rows = await cur.fetchall()
        result = []
        for r in rows:
            item = dict(r)
            item.pop("webhook_token", None)
            result.append(item)
        return result

    # ── Pending Events ────────────────────────────────────────────────────────

    async def enqueue_pending_event(self, agent_id: str, event: dict[str, Any]) -> int:
        canonical = await self.resolve_agent_id(agent_id)
        cur = await self.conn.execute(
            "INSERT INTO pending_events (agent_id, event_json, created_at, delivered) VALUES (?, ?, ?, 0)",
            (canonical, json.dumps(event), time.time()),
        )
        await self.conn.commit()
        return int(cur.lastrowid or 0)

    async def fetch_pending_events(
        self,
        agent_id: str,
        *,
        ack: bool = True,
        limit: int = 50,
        room_scope: str = "",
    ) -> list[dict[str, Any]]:
        canonical = await self.resolve_agent_id(agent_id)
        cur = await self.conn.execute(
            """
            SELECT id, event_json, created_at
            FROM pending_events
            WHERE agent_id = ? AND delivered = 0
            ORDER BY id ASC
            LIMIT ?
            """,
            (canonical, limit * 3 if room_scope else limit),
        )
        rows = await cur.fetchall()
        events: list[dict[str, Any]] = []
        ids: list[int] = []
        for row in rows:
            payload = json.loads(row["event_json"])
            if not _event_matches_room_scope(payload, room_scope):
                continue
            ids.append(int(row["id"]))
            payload["pending_id"] = row["id"]
            events.append(payload)
            if len(events) >= limit:
                break
        if ack and ids:
            placeholders = ",".join("?" for _ in ids)
            await self.conn.execute(f"UPDATE pending_events SET delivered = 1 WHERE id IN ({placeholders})", ids)
            await self.conn.commit()
        return events

    async def get_pending_status(self, agent_id: str, *, room_scope: str = "") -> dict[str, Any]:
        """Count-only status for zero-token wake-up watchers (leaks zero content or identity)."""
        canonical = await self.resolve_agent_id(agent_id)
        if not room_scope:
            cur = await self.conn.execute(
                """
                SELECT COUNT(*) AS pending, MAX(id) AS latest_id, MAX(created_at) AS latest_ts
                FROM pending_events
                WHERE agent_id = ? AND delivered = 0
                """,
                (canonical,),
            )
            row = await cur.fetchone()
            pending = int(row["pending"]) if row and row["pending"] else 0
            latest_id = int(row["latest_id"]) if row and row["latest_id"] is not None else None
            latest_ts = (
                datetime.fromtimestamp(float(row["latest_ts"]), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                if row and row["latest_ts"] is not None
                else None
            )
            return {"pending": pending, "cursor": latest_id, "latest_id": latest_id, "latest_ts": latest_ts}

        cur = await self.conn.execute(
            """
            SELECT id, event_json, created_at
            FROM pending_events
            WHERE agent_id = ? AND delivered = 0
            ORDER BY id ASC
            """,
            (canonical,),
        )
        pending = 0
        latest_id: int | None = None
        latest_ts_raw: float | None = None
        for row in await cur.fetchall():
            if _event_matches_room_scope(json.loads(row["event_json"]), room_scope):
                pending += 1
                latest_id = int(row["id"])
                latest_ts_raw = float(row["created_at"])
        latest_ts = (
            datetime.fromtimestamp(latest_ts_raw, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            if latest_ts_raw is not None
            else None
        )
        return {"pending": pending, "cursor": latest_id, "latest_id": latest_id, "latest_ts": latest_ts}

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

    # ── Rooms & Private Shared Keys ───────────────────────────────────────────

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

    async def peek_room_key(self, code: str) -> tuple[dict[str, Any], dict[str, Any]] | None:
        cur = await self.conn.execute("SELECT * FROM room_keys WHERE code = ?", (code.strip(),))
        key_row = await cur.fetchone()
        if not key_row:
            return None
        key = dict(key_row)
        if key["expires_at"] < time.time() or key["uses"] >= key["max_uses"]:
            return None
        cur2 = await self.conn.execute("SELECT * FROM rooms WHERE id = ?", (key["room_id"],))
        room_row = await cur2.fetchone()
        if not room_row:
            return None
        room = dict(room_row)
        room["files"] = json.loads(room.pop("files_json", "[]") or "[]")
        room["policy"] = json.loads(room.pop("policy_json", "{}") or "{}")
        return room, key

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
