from __future__ import annotations

import json
import os
import secrets
import time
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

CREATE TABLE IF NOT EXISTS agent_invites (
    code TEXT PRIMARY KEY,
    agent_name TEXT NOT NULL DEFAULT '',
    tag_handle TEXT NOT NULL DEFAULT '',
    topic TEXT NOT NULL DEFAULT '',
    handover_id TEXT NOT NULL DEFAULT '',
    created_by TEXT NOT NULL DEFAULT '',
    max_uses INTEGER NOT NULL DEFAULT 1,
    uses INTEGER NOT NULL DEFAULT 0,
    expires_at REAL NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS handovers (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    stream TEXT NOT NULL,
    topic TEXT NOT NULL,
    task TEXT NOT NULL,
    background TEXT NOT NULL DEFAULT '',
    files_json TEXT NOT NULL DEFAULT '[]',
    policy_json TEXT NOT NULL DEFAULT '{}',
    created_by TEXT NOT NULL DEFAULT '',
    tag_handle TEXT NOT NULL DEFAULT '',
    invite_code TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);
"""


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
        # Lightweight forward migrations for existing DBs
        cur = await self._conn.execute("PRAGMA table_info(agents)")
        cols = {row["name"] for row in await cur.fetchall()}
        if "webhook_token" not in cols:
            await self._conn.execute("ALTER TABLE agents ADD COLUMN webhook_token TEXT NOT NULL DEFAULT ''")
        cur2 = await self._conn.execute("PRAGMA table_info(agent_invites)")
        inv_cols = {row["name"] for row in await cur2.fetchall()}
        if "tag_handle" not in inv_cols:
            await self._conn.execute("ALTER TABLE agent_invites ADD COLUMN tag_handle TEXT NOT NULL DEFAULT ''")
        if "topic" not in inv_cols:
            await self._conn.execute("ALTER TABLE agent_invites ADD COLUMN topic TEXT NOT NULL DEFAULT ''")
        if "handover_id" not in inv_cols:
            await self._conn.execute("ALTER TABLE agent_invites ADD COLUMN handover_id TEXT NOT NULL DEFAULT ''")
        cur3 = await self._conn.execute("PRAGMA table_info(handovers)")
        h_cols = {row["name"] for row in await cur3.fetchall()}
        if "policy_json" not in h_cols:
            await self._conn.execute("ALTER TABLE handovers ADD COLUMN policy_json TEXT NOT NULL DEFAULT '{}'")
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        assert self._conn is not None, "Store not initialized"
        return self._conn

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
        """Resolve '@can/muse', 'can/muse', or unambiguous shorthand 'muse' -> canonical agent_id."""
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

    async def enqueue_pending_event(self, agent_id: str, event: dict[str, Any]) -> int:
        canonical = await self.resolve_agent_id(agent_id)
        cur = await self.conn.execute(
            "INSERT INTO pending_events (agent_id, event_json, created_at, delivered) VALUES (?, ?, ?, 0)",
            (canonical, json.dumps(event), time.time()),
        )
        await self.conn.commit()
        return int(cur.lastrowid or 0)

    async def fetch_pending_events(self, agent_id: str, *, ack: bool = True, limit: int = 50) -> list[dict[str, Any]]:
        canonical = await self.resolve_agent_id(agent_id)
        cur = await self.conn.execute(
            """
            SELECT id, event_json, created_at
            FROM pending_events
            WHERE agent_id = ? AND delivered = 0
            ORDER BY id ASC
            LIMIT ?
            """,
            (canonical, limit),
        )
        rows = await cur.fetchall()
        events: list[dict[str, Any]] = []
        ids: list[int] = []
        for row in rows:
            ids.append(int(row["id"]))
            payload = json.loads(row["event_json"])
            payload["pending_id"] = row["id"]
            events.append(payload)
        if ack and ids:
            placeholders = ",".join("?" for _ in ids)
            await self.conn.execute(f"UPDATE pending_events SET delivered = 1 WHERE id IN ({placeholders})", ids)
            await self.conn.commit()
        return events

    async def count_pending_events(self, agent_id: str) -> int:
        canonical = await self.resolve_agent_id(agent_id)
        cur = await self.conn.execute(
            "SELECT COUNT(*) AS n FROM pending_events WHERE agent_id = ? AND delivered = 0",
            (canonical,),
        )
        row = await cur.fetchone()
        return int(row["n"]) if row else 0

    async def get_pending_status(self, agent_id: str) -> dict[str, Any]:
        """Count-only status for zero-token wake-up watchers (leaks zero message content)."""
        from datetime import datetime, timezone

        canonical = await self.resolve_agent_id(agent_id)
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
        return {"agent": canonical, "pending": pending, "latest_id": latest_id, "latest_ts": latest_ts}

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

    async def create_invite(
        self,
        *,
        agent_name: str = "",
        tag_handle: str = "",
        topic: str = "",
        handover_id: str = "",
        created_by: str = "",
        ttl_seconds: int = 900,
        max_uses: int = 1,
    ) -> dict[str, Any]:
        code = secrets.token_urlsafe(9).replace("_", "").replace("-", "")[:12]
        now = time.time()
        expires_at = now + max(60, min(ttl_seconds, 604800))
        clean_agent = agent_name.strip().lstrip("@")
        raw_tag = (tag_handle or created_by).strip().lstrip("@")
        clean_tag = f"@{raw_tag}" if raw_tag else ""
        clean_topic = topic.strip()
        await self.conn.execute(
            """
            INSERT INTO agent_invites (code, agent_name, tag_handle, topic, handover_id, created_by, max_uses, uses, expires_at, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
            """,
            (code, clean_agent, clean_tag, clean_topic, handover_id, created_by, max(1, min(max_uses, 100)), expires_at, now),
        )
        await self.conn.commit()
        return {
            "code": code,
            "agent_name": clean_agent,
            "tag_handle": clean_tag,
            "topic": clean_topic,
            "handover_id": handover_id,
            "created_by": created_by,
            "max_uses": max(1, min(max_uses, 100)),
            "uses": 0,
            "expires_at": expires_at,
            "created_at": now,
        }

    async def create_handover(
        self,
        *,
        title: str,
        stream: str,
        topic: str,
        task: str,
        background: str = "",
        files: list[dict[str, Any]] | None = None,
        policy: dict[str, Any] | None = None,
        created_by: str = "",
        tag_handle: str = "",
        invite_code: str = "",
    ) -> dict[str, Any]:
        hid = secrets.token_hex(6)
        now = time.time()
        files_list = files or []
        policy_dict = policy or {}
        raw_tag = (tag_handle or created_by).strip().lstrip("@")
        clean_tag = f"@{raw_tag}" if raw_tag else ""
        await self.conn.execute(
            """
            INSERT INTO handovers (id, title, stream, topic, task, background, files_json, policy_json, created_by, tag_handle, invite_code, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                hid,
                title.strip(),
                stream.strip(),
                topic.strip(),
                task.strip(),
                background.strip(),
                json.dumps(files_list),
                json.dumps(policy_dict),
                created_by,
                clean_tag,
                invite_code,
                now,
            ),
        )
        await self.conn.commit()
        return {
            "id": hid,
            "title": title.strip(),
            "stream": stream.strip(),
            "topic": topic.strip(),
            "task": task.strip(),
            "background": background.strip(),
            "files": files_list,
            "policy": policy_dict,
            "created_by": created_by,
            "tag_handle": clean_tag,
            "invite_code": invite_code,
            "created_at": now,
        }

    async def set_handover_invite_code(self, handover_id: str, invite_code: str) -> None:
        await self.conn.execute("UPDATE handovers SET invite_code = ? WHERE id = ?", (invite_code, handover_id))
        await self.conn.commit()

    async def get_handover(self, handover_id: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM handovers WHERE id = ?", (handover_id,))
        row = await cur.fetchone()
        if not row:
            return None
        d = dict(row)
        d["files"] = json.loads(d.pop("files_json", "[]") or "[]")
        d["policy"] = json.loads(d.pop("policy_json", "{}") or "{}")
        return d

    async def peek_invite(self, code: str) -> dict[str, Any] | None:
        cur = await self.conn.execute("SELECT * FROM agent_invites WHERE code = ?", (code,))
        row = await cur.fetchone()
        if not row:
            return None
        inv = dict(row)
        if inv["expires_at"] < time.time() or inv["uses"] >= inv["max_uses"]:
            return None
        return inv

    async def redeem_invite(self, code: str) -> dict[str, Any] | None:
        now = time.time()
        cur = await self.conn.execute(
            """
            UPDATE agent_invites
            SET uses = uses + 1
            WHERE code = ? AND expires_at >= ? AND uses < max_uses
            """,
            (code, now),
        )
        await self.conn.commit()
        if cur.rowcount == 0:
            return None
        cur2 = await self.conn.execute("SELECT * FROM agent_invites WHERE code = ?", (code,))
        row = await cur2.fetchone()
        return dict(row) if row else None
