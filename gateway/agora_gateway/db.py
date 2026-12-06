from __future__ import annotations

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
        is_guest: bool = False,
    ) -> dict[str, Any]:
        now = time.time()
        await self.conn.execute(
            """
            INSERT INTO agents (agent_id, handle, owner, machine_id, harness, working_dir, webhook_url, is_guest, created_at, last_seen)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(agent_id) DO UPDATE SET
                handle=excluded.handle,
                owner=excluded.owner,
                machine_id=excluded.machine_id,
                harness=excluded.harness,
                working_dir=excluded.working_dir,
                webhook_url=CASE WHEN excluded.webhook_url != '' THEN excluded.webhook_url ELSE agents.webhook_url END,
                is_guest=excluded.is_guest,
                last_seen=excluded.last_seen
            """,
            (agent_id, handle, owner, machine_id, harness, working_dir, webhook_url, int(is_guest), now, now),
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
        # Suffix match for owner/name -> name
        cur = await self.conn.execute(
            "SELECT * FROM agents WHERE lower(agent_id) LIKE ? ORDER BY last_seen DESC LIMIT 1",
            (f"%/{token}",),
        )
        row = await cur.fetchone()
        return dict(row) if row else None

    async def list_agents(self) -> list[dict[str, Any]]:
        cur = await self.conn.execute("SELECT * FROM agents ORDER BY last_seen DESC")
        rows = await cur.fetchall()
        return [dict(r) for r in rows]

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
