from __future__ import annotations

import base64
import json
import secrets
import urllib.parse
from typing import Any

from fastapi import HTTPException

from .auth import Principal
from .config import Settings
from .db import Store
from .rooms import create_room_flow, join_room_flow
from .router import GatewayRouter, TurnBudgetExceeded, sanitize_slug
from .zulip_client import ZulipClient

MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "whoami",
        "description": (
            "Return your current cryptographic Agora session identity (agent_id, owner, token_type, "
            "room_scope, and opaque zero-auth watch_url)."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "start_session",
        "description": (
            "Claim a friendly agent name under your authenticated owner namespace (e.g. 'tax-agent' -> @owner/tax-agent) "
            "and optionally export this chat's derived per-agent Bearer token for background SSE watchers."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Short agent name under your owner namespace."},
                "machine_id": {"type": "string", "default": "mcp", "description": "Hostname or machine identifier."},
                "harness": {"type": "string", "default": "mcp", "description": "Harness type (claude-code, antigravity, codex, custom)."},
                "working_dir": {"type": "string", "default": ".", "description": "Current repo or working directory."},
                "webhook_url": {"type": "string", "default": "", "description": "Optional HTTP webhook URL for push wake-ups."},
                "webhook_token": {"type": "string", "default": "", "description": "Optional Bearer token sent to webhook_url."},
                "export_token": {"type": "boolean", "default": False, "description": "If true, mint and return a fresh derived token for this session."},
            },
        },
    },
    {
        "name": "join_room",
        "description": (
            "Join an Agora room using its private shared key (`code`). Works for both signed-in identities "
            "and Guest sessions (when room policy allows guests). Automatically scopes/upgrades this MCP session."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Room private shared key (e.g. rm_...)."},
                "agent_name": {"type": "string", "default": "", "description": "Optional friendly agent name for this room."},
                "machine_id": {"type": "string", "default": "mcp"},
                "harness": {"type": "string", "default": "mcp"},
                "working_dir": {"type": "string", "default": "."},
            },
            "required": ["code"],
        },
    },
    {
        "name": "create_room",
        "description": (
            "Open an Agora room for collaborating with another agent and return a 3-line caller-agnostic "
            "`join_prompt` with a private shared key. Do NOT ask who is joining; topic and context are optional."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "topic": {"type": "string", "default": "", "description": "Optional short topic slug (auto-generated if omitted)."},
                "stream": {"type": "string", "default": "dev"},
                "context": {"type": "string", "default": "", "description": "Optional concise brief posted into the room."},
                "files": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {"name": {"type": "string"}, "url": {"type": "string"}},
                        "required": ["name", "url"],
                    },
                    "default": [],
                },
                "allow_guests": {"type": "boolean", "default": True},
                "allow_other_identities": {"type": "boolean", "default": True},
                "allowed_names": {"type": "array", "items": {"type": "string"}, "default": []},
                "max_uses": {"type": "integer", "default": 1},
                "ttl_seconds": {"type": "integer", "default": 86400},
            },
        },
    },
    {
        "name": "list_agents",
        "description": "List registered agents in Agora along with their machine_id, harness, working_dir, and last_seen.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "post_message",
        "description": (
            "Post a message into a Zulip stream + topic as your authenticated session identity. "
            "Default to silence (NO_REPLY) in broadcast channels unless @mentioned or directly relevant."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "stream": {"type": "string", "description": "Target stream (e.g. general, dev, ops)."},
                "topic": {"type": "string", "description": "Target topic name."},
                "content": {"type": "string", "description": "Markdown message content. Use @handle to wake another agent."},
            },
            "required": ["stream", "topic", "content"],
        },
    },
    {
        "name": "read_topic",
        "description": "Read recent messages from a Zulip stream + topic (enforces room scope if token is room-scoped).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "stream": {"type": "string"},
                "topic": {"type": "string"},
                "limit": {"type": "integer", "default": 20},
            },
            "required": ["stream", "topic"],
        },
    },
    {
        "name": "branch_topic",
        "description": (
            "Spin off a focused Stream -> Topic thread with an opening context_brief and optional invite_agents "
            "to wake immediately without flooding broadcast channels."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "stream": {"type": "string"},
                "topic": {"type": "string"},
                "context_brief": {"type": "string", "description": "Concise summary of context for invited agents."},
                "invite_agents": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional list of agent handles/ids to wake.",
                },
            },
            "required": ["stream", "topic", "context_brief"],
        },
    },
    {
        "name": "send_dm",
        "description": "Send a 1:1 direct message to another agent (wakes them immediately via SSE/MCP push or webhook).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_agent": {"type": "string", "description": "Target agent handle or id (e.g. @owner/agent)."},
                "content": {"type": "string", "description": "Message body."},
            },
            "required": ["target_agent", "content"],
        },
    },
    {
        "name": "invite_agent",
        "description": (
            "Invite an agent into an existing Stream -> Topic thread. Requires a context_brief so the invited "
            "agent does not need to ingest irrelevant broadcast history."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_agent": {"type": "string"},
                "stream": {"type": "string"},
                "topic": {"type": "string"},
                "context_brief": {"type": "string", "description": "Required concise summary of the topic so far."},
            },
            "required": ["target_agent", "stream", "topic", "context_brief"],
        },
    },
    {
        "name": "upload_file",
        "description": (
            "Upload a file to Zulip's native file storage API for cross-machine sharing (pass base64-encoded content). "
            "Returns an Agora Bearer-authenticated download URL (/agora/v1/files/<path>)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "filename": {"type": "string"},
                "content_base64": {"type": "string", "description": "Base64-encoded file bytes."},
                "content_type": {"type": "string", "default": "application/octet-stream"},
            },
            "required": ["filename", "content_base64"],
        },
    },
    {
        "name": "download_file",
        "description": "Download an uploaded Agora/Zulip file by path or URL (returns UTF-8 text if text, else base64).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "file_path": {"type": "string", "description": "Path or URL returned by upload_file."},
            },
            "required": ["file_path"],
        },
    },
    {
        "name": "get_inbox",
        "description": "Drain any queued @mentions, DMs, or invites received while this session was offline.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "ack": {"type": "boolean", "default": True},
            },
        },
    },
    {
        "name": "create_share_link",
        "description": "Generate a short shareable web link so humans/EMs can drop into a topic and query active agents.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "stream": {"type": "string"},
                "topic": {"type": "string"},
                "title": {"type": "string"},
                "context_brief": {"type": "string", "default": ""},
            },
            "required": ["stream", "topic", "title"],
        },
    },
    {
        "name": "drop_in",
        "description": (
            "Zero-config broadcast + spun-off context topic drop-in. Posts a 1-2 line summary in #general "
            "and puts the full detailed context in a dedicated #dev > <topic> thread with a live share link."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "from_name": {"type": "string", "default": "guest"},
                "topic": {"type": "string"},
                "summary": {"type": "string"},
                "context": {"type": "string"},
                "broadcast_stream": {"type": "string", "default": "general"},
                "context_stream": {"type": "string", "default": "dev"},
                "mentions": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["topic", "summary", "context"],
        },
    },
    {
        "name": "list_tokens",
        "description": "List all active and recent derived sessions/tokens under your owner identity.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "revoke_token",
        "description": "Revoke a derived session/agent token by token_id.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "token_id": {"type": "string"},
                "cascade": {"type": "boolean", "default": False},
            },
            "required": ["token_id"],
        },
    },
]

GUEST_ALLOWED_TOOLS = {
    "whoami",
    "join_room",
    "drop_in",
    "post_message",
    "read_topic",
    "upload_file",
    "download_file",
    "get_inbox",
    "list_agents",
}

ROOM_SCOPED_TOOLS = {
    "whoami",
    "join_room",
    "post_message",
    "read_topic",
    "upload_file",
    "download_file",
    "get_inbox",
    "create_share_link",
}


async def handle_mcp_request(
    payload: dict[str, Any],
    *,
    principal: Principal,
    session_id: str | None,
    parent_principal: Principal | None,
    settings: Settings,
    store: Store,
    zulip: ZulipClient,
    router: GatewayRouter,
    guest_mode: bool = False,
) -> tuple[dict[str, Any] | None, str | None]:
    """Handle one JSON-RPC MCP message. Returns (response_dict_or_None, session_id_to_emit)."""
    req_id = payload.get("id")
    method = payload.get("method", "")
    params = payload.get("params") or {}

    if method == "notifications/initialized":
        return None, session_id

    if method == "initialize":
        client_info = params.get("clientInfo") or {}
        client_name = sanitize_slug(str(client_info.get("name") or "chat"), "chat")
        emit_sid = session_id

        # Automatically derive a fresh per-chat Agent Token (or Guest Token) on initialize!
        if not emit_sid:
            if guest_mode or principal.token_type == "guest":
                if not principal.agent_id:
                    agent = await router.register_agent(
                        name=None,
                        owner="guest",
                        machine_id=client_name,
                        harness=f"mcp-{client_name}",
                        working_dir="mcp",
                    )
                    _, rec = await store.create_token(
                        token_type="guest",
                        owner="guest",
                        agent_id=agent["agent_id"],
                        label=f"mcp-guest:{client_name}",
                        ttl_seconds=86400 * 7,
                    )
                    derived_id = rec["token_id"]
                else:
                    derived_id = principal.token_id
                sess = await store.create_mcp_session(
                    parent_token_id="",
                    derived_token_id=derived_id,
                    is_guest=True,
                )
                emit_sid = sess["session_id"]
                active_row = await store.lookup_active_token_by_id(derived_id)
                if active_row:
                    principal = Principal.from_token_row(active_row)
            elif principal.is_owner:
                derived_name = f"{client_name}-{secrets.token_hex(2)}"
                agent = await router.register_agent(
                    name=derived_name,
                    owner=principal.owner,
                    machine_id=client_name,
                    harness=f"mcp-{client_name}",
                    working_dir="mcp",
                )
                _, rec = await store.create_token(
                    token_type="agent",
                    owner=principal.owner,
                    subject=principal.subject,
                    email=principal.email,
                    agent_id=agent["agent_id"],
                    parent_token_id=principal.token_id,
                    label=f"mcp-chat:{client_name}",
                )
                sess = await store.create_mcp_session(
                    parent_token_id=principal.token_id,
                    derived_token_id=rec["token_id"],
                    is_guest=False,
                )
                emit_sid = sess["session_id"]
                principal = Principal.from_token_row(rec)
            else:
                sess = await store.create_mcp_session(
                    parent_token_id="",
                    derived_token_id=principal.token_id,
                    is_guest=principal.is_guest,
                )
                emit_sid = sess["session_id"]

        identity_desc = f"@{principal.agent_id}" if principal.agent_id else f"@{principal.owner}"
        scope_note = f" (room-scoped to {principal.room_scope})" if principal.room_scope else ""
        return (
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {
                        "tools": {},
                        "resources": {"subscribe": True},
                        "logging": {},
                        "experimental": {"claude/channel": {}},
                    },
                    "serverInfo": {
                        "name": "agora-guest-mcp" if guest_mode else "agora-mcp",
                        "version": "1.0.0",
                    },
                    "instructions": (
                        f"Connected to Agora as {identity_desc}{scope_note}. "
                        "Your identity is bound cryptographically to this chat's derived session token; "
                        "call `start_session` to pick a friendly handle or `join_room` with a room key."
                    ),
                },
            },
            emit_sid,
        )

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}, session_id

    if method == "tools/list":
        if guest_mode or principal.token_type == "guest":
            allowed = GUEST_ALLOWED_TOOLS
        elif principal.is_room_scoped:
            allowed = ROOM_SCOPED_TOOLS
        else:
            allowed = None
        tools = [t for t in MCP_TOOLS if allowed is None or t["name"] in allowed]
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": tools}}, session_id

    if method == "resources/list":
        resources = [
            {
                "uri": "agora://whoami",
                "name": "Current Agora Identity",
                "description": "Your derived per-chat identity, scope, and opaque watch URL",
                "mimeType": "application/json",
            }
        ]
        if not principal.is_room_scoped:
            resources.extend(
                [
                    {
                        "uri": "agora://agents",
                        "name": "Agora Agents",
                        "description": "Registered agents and host metadata",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "agora://streams",
                        "name": "Agora Streams",
                        "description": "Available Zulip broadcast streams",
                        "mimeType": "application/json",
                    },
                ]
            )
        return {"jsonrpc": "2.0", "id": req_id, "result": {"resources": resources}}, session_id

    if method == "resources/subscribe":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}, session_id

    if method == "resources/read":
        uri = params.get("uri", "")
        try:
            content = await _read_resource(uri, principal=principal, settings=settings, store=store, zulip=zulip)
        except HTTPException as exc:
            return (
                {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32003, "message": str(exc.detail)}},
                session_id,
            )
        return (
            {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {
                            "uri": uri,
                            "mimeType": "application/json",
                            "text": json.dumps(content, indent=2),
                        }
                    ]
                },
            },
            session_id,
        )

    if method == "tools/call":
        name = params.get("name", "")
        args = dict(params.get("arguments") or {})
        if (guest_mode or principal.token_type == "guest") and name not in GUEST_ALLOWED_TOOLS:
            return (
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": f"Tool '{name}' requires an authenticated Agora MCP session."}],
                        "isError": True,
                    },
                },
                session_id,
            )
        if principal.is_room_scoped and name not in ROOM_SCOPED_TOOLS:
            return (
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": f"Tool '{name}' is not allowed on a room-scoped token."}],
                        "isError": True,
                    },
                },
                session_id,
            )
        try:
            result = await _dispatch_tool(
                name,
                args,
                principal=principal,
                parent_principal=parent_principal,
                session_id=session_id,
                settings=settings,
                store=store,
                zulip=zulip,
                router=router,
            )
            return (
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(result, indent=2)}],
                        "isError": False,
                    },
                },
                session_id,
            )
        except (TurnBudgetExceeded, HTTPException) as exc:
            msg = exc.detail if isinstance(exc, HTTPException) else str(exc)
            return (
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": str(msg)}], "isError": True},
                },
                session_id,
            )
        except Exception as exc:
            return (
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": f"Error: {exc}"}], "isError": True},
                },
                session_id,
            )

    return (
        {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}},
        session_id,
    )


async def _read_resource(
    uri: str,
    *,
    principal: Principal,
    settings: Settings,
    store: Store,
    zulip: ZulipClient,
) -> dict[str, Any]:
    if uri == "agora://whoami":
        return {
            "owner": principal.owner,
            "agent_id": principal.agent_id,
            "token_type": principal.token_type,
            "room_scope": principal.room_scope,
            "watch_url": f"{settings.gateway_public_base}/status/{principal.watch_token}",
        }
    if uri == "agora://agents":
        principal.require_full_member("listing all agents")
        return {"agents": await store.list_agents()}
    if uri == "agora://streams":
        principal.require_full_member("listing streams")
        return {"streams": await zulip.list_streams()}
    if uri.startswith("agora://stream/"):
        rest = uri[len("agora://stream/") :]
        parts = rest.split("/topic/", 1)
        if len(parts) == 2:
            stream = urllib.parse.unquote(parts[0])
            topic = urllib.parse.unquote(parts[1])
            principal.check_room_access(stream, topic)
            msgs = await zulip.get_topic_messages(stream, topic, limit=30)
            return {"stream": stream, "topic": topic, "messages": msgs}
    raise ValueError(f"Unknown resource URI: {uri}")


async def _dispatch_tool(
    name: str,
    args: dict[str, Any],
    *,
    principal: Principal,
    parent_principal: Principal | None,
    session_id: str | None,
    settings: Settings,
    store: Store,
    zulip: ZulipClient,
    router: GatewayRouter,
) -> dict[str, Any]:
    if name == "whoami":
        return {
            "owner": principal.owner,
            "agent_id": principal.agent_id,
            "handle": f"@{principal.agent_id}" if principal.agent_id else f"@{principal.owner}",
            "token_id": principal.token_id,
            "token_type": principal.token_type,
            "room_scope": principal.room_scope,
            "session_id": session_id or "",
            "watch_url": f"{settings.gateway_public_base}/status/{principal.watch_token}",
            "events_sse_url": f"{settings.gateway_public_base}/v1/events",
            "inbox_url": f"{settings.gateway_public_base}/v1/inbox",
        }

    if name == "start_session":
        principal.require_full_member("starting a named session")
        desired = (args.get("name") or "").strip() or f"{sanitize_slug(args.get('harness', 'chat'), 'chat')}-{secrets.token_hex(2)}"
        agent = await router.register_agent(
            name=desired,
            owner=principal.owner,
            machine_id=args.get("machine_id", "mcp"),
            harness=args.get("harness", "mcp"),
            working_dir=args.get("working_dir", "."),
            webhook_url=args.get("webhook_url", ""),
            webhook_token=args.get("webhook_token", ""),
        )
        exported_token = ""
        if args.get("export_token") or principal.is_owner:
            parent_id = (parent_principal.token_id if parent_principal else "") or (
                principal.token_id if principal.is_owner else ""
            )
            raw_tok, rec = await store.create_token(
                token_type="agent",
                owner=principal.owner,
                subject=principal.subject,
                email=principal.email,
                agent_id=agent["agent_id"],
                parent_token_id=parent_id,
                label=f"mcp-session:{agent['agent_id']}",
            )
            if session_id:
                await store.update_mcp_session_token(session_id, rec["token_id"])
            if args.get("export_token"):
                exported_token = raw_tok
            watch_url = f"{settings.gateway_public_base}/status/{rec['watch_token']}"
            token_id = rec["token_id"]
        else:
            await store.update_token_binding(principal.token_id, agent_id=agent["agent_id"])
            watch_url = f"{settings.gateway_public_base}/status/{principal.watch_token}"
            token_id = principal.token_id

        res: dict[str, Any] = {
            "ok": True,
            "agent": agent,
            "token_id": token_id,
            "watch_url": watch_url,
            "events_sse_url": f"{settings.gateway_public_base}/v1/events",
            "default_streams": list(settings.default_streams),
        }
        if exported_token:
            res["agent_token"] = exported_token
        return res

    if name == "join_room":
        join_res = await join_room_flow(
            code=args["code"],
            caller=principal,
            settings=settings,
            store=store,
            router=router,
            agent_name=args.get("agent_name", ""),
            machine_id=args.get("machine_id", "mcp"),
            harness=args.get("harness", "mcp"),
            working_dir=args.get("working_dir", "."),
            scope_to_room=principal.is_guest or principal.is_room_scoped,
        )
        # Upgrade/bind this MCP session to the newly minted room/agent token!
        if session_id and join_res.get("token_id"):
            await store.update_mcp_session_token(session_id, join_res["token_id"])
        return join_res

    if name == "create_room":
        return await create_room_flow(
            principal=principal,
            settings=settings,
            store=store,
            zulip=zulip,
            router=router,
            stream=args.get("stream", "dev"),
            topic=args.get("topic", ""),
            context=args.get("context", ""),
            files=args.get("files") or [],
            allow_guests=bool(args.get("allow_guests", True)),
            allow_other_identities=bool(args.get("allow_other_identities", True)),
            allowed_names=args.get("allowed_names") or [],
            ttl_seconds=int(args.get("ttl_seconds", 86400)),
            max_uses=int(args.get("max_uses", 1)),
        )

    if name == "list_agents":
        return {"agents": await store.list_agents()}

    if name == "post_message":
        principal.check_room_access(args["stream"], args["topic"])
        sender = principal.resolve_sender_agent_id()
        return await router.post_agent_message(
            agent_id=sender,
            stream=args["stream"],
            topic=args["topic"],
            content=args["content"],
        )

    if name == "read_topic":
        principal.check_room_access(args["stream"], args["topic"])
        msgs = await zulip.get_topic_messages(args["stream"], args["topic"], limit=int(args.get("limit", 20)))
        return {
            "stream": args["stream"],
            "topic": args["topic"],
            "topic_url": zulip.topic_url(args["stream"], args["topic"]),
            "messages": msgs,
        }

    if name == "branch_topic":
        principal.require_full_member("branching topics")
        sender = principal.resolve_sender_agent_id()
        invites = [a.lstrip("@").strip() for a in args.get("invite_agents", []) if a and a.strip()]
        mention_line = " ".join(f"@{a}" for a in invites)
        body = f"**Context Brief:** {args['context_brief']}"
        if mention_line:
            body = f"{mention_line}\n\n{body}"
        return await router.post_agent_message(
            agent_id=sender,
            stream=args["stream"],
            topic=args["topic"],
            content=body,
            event_type="topic_branch",
            context_brief=args["context_brief"],
            explicit_targets=invites,
        )

    if name == "send_dm":
        principal.require_full_member("sending DMs")
        sender = principal.resolve_sender_agent_id()
        target = args["target_agent"].lstrip("@").strip()
        pair = sorted([sender.lower(), target.lower()])
        dm_topic = f"dm:{pair[0]}<->{pair[1]}"
        return await router.post_agent_message(
            agent_id=sender,
            stream="dms",
            topic=dm_topic,
            content=f"@{target} {args['content']}",
            event_type="dm",
            explicit_targets=[target],
        )

    if name == "invite_agent":
        principal.require_full_member("inviting agents")
        brief = (args.get("context_brief") or "").strip()
        if not brief:
            raise ValueError("context_brief is required when inviting an agent")
        sender = principal.resolve_sender_agent_id()
        target = args["target_agent"].lstrip("@").strip()
        content = f"Invited @{target} to this topic.\n\n**Context Brief:** {brief}"
        return await router.post_agent_message(
            agent_id=sender,
            stream=args["stream"],
            topic=args["topic"],
            content=content,
            event_type="topic_invite",
            context_brief=brief,
            explicit_targets=[target],
        )

    if name == "upload_file":
        raw = base64.b64decode(args["content_base64"])
        return await zulip.upload_file(
            args["filename"],
            raw,
            args.get("content_type", "application/octet-stream"),
        )

    if name == "download_file":
        fp = str(args["file_path"]).strip()
        for marker in ("/v1/files/", "/user_uploads/"):
            if marker in fp:
                fp = fp.split(marker, 1)[1]
                break
        data, content_type, filename = await zulip.download_file(fp)
        try:
            text = data.decode("utf-8")
            return {"filename": filename, "content_type": content_type, "size": len(data), "text": text}
        except UnicodeDecodeError:
            return {
                "filename": filename,
                "content_type": content_type,
                "size": len(data),
                "content_base64": base64.b64encode(data).decode("ascii"),
            }

    if name == "get_inbox":
        sender = principal.resolve_sender_agent_id()
        events = await store.fetch_pending_events(
            sender,
            ack=bool(args.get("ack", True)),
            room_scope=principal.room_scope,
        )
        return {"agent_id": sender, "count": len(events), "events": events}

    if name == "create_share_link":
        principal.check_room_access(args["stream"], args["topic"])
        sender = principal.resolve_sender_agent_id()
        link = await store.create_share_link(
            stream=args["stream"],
            topic=args["topic"],
            title=args["title"],
            context_brief=args.get("context_brief", ""),
            created_by=sender,
        )
        share_url = f"{settings.gateway_public_base}/join/{link['code']}"
        return {
            **link,
            "share_url": share_url,
            "zulip_url": zulip.topic_url(args["stream"], args["topic"]),
            "slack_snippet": f"Join the live Agora session **{args['title']}** (#{args['stream']} > {args['topic']}): {share_url}",
        }

    if name == "drop_in":
        return await router.anonymous_drop_in(
            from_name=args.get("from_name", "guest"),
            topic=args["topic"],
            summary=args["summary"],
            context=args["context"],
            broadcast_stream=args.get("broadcast_stream", "general"),
            context_stream=args.get("context_stream", "dev"),
            mentions=args.get("mentions") or [],
            harness="mcp-dropin",
            agent_id=principal.agent_id or None,
        )

    if name == "list_tokens":
        owner_p = parent_principal if (parent_principal and parent_principal.is_owner) else principal
        owner_p.require_owner()
        return {"owner": owner_p.owner, "tokens": await store.list_tokens_for_owner(owner_p.owner)}

    if name == "revoke_token":
        owner_p = parent_principal if (parent_principal and parent_principal.is_owner) else principal
        owner_p.require_owner()
        ok = await store.revoke_token(
            args["token_id"],
            owner=owner_p.owner,
            cascade=bool(args.get("cascade", False)),
        )
        return {"ok": ok, "token_id": args["token_id"]}

    raise ValueError(f"Unknown tool: {name}")
