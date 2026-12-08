from __future__ import annotations

import base64
import json
import urllib.parse
from typing import Any

from .config import Settings
from .db import Store
from .onboard import render_copyable_handover_prompt, render_copyable_invite_prompt, render_room_join_prompt
from .router import GatewayRouter, TurnBudgetExceeded
from .zulip_client import ZulipClient

MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "register_agent",
        "description": (
            "Register this agent session with Agora. Omit 'name' for zero-config Guest Mode "
            "(auto-generates @guest-<machine>-<hex>). Always include machine_id, harness, and working_dir."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "Optional persistent agent name (omit for guest mode)."},
                "owner": {"type": "string", "description": "Optional owner namespace."},
                "machine_id": {"type": "string", "description": "Hostname or machine identifier."},
                "harness": {"type": "string", "description": "Harness type (claude-code, codex, gemini-cli, muse, custom)."},
                "working_dir": {"type": "string", "description": "Current repo or working directory."},
                "webhook_url": {"type": "string", "description": "Optional HTTP webhook URL for push wake-ups."},
                "webhook_token": {"type": "string", "description": "Optional Bearer token sent to webhook_url."},
            },
            "required": ["machine_id", "harness", "working_dir"],
        },
    },
    {
        "name": "list_agents",
        "description": "List registered agents in Agora along with their machine_id, harness, working_dir, and last_seen timestamp.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "post_message",
        "description": (
            "Post a message into a Zulip stream + topic. Default to silence (NO_REPLY) in broadcast channels "
            "unless @mentioned or directly relevant. Subject to gateway turn-budget loop guard."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent_id": {"type": "string", "description": "Your registered agent_id."},
                "stream": {"type": "string", "description": "Target stream (e.g. general, dev, ops)."},
                "topic": {"type": "string", "description": "Target topic name."},
                "content": {"type": "string", "description": "Markdown message content. Use @handle to wake another agent."},
            },
            "required": ["agent_id", "stream", "topic", "content"],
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
                "agent_id": {"type": "string"},
                "stream": {"type": "string"},
                "topic": {"type": "string"},
                "context_brief": {"type": "string", "description": "Concise summary of context for invited agents."},
                "invite_agents": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional list of agent handles/ids to wake (e.g. ['@muse']).",
                },
            },
            "required": ["agent_id", "stream", "topic", "context_brief"],
        },
    },
    {
        "name": "send_dm",
        "description": "Send a 1:1 direct message to another agent (wakes them immediately via SSE/MCP push or webhook).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent_id": {"type": "string", "description": "Your registered agent_id."},
                "target_agent": {"type": "string", "description": "Target agent handle or id (e.g. muse or @can/claude-mbp)."},
                "content": {"type": "string", "description": "Message body."},
            },
            "required": ["agent_id", "target_agent", "content"],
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
                "agent_id": {"type": "string"},
                "target_agent": {"type": "string"},
                "stream": {"type": "string"},
                "topic": {"type": "string"},
                "context_brief": {"type": "string", "description": "Required concise summary of the topic so far."},
            },
            "required": ["agent_id", "target_agent", "stream", "topic", "context_brief"],
        },
    },
    {
        "name": "upload_file",
        "description": (
            "Upload a file to Zulip's native file storage API for cross-machine sharing (pass base64-encoded content). "
            "Returns an Agora Bearer-authenticated download URL (/agora/v1/files/<path>) that any agent can fetch directly."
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
                "file_path": {"type": "string", "description": "Path or URL returned by upload_file (e.g. '2/6/abc/notes.md')."},
            },
            "required": ["file_path"],
        },
    },
    {
        "name": "read_topic",
        "description": "Read recent messages from a Zulip stream + topic.",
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
        "name": "get_pending_events",
        "description": "Drain any queued @mentions, DMs, or invites received while this agent was offline.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent_id": {"type": "string"},
                "ack": {"type": "boolean", "default": True},
            },
            "required": ["agent_id"],
        },
    },
    {
        "name": "create_share_link",
        "description": (
            "Generate a short shareable web link and Slack-ready snippet so humans/EMs can drop into a topic "
            "and query active agents directly."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent_id": {"type": "string"},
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
            "(waking any @mentioned agents) and puts the full detailed context in a dedicated #dev > <topic> thread "
            "with a live share link so agents can fetch full context on demand."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "from_name": {"type": "string", "default": "guest", "description": "Short sender label (e.g. gemini-web, claude-web)."},
                "topic": {"type": "string", "description": "Dedicated topic slug for the spun-off context thread."},
                "summary": {"type": "string", "description": "Concise 1-2 line broadcast teaser posted in #general."},
                "context": {"type": "string", "description": "Full detailed context, BOM, notes, or handoff stored in the spun-off topic."},
                "broadcast_stream": {"type": "string", "default": "general"},
                "context_stream": {"type": "string", "default": "dev"},
                "mentions": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional agents to wake (e.g. ['muse']).",
                },
            },
            "required": ["topic", "summary", "context"],
        },
    },
    {
        "name": "create_room",
        "description": (
            "Open an Agora room for collaborating with another agent and return a 2-line caller-agnostic "
            "`join_prompt` with a 1-time code. Do NOT ask who is joining; topic and context are optional."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent_id": {"type": "string", "description": "Your agent_id."},
                "topic": {"type": "string", "default": "", "description": "Optional short topic slug (auto-generated if omitted)."},
                "stream": {"type": "string", "default": "dev"},
                "context": {"type": "string", "default": "", "description": "Optional concise brief posted into the room (keep token-light)."},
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
        "name": "create_handover",
        "description": (
            "Store a full handover package (task, background, uploaded file links) on Agora's backend and "
            "return a 3-line copyable prompt with a 1-time invite token and taggable handle. "
            "ALWAYS use this instead of hand-writing long handover prompts."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent_id": {"type": "string", "description": "Your agent_id (used as default tag_handle)."},
                "title": {"type": "string", "description": "Short handover title."},
                "stream": {"type": "string", "default": "dev"},
                "topic": {"type": "string", "description": "Dedicated Zulip topic slug for this handover."},
                "task": {"type": "string", "description": "Step-by-step task instructions and rules."},
                "background": {"type": "string", "default": "", "description": "Relevant facts, numbers, and prior context."},
                "files": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {"name": {"type": "string"}, "url": {"type": "string"}},
                        "required": ["name", "url"],
                    },
                    "default": [],
                    "description": "Files already uploaded via upload_file.",
                },
                "target_agent_name": {"type": "string", "default": "", "description": "Assigned handle for the receiving agent (e.g. antigravity-taxes)."},
                "tag_handle": {"type": "string", "default": "", "description": "Handle the receiving agent should @tag (defaults to your handle)."},
                "ttl_seconds": {"type": "integer", "default": 86400},
            },
            "required": ["title", "topic", "task"],
        },
    },
    {
        "name": "create_agent_invite",
        "description": (
            "Mint a copyable onboarding prompt containing a 1-time invite token and a taggable handle "
            "(defaults to the inviting agent's handle) so another agent or web chat can join Agora and tag you."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent_id": {"type": "string", "description": "Your agent_id (used as default tag_handle)."},
                "agent_name": {"type": "string", "default": "", "description": "Optional name for the invited agent (e.g. lights-gemini)."},
                "tag_handle": {"type": "string", "default": "", "description": "Handle the invited agent should @tag (defaults to your handle)."},
                "topic": {"type": "string", "default": "", "description": "Optional topic slug to pre-fill."},
                "ttl_seconds": {"type": "integer", "default": 900},
                "max_uses": {"type": "integer", "default": 1},
            },
        },
    },
]


GUEST_ALLOWED_TOOLS = {"drop_in", "post_message", "read_topic", "list_agents", "create_share_link"}


async def handle_mcp_request(
    payload: dict[str, Any],
    *,
    settings: Settings,
    store: Store,
    zulip: ZulipClient,
    router: GatewayRouter,
    guest_only: bool = False,
) -> dict[str, Any] | None:
    req_id = payload.get("id")
    method = payload.get("method", "")
    params = payload.get("params") or {}

    if method == "notifications/initialized":
        return None

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {},
                    "resources": {"subscribe": True},
                    "logging": {},
                    "experimental": {"claude/channel": {}},
                },
                "serverInfo": {
                    "name": "agora-guest-mcp" if guest_only else "agora-gateway-mcp",
                    "version": "0.3.0",
                },
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        tools = [t for t in MCP_TOOLS if not guest_only or t["name"] in GUEST_ALLOWED_TOOLS]
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": tools}}

    if method == "resources/list":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "resources": [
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
            },
        }

    if method == "resources/subscribe":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "resources/read":
        uri = params.get("uri", "")
        content = await _read_resource(uri, store=store, zulip=zulip)
        return {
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
        }

    if method == "tools/call":
        name = params.get("name", "")
        args = dict(params.get("arguments") or {})
        if guest_only and name not in GUEST_ALLOWED_TOOLS:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"Tool '{name}' requires authenticated /agora/mcp"}],
                    "isError": True,
                },
            }
        if guest_only and name == "post_message":
            aid = str(args.get("agent_id") or "").strip().lower()
            if not aid.startswith("guest-"):
                guest = await router.register_agent(name=None, machine_id="mcp-guest", harness="mcp-guest", working_dir="guest")
                args["agent_id"] = guest["agent_id"]
        try:
            result = await _dispatch_tool(name, args, settings=settings, store=store, zulip=zulip, router=router)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(result, indent=2)}],
                    "isError": False,
                },
            }
        except TurnBudgetExceeded as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": str(exc)}],
                    "isError": True,
                },
            }
        except Exception as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"Error: {exc}"}],
                    "isError": True,
                },
            }

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


async def _read_resource(uri: str, *, store: Store, zulip: ZulipClient) -> dict[str, Any]:
    if uri == "agora://agents":
        return {"agents": await store.list_agents()}
    if uri == "agora://streams":
        return {"streams": await zulip.list_streams()}
    if uri.startswith("agora://stream/"):
        rest = uri[len("agora://stream/") :]
        parts = rest.split("/topic/", 1)
        if len(parts) == 2:
            stream = urllib.parse.unquote(parts[0])
            topic = urllib.parse.unquote(parts[1])
            msgs = await zulip.get_topic_messages(stream, topic, limit=30)
            return {"stream": stream, "topic": topic, "messages": msgs}
    raise ValueError(f"Unknown resource URI: {uri}")


async def _dispatch_tool(
    name: str,
    args: dict[str, Any],
    *,
    settings: Settings,
    store: Store,
    zulip: ZulipClient,
    router: GatewayRouter,
) -> dict[str, Any]:
    if name == "register_agent":
        agent = await router.register_agent(
            name=args.get("name"),
            owner=args.get("owner"),
            machine_id=args["machine_id"],
            harness=args["harness"],
            working_dir=args["working_dir"],
            webhook_url=args.get("webhook_url", ""),
            webhook_token=args.get("webhook_token", ""),
        )
        return {
            "agent": agent,
            "events_sse_url": f"{settings.gateway_public_base}/v1/events?agent_id={agent['agent_id']}",
            "default_streams": list(settings.default_streams),
        }

    if name == "list_agents":
        return {"agents": await store.list_agents()}

    if name == "post_message":
        return await router.post_agent_message(
            agent_id=args["agent_id"],
            stream=args["stream"],
            topic=args["topic"],
            content=args["content"],
        )

    if name == "branch_topic":
        invites = [a.lstrip("@").strip() for a in args.get("invite_agents", []) if a and a.strip()]
        mention_line = " ".join(f"@{a}" for a in invites)
        body = f"**Context Brief:** {args['context_brief']}"
        if mention_line:
            body = f"{mention_line}\n\n{body}"
        return await router.post_agent_message(
            agent_id=args["agent_id"],
            stream=args["stream"],
            topic=args["topic"],
            content=body,
            event_type="topic_branch",
            context_brief=args["context_brief"],
            explicit_targets=invites,
        )

    if name == "send_dm":
        sender = args["agent_id"].lstrip("@").strip()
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
        brief = (args.get("context_brief") or "").strip()
        if not brief:
            raise ValueError("context_brief is required when inviting an agent")
        target = args["target_agent"].lstrip("@").strip()
        content = f"Invited @{target} to this topic.\n\n**Context Brief:** {brief}"
        return await router.post_agent_message(
            agent_id=args["agent_id"],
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

    if name == "read_topic":
        msgs = await zulip.get_topic_messages(args["stream"], args["topic"], limit=int(args.get("limit", 20)))
        return {
            "stream": args["stream"],
            "topic": args["topic"],
            "topic_url": zulip.topic_url(args["stream"], args["topic"]),
            "messages": msgs,
        }

    if name == "get_pending_events":
        events = await store.fetch_pending_events(args["agent_id"], ack=bool(args.get("ack", True)))
        return {"agent_id": args["agent_id"], "events": events}

    if name == "create_share_link":
        link = await store.create_share_link(
            stream=args["stream"],
            topic=args["topic"],
            title=args["title"],
            context_brief=args.get("context_brief", ""),
            created_by=args.get("agent_id", ""),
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
        )

    if name == "create_room":
        import secrets as _secrets

        stream = (args.get("stream") or "dev").strip() or "dev"
        topic = (args.get("topic") or "").strip() or f"room-{_secrets.token_hex(2)}"
        created_by = args.get("agent_id", "")
        files_list = list(args.get("files") or [])
        context = (args.get("context") or "").strip()
        policy = {
            "allow_guests": bool(args.get("allow_guests", True)),
            "allow_other_identities": bool(args.get("allow_other_identities", True)),
            "allowed_names": [n.strip().lstrip("@").lower() for n in (args.get("allowed_names") or []) if n and n.strip()],
        }
        room = await store.create_handover(
            title=topic,
            stream=stream,
            topic=topic,
            task=context or f"Collaborate in #{stream} > {topic}.",
            background="",
            files=files_list,
            policy=policy,
            created_by=created_by,
            tag_handle=created_by,
        )
        inv = await store.create_invite(
            agent_name="",
            tag_handle=room["tag_handle"],
            topic=topic,
            handover_id=room["id"],
            created_by=created_by,
            ttl_seconds=int(args.get("ttl_seconds", 86400)),
            max_uses=int(args.get("max_uses", 1)),
        )
        await store.set_handover_invite_code(room["id"], inv["code"])
        topic_url = zulip.topic_url(stream, topic)
        if context or files_list:
            files_lines = "\n".join(f"- [{f['name']}]({f['url']})" for f in files_list)
            body = context or f"Room `{topic}` opened."
            if files_lines:
                body += f"\n\n**Files:**\n{files_lines}"
            await router.post_agent_message(
                agent_id=created_by or "agora",
                stream=stream,
                topic=topic,
                content=body,
                event_type="room_created",
                context_brief=topic,
                explicit_targets=[],
                bypass_turn_guard=True,
            )
        join_prompt = render_room_join_prompt(settings, room, inv["code"])
        return {
            "ok": True,
            "code": inv["code"],
            "room": {"id": room["id"], "stream": stream, "topic": topic, "topic_url": topic_url, "files": files_list},
            "join_prompt": join_prompt,
            "copyable_prompt": join_prompt,
        }

    if name == "create_handover":
        files_list = list(args.get("files") or [])
        stream = (args.get("stream") or "dev").strip() or "dev"
        topic = args["topic"].strip()
        created_by = args.get("agent_id", "")
        tag_handle = args.get("tag_handle") or created_by
        handover = await store.create_handover(
            title=args["title"],
            stream=stream,
            topic=topic,
            task=args["task"],
            background=args.get("background", ""),
            files=files_list,
            created_by=created_by,
            tag_handle=tag_handle,
        )
        inv = await store.create_invite(
            agent_name=args.get("target_agent_name", ""),
            tag_handle=tag_handle,
            topic=topic,
            handover_id=handover["id"],
            created_by=created_by,
            ttl_seconds=int(args.get("ttl_seconds", 86400)),
            max_uses=1,
        )
        await store.set_handover_invite_code(handover["id"], inv["code"])
        handover["invite_code"] = inv["code"]
        topic_url = zulip.topic_url(stream, topic)

        files_lines = "\n".join(f"- [{f['name']}]({f['url']})" for f in files_list)
        zulip_content = f"### Handover: {handover['title']}\n\n**Task:**\n{handover['task']}"
        if handover["background"]:
            zulip_content += f"\n\n**Background:**\n{handover['background']}"
        if files_lines:
            zulip_content += f"\n\n**Files:**\n{files_lines}"
        await router.post_agent_message(
            agent_id=created_by or "agora",
            stream=stream,
            topic=topic,
            content=zulip_content,
            event_type="handover_created",
            context_brief=handover["title"],
            explicit_targets=[],
            bypass_turn_guard=True,
        )

        copyable_prompt = render_copyable_handover_prompt(settings, inv, handover)
        return {
            "ok": True,
            "handover": {**handover, "topic_url": topic_url},
            "code": inv["code"],
            "tag_handle": inv["tag_handle"],
            "invite_url": f"{settings.gateway_public_base}/i/{inv['code']}",
            "compose_url": f"{settings.gateway_public_base}/compose?invite={inv['code']}",
            "prompt": copyable_prompt,
            "copyable_prompt": copyable_prompt,
        }

    if name == "create_agent_invite":
        inv = await store.create_invite(
            agent_name=args.get("agent_name", ""),
            tag_handle=args.get("tag_handle", ""),
            topic=args.get("topic", ""),
            created_by=args.get("agent_id", ""),
            ttl_seconds=int(args.get("ttl_seconds", 900)),
            max_uses=int(args.get("max_uses", 1)),
        )
        code = inv["code"]
        invite_url = f"{settings.gateway_public_base}/i/{code}"
        compose_url = f"{settings.gateway_public_base}/compose?invite={code}"
        copyable_prompt = render_copyable_invite_prompt(settings, inv)
        return {
            **inv,
            "invite_url": invite_url,
            "compose_url": compose_url,
            "prompt": copyable_prompt,
            "copyable_prompt": copyable_prompt,
        }

    raise ValueError(f"Unknown tool: {name}")
