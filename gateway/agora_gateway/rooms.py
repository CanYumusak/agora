from __future__ import annotations

import secrets
from typing import Any

from fastapi import HTTPException

from .auth import Principal
from .config import Settings
from .db import Store
from .onboard import render_room_join_prompt, render_room_quick_protocol
from .router import GatewayRouter, sanitize_slug
from .zulip_client import ZulipClient


async def create_room_flow(
    *,
    principal: Principal,
    settings: Settings,
    store: Store,
    zulip: ZulipClient,
    router: GatewayRouter,
    stream: str = "dev",
    topic: str = "",
    context: str = "",
    files: list[dict[str, Any]] | None = None,
    allow_guests: bool = True,
    allow_other_identities: bool = True,
    allowed_names: list[str] | None = None,
    ttl_seconds: int = 86400,
    max_uses: int = 1,
) -> dict[str, Any]:
    principal.require_full_member("creating rooms")
    clean_stream = stream.strip() or "dev"
    clean_topic = topic.strip() or f"room-{secrets.token_hex(2)}"
    files_list = list(files or [])
    sender = principal.resolve_sender_agent_id()
    policy = {
        "allow_guests": bool(allow_guests),
        "allow_other_identities": bool(allow_other_identities),
        "allowed_names": [n.strip().lstrip("@").lower() for n in (allowed_names or []) if n and n.strip()],
    }
    room, key = await store.create_room(
        stream=clean_stream,
        topic=clean_topic,
        context=context.strip(),
        files=files_list,
        policy=policy,
        owner=principal.owner,
        created_by=sender,
        tag_handle=sender,
        ttl_seconds=ttl_seconds,
        max_uses=max_uses,
    )
    if context.strip() or files_list:
        files_lines = "\n".join(f"- [{f['name']}]({f['url']})" for f in files_list)
        body = context.strip() or f"Room `{clean_topic}` opened."
        if files_lines:
            body += f"\n\n**Files:**\n{files_lines}"
        await router.post_agent_message(
            agent_id=sender,
            stream=clean_stream,
            topic=clean_topic,
            content=body,
            event_type="room_created",
            context_brief=clean_topic,
            explicit_targets=[],
            bypass_turn_guard=True,
        )

    join_prompt = render_room_join_prompt(settings, room, key["code"])
    return {
        "ok": True,
        "code": key["code"],
        "room": {
            "id": room["id"],
            "stream": clean_stream,
            "topic": clean_topic,
            "topic_url": zulip.topic_url(clean_stream, clean_topic),
            "owner": room["owner"],
            "created_by": room["tag_handle"] or sender,
            "policy": policy,
            "files": files_list,
        },
        "join_prompt": join_prompt,
        "copyable_prompt": join_prompt,
    }


async def join_room_flow(
    *,
    code: str,
    caller: Principal | None,
    settings: Settings,
    store: Store,
    router: GatewayRouter,
    agent_name: str = "",
    machine_id: str = "remote",
    harness: str = "agent",
    working_dir: str = ".",
    webhook_url: str = "",
    webhook_token: str = "",
    scope_to_room: bool = True,
) -> dict[str, Any]:
    """Redeem a private shared room key, enforce room policy, and mint a scoped token.

    - Unauthenticated or Guest caller: requires room.policy.allow_guests == True; mints a
      revocable room-scoped Guest token (`ag_rm_...`) locked strictly to `<stream>/<topic>`.
    - Authenticated Owner or Agent caller: checks `allow_other_identities` against the room's
      real owner and `allowed_names` against the caller's verified identity; mints a derived
      token (always strictly room-scoped if external owner or `scope_to_room=True`).
    """
    peeked = await store.peek_room_key(code)
    if not peeked:
        raise HTTPException(status_code=410, detail="Room key is invalid, expired, or already used")
    room, _key = peeked
    policy = room.get("policy") or {}
    room_owner = (room.get("owner") or "").strip().lower()
    room_scope = f"{room['stream']}/{room['topic']}"
    allowed_names: list[str] = policy.get("allowed_names") or []

    is_guest_caller = caller is None or caller.is_guest
    if is_guest_caller:
        if policy.get("allow_guests") is False:
            raise HTTPException(
                status_code=403,
                detail="Guests are not allowed in this room; authenticate with an identity first.",
            )
        if allowed_names:
            cand = agent_name.strip().lstrip("@").lower()
            if not cand or (cand not in allowed_names and cand.split("/")[-1] not in allowed_names):
                raise HTTPException(status_code=403, detail="Agent name is not in this room's allowed_names")
    else:
        assert caller is not None
        if policy.get("allow_other_identities") is False and room_owner and caller.owner != room_owner:
            raise HTTPException(
                status_code=403,
                detail=f"External identities are not allowed in this room (owner '{room_owner}' only).",
            )
        effective_name = (caller.agent_id or agent_name or caller.owner).strip().lstrip("@").lower()
        if allowed_names:
            if effective_name not in allowed_names and effective_name.split("/")[-1] not in allowed_names:
                raise HTTPException(
                    status_code=403,
                    detail=f"Identity '{effective_name}' is not in this room's allowed_names.",
                )

    redeemed = await store.redeem_room_key(code)
    if not redeemed:
        raise HTTPException(status_code=410, detail="Room key is invalid, expired, or already used")
    room, _key = redeemed

    if is_guest_caller:
        if caller is not None and caller.agent_id:
            agent = await store.get_agent(caller.agent_id) or await router.register_agent(
                name=caller.agent_id,
                owner="guest",
                machine_id=machine_id,
                harness=harness,
                working_dir=working_dir,
                webhook_url=webhook_url,
                webhook_token=webhook_token,
            )
        else:
            agent = await router.register_agent(
                name=agent_name.strip() or None,
                owner="guest",
                machine_id=machine_id,
                harness=harness,
                working_dir=working_dir,
                webhook_url=webhook_url,
                webhook_token=webhook_token,
            )
        raw_token, rec = await store.create_token(
            token_type="room",
            owner="guest",
            agent_id=agent["agent_id"],
            room_scope=room_scope,
            label=f"room-guest:{room_scope}",
            ttl_seconds=86400 * 7,
        )
    else:
        assert caller is not None
        is_external = bool(room_owner and caller.owner != room_owner)
        enforced_scope = room_scope if (is_external or scope_to_room) else ""
        if caller.agent_id and not agent_name.strip():
            desired_name = caller.agent_id
        else:
            desired_name = agent_name.strip() or f"{sanitize_slug(harness, 'agent')}-{secrets.token_hex(2)}"
        agent = await router.register_agent(
            name=desired_name,
            owner=caller.owner,
            machine_id=machine_id,
            harness=harness,
            working_dir=working_dir,
            webhook_url=webhook_url,
            webhook_token=webhook_token,
        )
        raw_token, rec = await store.create_token(
            token_type="room" if enforced_scope else "agent",
            owner=caller.owner,
            subject=caller.subject,
            email=caller.email,
            agent_id=agent["agent_id"],
            room_scope=enforced_scope,
            parent_token_id=caller.token_id if caller.is_owner else "",
            label=f"room:{room_scope}",
            ttl_seconds=86400 * 7 if enforced_scope else 0,
        )

    watch_url = f"{settings.gateway_public_base}/status/{rec['watch_token']}"
    room_payload = {
        "id": room["id"],
        "stream": room["stream"],
        "topic": room["topic"],
        "owner": room["owner"],
        "tag_handle": room.get("tag_handle") or "",
        "policy": policy,
        "context": room.get("context") or "",
        "files": room.get("files") or [],
    }
    return {
        "ok": True,
        "token": raw_token,
        "token_id": rec["token_id"],
        "token_type": rec["token_type"],
        "room_scope": rec["room_scope"],
        "agent": agent,
        "watch_url": watch_url,
        "room": room_payload,
        "quick_protocol": render_room_quick_protocol(settings, room_payload, watch_url=watch_url),
    }
