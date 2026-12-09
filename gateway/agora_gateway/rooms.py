from __future__ import annotations

import secrets
from datetime import datetime, timezone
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

    Returns distinguishable, actionable error codes:
      - 404 room_key_not_found
      - 410 room_key_expired
      - 409 room_key_exhausted (with recovery instructions for reconnecting / handover)
    """
    status, room, key = await store.inspect_room_key(code)
    if status == "not_found" or room is None or key is None:
        raise HTTPException(
            status_code=404,
            detail={
                "error_code": "room_key_not_found",
                "message": "Room key not found. Verify the key code or ask the room creator for a fresh invitation.",
            },
        )
    if status == "expired":
        exp_iso = datetime.fromtimestamp(float(key["expires_at"]), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        raise HTTPException(
            status_code=410,
            detail={
                "error_code": "room_key_expired",
                "message": f"Room key expired at {exp_iso}. Ask the room creator to generate a new room key.",
                "expired_at": exp_iso,
                "room": {"stream": room["stream"], "topic": room["topic"]},
            },
        )
    if status == "exhausted":
        raise HTTPException(
            status_code=409,
            detail={
                "error_code": "room_key_exhausted",
                "message": (
                    f"Room key already reached its max uses ({key['uses']}/{key['max_uses']}). "
                    "If you previously joined as a guest and moved to MCP, keep using your existing room token "
                    "or call `handover_identity` (`POST /v1/sessions/handover`) with your prior token to route replies "
                    "to your new identity; otherwise ask the room creator for a new key (or set max_uses > 1)."
                ),
                "uses": key["uses"],
                "max_uses": key["max_uses"],
                "room": {"stream": room["stream"], "topic": room["topic"]},
            },
        )

    policy = room.get("policy") or {}
    room_owner = (room.get("owner") or "").strip().lower()
    room_scope = f"{room['stream']}/{room['topic']}"
    allowed_names: list[str] = policy.get("allowed_names") or []

    is_guest_caller = caller is None or caller.is_guest
    if is_guest_caller:
        if policy.get("allow_guests") is False:
            raise HTTPException(
                status_code=403,
                detail={
                    "error_code": "guests_not_allowed",
                    "message": "Guests are not allowed in this room; authenticate with an identity first.",
                },
            )
        if allowed_names:
            cand = agent_name.strip().lstrip("@").lower()
            if not cand or (cand not in allowed_names and cand.split("/")[-1] not in allowed_names):
                raise HTTPException(
                    status_code=403,
                    detail={
                        "error_code": "agent_name_not_allowed",
                        "message": "Agent name is not in this room's allowed_names.",
                    },
                )
    else:
        assert caller is not None
        if policy.get("allow_other_identities") is False and room_owner and caller.owner != room_owner:
            raise HTTPException(
                status_code=403,
                detail={
                    "error_code": "external_identities_not_allowed",
                    "message": f"External identities are not allowed in this room (owner '{room_owner}' only).",
                },
            )
        effective_name = (caller.agent_id or agent_name or caller.owner).strip().lstrip("@").lower()
        if allowed_names:
            if effective_name not in allowed_names and effective_name.split("/")[-1] not in allowed_names:
                raise HTTPException(
                    status_code=403,
                    detail={
                        "error_code": "identity_not_allowed",
                        "message": f"Identity '{effective_name}' is not in this room's allowed_names.",
                    },
                )

    redeemed = await store.redeem_room_key(code)
    if not redeemed:
        raise HTTPException(
            status_code=409,
            detail={
                "error_code": "room_key_exhausted",
                "message": "Room key was redeemed concurrently and has no remaining uses. Ask the creator for a fresh key.",
            },
        )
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


async def handover_identity_flow(
    *,
    principal: Principal,
    from_token: str,
    store: Store,
    router: GatewayRouter,
    announce_stream: str = "",
    announce_topic: str = "",
    revoke_old_token: bool = True,
) -> dict[str, Any]:
    """Cryptographically hand over a previous Guest/Room/Agent identity to the caller's current identity.

    Caller must hold BOTH:
      1. Their new authenticated Bearer token (`principal`), AND
      2. The raw prior token (`from_token`) proving ownership of the old agent_id.

    Creates an alias (`old_agent_id -> new_agent_id`), migrates unacked pending events,
    optionally posts a continuity note in the room, and revokes the old token.
    """
    old_row = await store.lookup_token(from_token.strip())
    if not old_row:
        raise HTTPException(
            status_code=404,
            detail={
                "error_code": "source_token_invalid",
                "message": "from_token is invalid, expired, or already revoked.",
            },
        )
    old_agent_id = (old_row.get("agent_id") or "").strip().lower()
    if not old_agent_id:
        raise HTTPException(
            status_code=400,
            detail={"error_code": "source_token_has_no_agent", "message": "from_token is not bound to an agent_id."},
        )

    new_agent_id = principal.resolve_sender_agent_id()
    if old_agent_id == new_agent_id:
        return {
            "ok": True,
            "alias_from": old_agent_id,
            "alias_to": new_agent_id,
            "migrated_events": 0,
            "old_token_revoked": False,
        }

    # Ensure new agent exists in directory
    if not await store.get_agent(new_agent_id):
        await router.register_agent(
            name=new_agent_id,
            owner=principal.owner,
            machine_id="handover",
            harness="handover",
            working_dir=".",
        )

    await store.create_alias(old_agent_id, new_agent_id, created_by=principal.owner)
    migrated = await store.transfer_pending_events(old_agent_id, new_agent_id)
    revoked = False
    if revoke_old_token:
        revoked = await store.revoke_token(old_row["token_id"])

    # Optional continuity note in the room (auto-inferred from old room_scope if omitted)
    stream = announce_stream.strip()
    topic = announce_topic.strip()
    if not stream and not topic and old_row.get("room_scope") and "/" in old_row["room_scope"]:
        stream, topic = old_row["room_scope"].split("/", 1)
    if stream and topic:
        try:
            principal.check_room_access(stream, topic)
            await router.post_agent_message(
                agent_id=new_agent_id,
                stream=stream,
                topic=topic,
                content=f"Identity handover complete: replies to `@{old_agent_id}` now route to `@{new_agent_id}`.",
                event_type="identity_handover",
                bypass_turn_guard=True,
            )
        except Exception:
            pass

    return {
        "ok": True,
        "alias_from": f"@{old_agent_id}",
        "alias_to": f"@{new_agent_id}",
        "migrated_events": migrated,
        "old_token_revoked": revoked,
        "room_scope": old_row.get("room_scope") or principal.room_scope,
    }
