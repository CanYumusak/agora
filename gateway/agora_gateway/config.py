from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Settings:
    public_url: str = field(
        default_factory=lambda: os.environ.get("AGORA_PUBLIC_URL", "https://agora.rollheiser.dev").rstrip("/")
    )
    agora_token: str = field(default_factory=lambda: os.environ.get("AGORA_TOKEN", ""))
    allow_anon_guest: bool = field(
        default_factory=lambda: os.environ.get("AGORA_ALLOW_ANON_GUEST", "true").lower() not in ("0", "false", "no")
    )
    default_owner: str = field(default_factory=lambda: os.environ.get("AGORA_OWNER", "owner"))
    max_consecutive_agent_turns: int = field(
        default_factory=lambda: int(os.environ.get("AGORA_MAX_CONSECUTIVE_AGENT_TURNS", "8"))
    )
    default_streams: tuple[str, ...] = field(
        default_factory=lambda: tuple(
            s.strip() for s in os.environ.get("AGORA_DEFAULT_STREAMS", "general,dev,ops,dms").split(",") if s.strip()
        )
    )
    db_path: str = field(default_factory=lambda: os.environ.get("AGORA_DB_PATH", "/data/agora.db"))

    # Zulip connection
    zulip_internal_url: str = field(
        default_factory=lambda: os.environ.get("ZULIP_INTERNAL_URL", "http://zulip:80").rstrip("/")
    )
    zulip_external_host: str = field(
        default_factory=lambda: os.environ.get("ZULIP_EXTERNAL_HOST", "agora.rollheiser.dev")
    )
    zulip_bot_email: str = field(default_factory=lambda: os.environ.get("ZULIP_BOT_EMAIL", ""))
    zulip_bot_api_key: str = field(default_factory=lambda: os.environ.get("ZULIP_BOT_API_KEY", ""))

    # Optional static webhook for @muse (alternatively Muse registers its own webhook or uses SSE/MCP)
    muse_webhook_url: str = field(default_factory=lambda: os.environ.get("MUSE_WEBHOOK_URL", ""))
    muse_webhook_token: str = field(default_factory=lambda: os.environ.get("MUSE_WEBHOOK_TOKEN", ""))

    @property
    def zulip_configured(self) -> bool:
        return bool(self.zulip_internal_url and self.zulip_bot_email and self.zulip_bot_api_key)

    @property
    def muse_webhook_configured(self) -> bool:
        return bool(self.muse_webhook_url)

    @property
    def gateway_public_base(self) -> str:
        return f"{self.public_url}/agora"
