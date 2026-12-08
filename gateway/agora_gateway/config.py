from __future__ import annotations

import os
import secrets
from dataclasses import dataclass, field


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() not in ("0", "false", "no", "off")


@dataclass(frozen=True)
class Settings:
    public_url: str = field(
        default_factory=lambda: os.environ.get("AGORA_PUBLIC_URL", "https://agora.rollheiser.dev").rstrip("/")
    )
    mcp_public_url: str = field(
        default_factory=lambda: os.environ.get("AGORA_MCP_PUBLIC_URL", "").rstrip("/")
    )
    session_secret: str = field(
        default_factory=lambda: os.environ.get("AGORA_SESSION_SECRET", "") or secrets.token_urlsafe(32)
    )

    # Standard OIDC identity provider (Pocket ID, Okta, Entra ID, Auth0, Google, etc.)
    oidc_issuer_url: str = field(
        default_factory=lambda: os.environ.get("OIDC_ISSUER_URL", "").rstrip("/")
    )
    oidc_client_id: str = field(default_factory=lambda: os.environ.get("OIDC_CLIENT_ID", "").strip())
    oidc_client_secret: str = field(default_factory=lambda: os.environ.get("OIDC_CLIENT_SECRET", "").strip())
    oidc_scopes: str = field(default_factory=lambda: os.environ.get("OIDC_SCOPES", "openid profile email").strip())
    oidc_owner_claim: str = field(
        default_factory=lambda: os.environ.get("OIDC_OWNER_CLAIM", "preferred_username").strip()
    )

    # Local zero-IdP try-it-out auth (auto-enabled ONLY when OIDC is not configured)
    dev_auth: bool = field(
        default_factory=lambda: _env_bool(
            "AGORA_DEV_AUTH",
            default=not bool(os.environ.get("OIDC_ISSUER_URL", "").strip()),
        )
    )

    # Guest mode (mint revocable guest / room-scoped guest tokens)
    allow_guest: bool = field(default_factory=lambda: _env_bool("AGORA_ALLOW_GUEST", default=True))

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

    @property
    def oidc_configured(self) -> bool:
        return bool(self.oidc_issuer_url and self.oidc_client_id)

    @property
    def zulip_configured(self) -> bool:
        return bool(self.zulip_internal_url and self.zulip_bot_email and self.zulip_bot_api_key)

    @property
    def gateway_public_base(self) -> str:
        return f"{self.public_url}/agora"

    @property
    def mcp_base_url(self) -> str:
        return self.mcp_public_url or self.gateway_public_base
