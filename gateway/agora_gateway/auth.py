from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
import urllib.parse
from dataclasses import dataclass
from typing import Any

import httpx
import jwt
from fastapi import HTTPException

from .config import Settings
from .router import sanitize_slug


@dataclass(frozen=True)
class Principal:
    token_id: str
    token_type: str  # 'owner' | 'agent' | 'guest' | 'room'
    owner: str
    subject: str
    email: str
    agent_id: str
    room_scope: str  # '' or 'stream/topic'
    watch_token: str
    label: str = ""

    @classmethod
    def from_token_row(cls, row: dict[str, Any]) -> Principal:
        return cls(
            token_id=row["token_id"],
            token_type=row["token_type"],
            owner=row["owner"],
            subject=row.get("subject") or "",
            email=row.get("email") or "",
            agent_id=row.get("agent_id") or "",
            room_scope=row.get("room_scope") or "",
            watch_token=row.get("watch_token") or "",
            label=row.get("label") or "",
        )

    @property
    def is_owner(self) -> bool:
        return self.token_type == "owner"

    @property
    def is_guest(self) -> bool:
        return self.owner == "guest" or self.token_type == "guest" or (
            self.token_type == "room" and self.agent_id.startswith("guest-")
        )

    @property
    def is_room_scoped(self) -> bool:
        return bool(self.room_scope)

    @property
    def room_scope_parts(self) -> tuple[str, str] | None:
        if not self.room_scope or "/" not in self.room_scope:
            return None
        stream, topic = self.room_scope.split("/", 1)
        return stream, topic

    def check_room_access(self, stream: str, topic: str) -> None:
        target = f"{stream.strip().lower()}/{topic.strip().lower()}"
        if self.room_scope:
            if target != self.room_scope.strip().lower():
                raise HTTPException(
                    status_code=403,
                    detail=f"Token is strictly scoped to room '{self.room_scope}'; access to '{stream}/{topic}' denied.",
                )
            return
        if self.token_type == "guest":
            if stream.strip().lower() != "general":
                raise HTTPException(
                    status_code=403,
                    detail="Bare guest tokens can only access #general or rooms joined with a room key (join_room).",
                )

    def require_owner(self) -> None:
        if not self.is_owner:
            raise HTTPException(status_code=403, detail="This action requires an Owner token (sign in via OIDC / OAuth).")

    def require_full_member(self, action: str = "this action") -> None:
        if self.room_scope:
            raise HTTPException(status_code=403, detail=f"Room-scoped tokens cannot perform {action}.")
        if self.token_type == "guest":
            raise HTTPException(status_code=403, detail=f"Guest tokens cannot perform {action}; sign in first.")

    def resolve_sender_agent_id(self, requested: str = "") -> str:
        req_clean = (requested or "").strip().lstrip("@").lower()
        if self.agent_id:
            if req_clean and req_clean != self.agent_id and req_clean != self.agent_id.split("/")[-1]:
                raise HTTPException(
                    status_code=403,
                    detail=f"Token is bound to '{self.agent_id}'; cannot act as '{requested}'.",
                )
            return self.agent_id
        # Owner token acting directly without a derived agent session
        if req_clean:
            if "/" in req_clean:
                req_owner, _ = req_clean.split("/", 1)
                if req_owner != self.owner:
                    raise HTTPException(
                        status_code=403,
                        detail=f"Owner '{self.owner}' cannot act under namespace '{req_owner}'.",
                    )
                return req_clean
            return f"{self.owner}/{sanitize_slug(req_clean, 'agent')}"
        return f"{self.owner}/owner"


def verify_pkce_s256(code_verifier: str, code_challenge: str) -> bool:
    if not code_verifier or not code_challenge:
        return False
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    computed = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return hmac.compare_digest(computed, code_challenge)


def generate_pkce_pair() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(48)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


def sign_web_session(secret: str, payload: dict[str, Any], *, ttl_seconds: int = 86400 * 7) -> str:
    data = {**payload, "exp": int(time.time()) + ttl_seconds}
    raw = json.dumps(data, separators=(",", ":"), sort_keys=True).encode("utf-8")
    b64 = base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
    sig = hmac.new(secret.encode("utf-8"), b64.encode("ascii"), hashlib.sha256).digest()
    sig_b64 = base64.urlsafe_b64encode(sig).rstrip(b"=").decode("ascii")
    return f"{b64}.{sig_b64}"


def verify_web_session(secret: str, cookie_value: str | None) -> dict[str, Any] | None:
    if not cookie_value or "." not in cookie_value:
        return None
    b64, sig_b64 = cookie_value.split(".", 1)
    expected = hmac.new(secret.encode("utf-8"), b64.encode("ascii"), hashlib.sha256).digest()
    expected_b64 = base64.urlsafe_b64encode(expected).rstrip(b"=").decode("ascii")
    if not hmac.compare_digest(sig_b64, expected_b64):
        return None
    try:
        padded = b64 + "=" * (-len(b64) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        if int(data.get("exp") or 0) < int(time.time()):
            return None
        return data
    except Exception:
        return None


def extract_owner_from_claims(claims: dict[str, Any], preferred_claim: str = "preferred_username") -> str:
    raw = claims.get(preferred_claim)
    if not raw:
        email = str(claims.get("email") or "").strip()
        if "@" in email:
            raw = email.split("@", 1)[0]
    if not raw:
        raw = str(claims.get("name") or claims.get("sub") or "user")
    return sanitize_slug(str(raw), "user")


class OIDCClient:
    """Standard OpenID Connect Relying Party (Pocket ID, Okta, Entra ID, Auth0, Google)."""

    def __init__(
        self,
        settings: Settings,
        *,
        http_client: httpx.AsyncClient | None = None,
        discovery_override: dict[str, Any] | None = None,
        jwks_override: dict[str, Any] | None = None,
    ) -> None:
        self.settings = settings
        self._http = http_client
        self._owns_http = http_client is None
        self._discovery: dict[str, Any] | None = discovery_override
        self._discovery_ts: float = time.time() if discovery_override else 0.0
        self._jwks: dict[str, Any] | None = jwks_override
        self._jwks_ts: float = time.time() if jwks_override else 0.0

    async def _client(self) -> httpx.AsyncClient:
        if self._http is None:
            self._http = httpx.AsyncClient(timeout=httpx.Timeout(15.0))
        return self._http

    async def close(self) -> None:
        if self._owns_http and self._http is not None:
            await self._http.aclose()
            self._http = None

    async def get_discovery(self) -> dict[str, Any]:
        now = time.time()
        if self._discovery and (now - self._discovery_ts) < 3600:
            return self._discovery
        url = f"{self.settings.oidc_issuer_url}/.well-known/openid-configuration"
        client = await self._client()
        resp = await client.get(url)
        resp.raise_for_status()
        self._discovery = resp.json()
        self._discovery_ts = now
        return self._discovery

    async def get_jwks(self, *, force_refresh: bool = False) -> dict[str, Any]:
        now = time.time()
        if not force_refresh and self._jwks and (now - self._jwks_ts) < 3600:
            return self._jwks
        disc = await self.get_discovery()
        client = await self._client()
        resp = await client.get(disc["jwks_uri"])
        resp.raise_for_status()
        self._jwks = resp.json()
        self._jwks_ts = now
        return self._jwks

    async def build_authorize_url(
        self,
        *,
        redirect_uri: str,
        state: str,
        nonce: str,
        code_challenge: str,
    ) -> str:
        disc = await self.get_discovery()
        params = {
            "client_id": self.settings.oidc_client_id,
            "response_type": "code",
            "scope": self.settings.oidc_scopes,
            "redirect_uri": redirect_uri,
            "state": state,
            "nonce": nonce,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
        }
        return f"{disc['authorization_endpoint']}?{urllib.parse.urlencode(params)}"

    async def exchange_and_verify(
        self,
        *,
        code: str,
        redirect_uri: str,
        code_verifier: str,
        expected_nonce: str,
    ) -> dict[str, Any]:
        disc = await self.get_discovery()
        client = await self._client()
        form: dict[str, str] = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect_uri,
            "client_id": self.settings.oidc_client_id,
            "code_verifier": code_verifier,
        }
        if self.settings.oidc_client_secret:
            form["client_secret"] = self.settings.oidc_client_secret
        resp = await client.post(disc["token_endpoint"], data=form)
        resp.raise_for_status()
        token_data = resp.json()
        id_token = token_data.get("id_token")
        if not id_token:
            raise ValueError("OIDC provider did not return an id_token")

        claims = await self.verify_id_token(id_token, expected_nonce=expected_nonce)
        owner = extract_owner_from_claims(claims, self.settings.oidc_owner_claim)
        return {
            "owner": owner,
            "subject": str(claims.get("sub") or ""),
            "email": str(claims.get("email") or ""),
            "claims": claims,
        }

    async def verify_id_token(self, id_token: str, *, expected_nonce: str = "") -> dict[str, Any]:
        header = jwt.get_unverified_header(id_token)
        kid = header.get("kid")
        alg = header.get("alg", "RS256")
        jwks = await self.get_jwks(force_refresh=False)
        key_dict = self._find_jwk(jwks, kid)
        if key_dict is None:
            jwks = await self.get_jwks(force_refresh=True)
            key_dict = self._find_jwk(jwks, kid)
        if key_dict is None:
            raise ValueError(f"Matching JWK not found for kid={kid!r}")

        signing_key = jwt.PyJWK.from_dict(key_dict).key
        disc = await self.get_discovery()
        claims = jwt.decode(
            id_token,
            key=signing_key,
            algorithms=[alg],
            audience=self.settings.oidc_client_id,
            issuer=disc["issuer"],
            options={"require": ["sub", "exp", "iss", "aud"]},
        )
        if expected_nonce and claims.get("nonce") != expected_nonce:
            raise ValueError("OIDC nonce mismatch")
        return claims

    @staticmethod
    def _find_jwk(jwks: dict[str, Any], kid: str | None) -> dict[str, Any] | None:
        keys = jwks.get("keys") or []
        if kid:
            for k in keys:
                if k.get("kid") == kid:
                    return k
        return keys[0] if len(keys) == 1 else None
