#!/usr/bin/env bash
set -euo pipefail

# Idempotently provisions the root Zulip realm, admin account, Agora Gateway bot,
# and default broadcast streams (#general, #dev, #ops, #dms), then writes
# ZULIP_BOT_API_KEY into .env and restarts the gateway container.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ROOT_DIR}/.env"

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "Missing ${ENV_FILE}. Copy .env.example to .env first." >&2
  exit 1
fi

# shellcheck disable=SC1090
set -a
source "${ENV_FILE}"
set +a

AGORA_HOST="${AGORA_HOST:-agora.rollheiser.dev}"
AGORA_ADMIN_EMAIL="${AGORA_ADMIN_EMAIL:-admin@rollheiser.dev}"
AGORA_ADMIN_NAME="${AGORA_ADMIN_NAME:-Can}"
ZULIP_BOT_EMAIL="${ZULIP_BOT_EMAIL:-agora-bot@${AGORA_HOST}}"
AGORA_DEFAULT_STREAMS="${AGORA_DEFAULT_STREAMS:-general,dev,ops,dms}"
AGORA_ADMIN_PASSWORD="${AGORA_ADMIN_PASSWORD:-}"

echo "[agora] Waiting for Zulip container healthcheck..."
for i in $(seq 1 90); do
  cid="$(docker compose -f "${ROOT_DIR}/compose.yaml" ps -q zulip || true)"
  hstatus="$(docker inspect --format '{{.State.Health.Status}}' "${cid}" 2>/dev/null || echo starting)"
  if [[ "${hstatus}" == "healthy" ]]; then
    echo "[agora] Zulip container is healthy."
    break
  fi
  if [[ "$i" -eq 90 ]]; then
    echo "[agora] Timed out waiting for Zulip to become healthy (status=${hstatus})." >&2
    exit 1
  fi
  sleep 5
done

echo "[agora] Provisioning realm, admin, bot, and default streams..."
OUTPUT="$(docker compose -f "${ROOT_DIR}/compose.yaml" exec -T -u zulip \
  -e AGORA_ADMIN_EMAIL="${AGORA_ADMIN_EMAIL}" \
  -e AGORA_ADMIN_NAME="${AGORA_ADMIN_NAME}" \
  -e AGORA_ADMIN_PASSWORD="${AGORA_ADMIN_PASSWORD}" \
  -e ZULIP_BOT_EMAIL="${ZULIP_BOT_EMAIL}" \
  -e AGORA_DEFAULT_STREAMS="${AGORA_DEFAULT_STREAMS}" \
  zulip /home/zulip/deployments/current/manage.py shell <<'PYEOF'
import os
import secrets
from zerver.actions.create_realm import do_create_realm
from zerver.actions.create_user import do_create_user
from zerver.actions.streams import bulk_add_subscriptions
from zerver.lib.streams import create_stream_if_needed
from zerver.models import Realm, UserProfile

admin_email = os.environ["AGORA_ADMIN_EMAIL"]
admin_name = os.environ["AGORA_ADMIN_NAME"]
admin_password = os.environ.get("AGORA_ADMIN_PASSWORD") or ""
bot_email = os.environ["ZULIP_BOT_EMAIL"]
stream_names = [s.strip() for s in os.environ["AGORA_DEFAULT_STREAMS"].split(",") if s.strip()]

realm = Realm.objects.filter(string_id="").first()
if realm is None:
    realm = do_create_realm(
        string_id="",
        name="Agora",
        emails_restricted_to_domains=False,
        invite_required=False,
    )
    print("REALM_CREATED=1")
else:
    print("REALM_CREATED=0")

admin = UserProfile.objects.filter(realm=realm, delivery_email__iexact=admin_email).first()
generated_password = ""
if admin is None:
    if not admin_password:
        generated_password = secrets.token_urlsafe(18)
        admin_password = generated_password
    admin = do_create_user(
        email=admin_email,
        password=admin_password,
        realm=realm,
        full_name=admin_name,
        role=UserProfile.ROLE_REALM_OWNER,
        acting_user=None,
    )
    print("ADMIN_CREATED=1")
else:
    print("ADMIN_CREATED=0")

bot = UserProfile.objects.filter(realm=realm, email__iexact=bot_email).first()
if bot is None:
    bot = do_create_user(
        email=bot_email,
        password=None,
        realm=realm,
        full_name="Agora Gateway",
        bot_type=UserProfile.DEFAULT_BOT,
        bot_owner=admin,
        role=UserProfile.ROLE_REALM_ADMINISTRATOR,
        acting_user=admin,
    )
    print("BOT_CREATED=1")
else:
    print("BOT_CREATED=0")

created_streams = []
streams = []
for name in stream_names:
    stream, created = create_stream_if_needed(
        realm,
        name,
        stream_description=f"Agora #{name} channel",
        acting_user=admin,
    )
    streams.append(stream)
    if created:
        created_streams.append(name)

bulk_add_subscriptions(realm, streams, [admin, bot], acting_user=admin)

print(f"BOT_EMAIL={bot.email}")
print(f"BOT_API_KEY={bot.api_key}")
if generated_password:
    print(f"GENERATED_ADMIN_PASSWORD={generated_password}")
print(f"CREATED_STREAMS={','.join(created_streams)}")
PYEOF
)"

BOT_API_KEY="$(echo "${OUTPUT}" | awk -F= '/^BOT_API_KEY=/{print $2}' | tail -n1)"
BOT_EMAIL_OUT="$(echo "${OUTPUT}" | awk -F= '/^BOT_EMAIL=/{print $2}' | tail -n1)"
GEN_PW="$(echo "${OUTPUT}" | awk -F= '/^GENERATED_ADMIN_PASSWORD=/{print $2}' | tail -n1 || true)"

if [[ -z "${BOT_API_KEY}" ]]; then
  echo "[agora] Failed to retrieve BOT_API_KEY from Zulip provisioning output:" >&2
  echo "${OUTPUT}" >&2
  exit 1
fi

# Update .env idempotently
python3 - "${ENV_FILE}" "${BOT_EMAIL_OUT}" "${BOT_API_KEY}" <<'PYEOF'
import sys
from pathlib import Path

env_path = Path(sys.argv[1])
bot_email = sys.argv[2]
bot_key = sys.argv[3]

lines = env_path.read_text().splitlines()
updated = []
seen_email = False
seen_key = False
for line in lines:
    if line.startswith("ZULIP_BOT_EMAIL="):
        updated.append(f"ZULIP_BOT_EMAIL={bot_email}")
        seen_email = True
    elif line.startswith("ZULIP_BOT_API_KEY="):
        updated.append(f"ZULIP_BOT_API_KEY={bot_key}")
        seen_key = True
    else:
        updated.append(line)
if not seen_email:
    updated.append(f"ZULIP_BOT_EMAIL={bot_email}")
if not seen_key:
    updated.append(f"ZULIP_BOT_API_KEY={bot_key}")
env_path.write_text("\n".join(updated) + "\n")
PYEOF

echo "[agora] Updated ${ENV_FILE} with ZULIP_BOT_EMAIL and ZULIP_BOT_API_KEY."
if [[ -n "${GEN_PW}" ]]; then
  echo "[agora] Admin account created: ${AGORA_ADMIN_EMAIL}"
  echo "[agora] Generated admin password (save in 1Password): ${GEN_PW}"
fi

echo "[agora] Restarting Agora Gateway..."
# Unset variables sourced earlier so docker compose reads the freshly updated .env
unset ZULIP_BOT_EMAIL ZULIP_BOT_API_KEY
docker compose -f "${ROOT_DIR}/compose.yaml" up -d --force-recreate gateway
echo "[agora] Bootstrap complete!"
