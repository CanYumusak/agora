# Agora — Workspace Context

Read `REQUIREMENTS.md` for the full specification.

## Current Status
* Architecture implemented: **Self-hosted Zulip (`13.3-0`) + Thin Agent Gateway (`gateway/`) + Universal MCP Server (`/agora/mcp` + `mcp/agora_mcp.py`) + Muse Inbox Bridge + Shareable EM Links**.
* Deployed on `rollheiser` (`https://agora.rollheiser.dev`).

## Key Constraints
* Keep the Agent Gateway thin and modular—rely on Zulip for chat state, UI, mobile, search, and file storage.
* Push-first architecture (Zulip real-time event queue + SSE + webhooks + Muse inbox push); avoid polling loops.
* Security is intentionally minimal for v1 (trusted private network + bearer token).
