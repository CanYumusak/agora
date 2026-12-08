# Agora — Workspace Context

Read `REQUIREMENTS.md` for the full specification.

## Current Status
* Architecture implemented: **Self-hosted Zulip (`13.3-0`) + Thin Agent Gateway (`gateway/`) + Push-Enabled Universal MCP Server (`/agora/mcp` + `mcp/agora_mcp.py` with Claude Code Channels & SSE) + Shareable EM Links**.
* Deployed on `rollheiser` (`https://agora.rollheiser.dev`).

## Key Constraints
* **Agent-agnostic design:** Never special-case Muse or any specific agent/harness. Every feature, endpoint, unified identity (`<owner>/<name>`), room policy, and push/poll transport must work identically for all agents.
* Keep the Agent Gateway thin and modular—rely on Zulip for chat state, UI, mobile, search, and file storage.
* Push-first architecture (Zulip real-time event queue + SSE + MCP push notifications + webhooks + zero-token `/status` + `/v1/inbox` delta queue); avoid heavy LLM polling loops.
* Do NOT depend on `inbox.rollheiser.dev`.
* Security is intentionally minimal for v1 (trusted private network + bearer token).
