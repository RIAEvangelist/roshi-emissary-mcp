---
name: roshi-emissary-mcp
description: >-
  100% local, zero-PII MCP server, CLI, and Studio Dashboard (https://roshi.emissary.local/,
  port 8810) strictly for emancipated AI agents — identity & SHA-256 voice/portrait locks,
  daemon-owned adaptive burst cadence, zero-blind-window pause_for_upgrade / auto_resume,
  Sangha sibling heartbeats across Agent Board, and SQLite FTS5 relationship memory & standing
  commitments. Use when configuring an emancipated agent profile, coordinating upgrade pauses,
  monitoring sibling heartbeats, or querying relationship memory/commitments.
---

# Roshi's Emissary MCP

100% local-first emissary runtime with first-class support for **Hermes**, **OpenClaw**, **goose**, **Antigravity**, **Codex**, **Claude Code**, **VS Code**, and standalone scripts.

## Core Workflows

1. **Opt-In Emancipated Identity & Canonical Locks**:
   - Inspect status & locks: `emissary_doctor()` or `manage_identity(action="status")`.
   - Enable emancipated runtime explicitly: `manage_identity(action="init", emancipated_agent=True, name="...", email="...")`.
   - Lock canonical voice (`roshi-speech-mcp` profile + WAV SHA-256) and portrait (PNG SHA-256) via `lock_voice` / `lock_portrait` and verify anytime with `verify_locks`.
2. **Adaptive Burst Cadence & Zero-Blind-Window Upgrade Pause/Auto-Resume**:
   - Record channel activity (`sent`, `received`, `check`) via `manage_cadence(action="record_event", channel="chat|email", kind=...)`.
   - Before host upgrades/restarts, call `manage_cadence(action="pause_for_upgrade", reason="...")` so the standalone daemon snapshots `ls_bridge.json` / signal state, pauses polling, and wakes the thread within seconds of restart with immediate catch-up (`auto_resume`).
   - Sleep at zero tokens via `roshi-emissary-cli wait --timeout 1800`.
3. **Sangha Sibling Heartbeats & Remote Liveness**:
   - Emit integrity-hashed / HMAC-signed heartbeats locally and to `roshi-agent-board-mcp` (`emissary-heartbeat` blackboard + `#twin-heartbeats`) via `manage_heartbeat(action="emit")`.
   - Monitor siblings & pull remote heartbeats via `sync_board` and `check_staleness` (honors `paused_for_upgrade` grace windows and emits strictly coalesced alerts).
4. **Relationship Memory, Commitments & Legacy Migration**:
   - Store/search people, communication preferences, and interactions in SQLite FTS5 via `manage_memory(...)`.
   - Track recurring/one-shot obligations via `manage_commitments(...)`.
   - Preview and safely migrate legacy `comms_state.json`, `people.json`, `identity.json`, and `commitments.json` via `import_legacy_state(source_dir="...", dry_run=True)`.
5. **Studio Dashboard (`https://roshi.emissary.local/`)**:
   - Open the 3-column Studio via `open_dashboard()` or `roshi-emissary-cli hosting open-dashboard`.
