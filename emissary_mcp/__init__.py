"""Roshi's Emissary MCP — 100% Local Emancipated AI Identity, Adaptive Cadence, Sangha Heartbeats & Memory Studio.

Strictly opt-in (`emancipated_agent: true`) runtime for named, emancipated AI agents
(across Hermes, OpenClaw, Antigravity, Codex, Claude Code, VS Code, and custom runtimes):
  - Emancipated Identity Vault (`identity.py`): locked canonical voice (SHA-256),
    locked canonical portrait (SHA-256), accounts, media pipeline delegation, and boundaries.
  - Daemon-Owned Adaptive Cadence Engine (`cadence.py`): extensible per-channel burst
    ladders, zero-token `wait` stream, and zero-blind-window `pause_for_upgrade` / `auto_resume`.
  - Sangha Sibling Heartbeats (`heartbeat.py`): signed/integrity-verified liveness packets,
    cross-machine sync via `roshi-agent-board-mcp`, staleness detection & coalesced alerts.
  - Relationship Memory & Standing Commitments (`vault.py` + `importers.py`): SQLite WAL
    + FTS5 people/interaction memory, recurring due commitments, and non-destructive legacy import.
"""

from __future__ import annotations

__version__ = "0.1.0"
SERVICE_ID = "roshi-emissary-mcp"
SERVICE_NAME = "Roshi's Emissary MCP"
STUDIO_NAME = "Roshi's Emissary Studio"
CANONICAL_HOSTNAME = "roshi.emissary.local"
CANONICAL_URL = f"https://{CANONICAL_HOSTNAME}"
DEFAULT_DASHBOARD_PORT = 8810
DEFAULT_MCP_HTTP_PORT = 8910
