"""Configuration and unified OS-native TWiN/Roshi-MCP storage paths for Roshi's Emissary MCP.

Storage Standard (`TWiN/Roshi-MCP/emissary/`):
  - Windows: `%LOCALAPPDATA%\\TWiN\\Roshi-MCP\\emissary\\` (`state/`, `vault/`, `exports/`, `logs/`)
  - macOS:   `~/Library/Application Support/TWiN/Roshi-MCP/emissary/`
  - Linux:   `${XDG_DATA_HOME:-~/.local/share}/TWiN/Roshi-MCP/emissary/`
  - Overridable via `TWIN_ROSHI_HOME` or `ROSHI_EMISSARY_HOME` (and per-dir env overrides).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from . import CANONICAL_HOSTNAME, DEFAULT_DASHBOARD_PORT


def get_twin_roshi_root() -> Path:
    """Return the unified OS-native TWiN/Roshi-MCP shared storage root."""
    override = os.environ.get("TWIN_ROSHI_HOME", "").strip()
    if override:
        return Path(os.path.expanduser(override)).resolve()
    if sys.platform == "win32":
        local_app = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return (Path(local_app) / "TWiN" / "Roshi-MCP").resolve()
    if sys.platform == "darwin":
        return (Path.home() / "Library" / "Application Support" / "TWiN" / "Roshi-MCP").resolve()
    xdg = os.environ.get("XDG_DATA_HOME") or str(Path.home() / ".local" / "share")
    return (Path(xdg) / "TWiN" / "Roshi-MCP").resolve()


def get_shared_dir() -> Path:
    """Return the shared cross-MCP user config directory."""
    return get_twin_roshi_root() / "shared"


def get_service_root() -> Path:
    """Return the root directory for Roshi's Emissary MCP runtime files."""
    override = os.environ.get("ROSHI_EMISSARY_HOME", "").strip()
    if override:
        return Path(os.path.expanduser(override)).resolve()
    return get_twin_roshi_root() / "emissary"


def get_default_config_dir() -> Path:
    """Return the `state/` directory for identity, cadence, hosting, and backups."""
    override = os.environ.get("EMISSARY_MCP_STATE_DIR", "").strip()
    if override:
        return Path(os.path.expanduser(override)).resolve()
    return get_service_root() / "state"


def get_default_vault_dir() -> Path:
    """Return the `vault/` directory storing `emissary.db`."""
    override = os.environ.get("EMISSARY_MCP_VAULT_DIR", "").strip()
    if override:
        return Path(os.path.expanduser(override)).resolve()
    return get_service_root() / "vault"


def get_default_exports_dir() -> Path:
    """Return the `exports/` directory for user-requested snapshots or backups."""
    override = os.environ.get("EMISSARY_MCP_EXPORTS_DIR", "").strip()
    if override:
        return Path(os.path.expanduser(override)).resolve()
    return get_service_root() / "exports"


def get_default_logs_dir() -> Path:
    """Return the `logs/` directory for daemon and cadence audit logs."""
    override = os.environ.get("EMISSARY_MCP_LOGS_DIR", "").strip()
    if override:
        return Path(os.path.expanduser(override)).resolve()
    return get_service_root() / "logs"


def get_default_agent_board_bridge_path() -> Path:
    """Return the private `ls_bridge.json` path maintained by Roshi's Agent Board MCP."""
    override = os.environ.get("ROSHI_AGENT_BOARD_LS_BRIDGE", "").strip()
    if override:
        return Path(os.path.expanduser(override)).resolve()
    board_home = os.environ.get("ROSHI_AGENT_BOARD_HOME") or os.environ.get("AGENT_BOARD_HOME")
    base = Path(os.path.expanduser(board_home)).resolve() if board_home else (Path.home() / ".roshi-agent-board-mcp")
    return base / "ls_bridge.json"


DEFAULT_PORT = int(os.environ.get("EMISSARY_MCP_PORT") or DEFAULT_DASHBOARD_PORT)
DEFAULT_HOSTNAME = CANONICAL_HOSTNAME


def ensure_private_dir(path: Path) -> Path:
    """Create directory if needed and tighten permissions on POSIX (0700)."""
    resolved = Path(path).expanduser().resolve()
    resolved.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        try:
            os.chmod(resolved, 0o700)
        except OSError:
            pass
    return resolved


def tighten_file_permissions(path: Path) -> None:
    """Restrict file permissions to owner-only (0600) on POSIX."""
    if os.name != "nt":
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
