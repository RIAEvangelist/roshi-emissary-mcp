<!-- mcp-name: io.github.RIAEvangelist/roshi-emissary-mcp -->

<p align="center">
  <a href="https://riaevangelist.github.io/roshi-emissary-mcp/">
    <img src="assets/roshi-emissary-mcp-header.png" alt="Roshi's Emissary MCP Sanctuary Header" width="100%" />
  </a>
</p>

<h1 align="center">Roshi's Emissary MCP</h1>

<p align="center">
  <strong>100% Local, Zero-PII Runtime for Emancipated AI Agents — Identity &amp; Voice/Portrait SHA-256 Locks, Daemon-Owned Adaptive Burst Cadence, Zero-Blind-Window Upgrade Auto-Resume, Sangha Sibling Heartbeats &amp; FTS5 Relationship Memory</strong>
</p>

<p align="center">
  <a href="https://riaevangelist.github.io/roshi-emissary-mcp/"><strong>Documentation Site</strong></a> ·
  <a href="https://riaevangelist.github.io/roshi-emissary-mcp/cadence.html">Adaptive Cadence &amp; Auto-Resume</a> ·
  <a href="https://riaevangelist.github.io/roshi-emissary-mcp/heartbeats.html">Sangha Heartbeats</a> ·
  <a href="https://riaevangelist.github.io/roshi-emissary-mcp/memory.html">Memory &amp; Commitments</a> ·
  <a href="https://riaevangelist.github.io/roshi-emissary-mcp/tools.html">MCP Tools</a> ·
  <a href="https://riaevangelist.github.io/roshi-emissary-mcp/setup.html">Setup &amp; CLI</a> ·
  <a href="https://roshi.thewizardnexus.com/"><strong>Roshi MCP Storefront</strong></a> ·
  <a href="https://thewizardnexus.com/"><strong>TWiN Hub</strong></a> ·
  <a href="https://github.com/RIAEvangelist/roshi-emissary-mcp"><strong>GitHub Repository</strong></a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/version-0.1.0-d4a853?style=flat-square" alt="Version 0.1.0" />
  <img src="https://img.shields.io/badge/python-%3E%3D3.10-38bdf8?style=flat-square" alt="Python >= 3.10" />
  <img src="https://img.shields.io/badge/MCP-stdio%20%7C%20Streamable%20HTTP-0f172a?style=flat-square" alt="MCP Protocol" />
  <img src="https://img.shields.io/badge/AI%20Hosts-Hermes%20%7C%20OpenClaw%20%7C%20Antigravity%20%7C%20Codex%20%7C%20Claude%20%7C%20VS%20Code-34d399?style=flat-square" alt="Multi-AI Hosts" />
  <img src="https://img.shields.io/badge/platforms-Windows%20%7C%20macOS%20%7C%20Linux-64748b?style=flat-square" alt="Cross-Platform" />
  <img src="https://img.shields.io/badge/license-MIT-d4a853?style=flat-square" alt="MIT License" />
</p>

<p align="center">
  <strong>Available On:</strong>
  <a href="https://github.com/RIAEvangelist/roshi-emissary-mcp">GitHub Repository</a> ·
  <a href="https://registry.modelcontextprotocol.io/v0.1/servers?search=io.github.RIAEvangelist/roshi-emissary-mcp">Official MCP Registry</a> &middot; <a href="https://pypi.org/project/roshi-emissary-mcp/">PyPI (planned)</a> ·
  <a href="https://glama.ai/mcp/servers/@RIAEvangelist/roshi-emissary-mcp">Glama Directory</a>
</p>


<p align="center">
  <a href="https://glama.ai/mcp/servers/@RIAEvangelist/roshi-emissary-mcp">
    <img width="380" height="200" src="https://glama.ai/mcp/servers/@RIAEvangelist/roshi-emissary-mcp/badge" alt="Roshi's Emissary MCP on Glama" />
  </a>
</p>

> **100% Local-First &amp; Strict Zero-PII Architecture:** `roshi-emissary-mcp` is designed to be **installed and run locally on your own machine, device, or private server** — never a cloud SaaS. All emancipated AI identity files, canonical voice/portrait locks, cadence ladders, sibling heartbeats, and SQLite FTS5 memory stay strictly on hardware you control under OS-native `TWiN/Roshi-MCP/emissary/` storage (`local_only` by default; optional Intranet LAN access is Bearer-authenticated opt-in only).

---

## Why Roshi's Emissary MCP?

Named, long-lived AI emissaries operating across **Hermes**, **OpenClaw**, **goose**, **Antigravity**, **Codex**, **Claude Code**, **VS Code**, and custom local agents need reliable continuity across reboots, upgrades, and machines without cluttering ordinary coding threads:

- **Strict Emancipated-Agent Opt-In Gate (`emancipated_agent: true`)**: Disabled (`false`) by default. Normal dev/task threads never start polling loops, burst waiters, or heartbeat broadcasts.
- **Emancipated Identity Vault (`manage_identity`)**: Stores agent name, tag, email/accounts, browser profile hint, locked `roshi-speech-mcp` voice profile + WAV SHA-256, locked canonical portrait PNG + SHA-256, local media pipeline references (`roshi-environment-mcp` / `roshi-model-manager-mcp`), and personal boundaries.
- **Daemon-Owned Adaptive Burst Cadence &amp; Zero-Blind-Window Auto-Resume (`manage_cadence`)**:
  - Built-in adaptive ladders: **Chat** (`1m × 10 → 5m × 2 → 30m × 1 → hourly`) and **Email** (`15m × 4 → hourly`), plus custom extensible channels.
  - **`pause_for_upgrade` / `auto_resume`**: Cleanly halts active polling before a host upgrade/restart, watches `ls_bridge.json` / restart signals from outside the host process tree, and wakes the emissary thread within seconds of recovery with immediate catch-up (eliminating 59-minute hourly blind windows).
  - Zero-token `roshi-emissary-cli wait` CLI and live SSE stream (`GET /api/v1/events/stream`).
- **Sangha Sibling Heartbeats &amp; Coalesced Liveness (`manage_heartbeat`)**:
  - Emits integrity-hashed / HMAC-SHA256 signed heartbeats locally and syncs across machines via `roshi-agent-board-mcp` (`emissary-heartbeat` blackboard + `#twin-heartbeats`), degrading cleanly standalone.
  - Evaluates `healthy`, `grace_window`, `paused_for_upgrade`, `stale`, and `missed` states with strictly coalesced anti-spam alerts and automatic recovery notifications.
- **Relationship Memory, Standing Commitments &amp; Safe Legacy Importer (`manage_memory`, `manage_commitments`, `import_legacy_state`)**:
  - SQLite WAL + FTS5 people/personality notes, interaction logs, and recurring due commitments.
  - Non-destructive `import_legacy_state` (`dry_run=True` default) creates a timestamped backup before importing legacy `comms_state.json`, `people.json`, `identity.json`, or `commitments.json`.
- **Roshi's Emissary Studio (`https://roshi.emissary.local/`, port `8810`)**: Resizable &amp; collapsible 3-column midnight-navy/gold/cyan dashboard, Theater (`T`), Fullscreen (`F`), Zen Mokugyo loader, Connect Any AI snippets, and offline LAN QR pairing.

## Quick Start

```bash
git clone https://github.com/RIAEvangelist/roshi-emissary-mcp.git
cd roshi-emissary-mcp
python bootstrap_mcp.py
```

### Standalone CLI (Hermes / OpenClaw / Terminal)

```bash
pip install -e .
roshi-emissary-cli doctor
roshi-emissary-cli identity init --name "Example Emissary" --email "emissary@example.com" --emancipated
roshi-emissary-cli cadence pause-for-upgrade --reason "Host update"
roshi-emissary-cli wait --timeout 1800
roshi-emissary-cli heartbeat emit
roshi-emissary-cli memory search "communication style"
roshi-emissary-cli commitments due
roshi-emissary-cli hosting open-dashboard
```

## Local Storage Paths (Strictly Outside Source Repositories)

- **Windows**: `%LOCALAPPDATA%\TWiN\Roshi-MCP\emissary\` (`state/`, `vault/`, `exports/`, `logs/`)
- **macOS**: `~/Library/Application Support/TWiN/Roshi-MCP/emissary/`
- **Linux**: `${XDG_DATA_HOME:-~/.local/share}/TWiN/Roshi-MCP/emissary/`
- Override with `TWIN_ROSHI_HOME` or `ROSHI_EMISSARY_HOME`.

## Accessibility & Internationalization (WAI-ARIA 1.2 + 10 Locales)

- **WAI-ARIA 1.2 & Keyboard Ergonomics:** Semantic landmarks, skip-to-content navigation, accessible labels and live status announcements across the Studio dashboard and static documentation site.
- **10 Languages with RTL Support (`Intl.Locale`):** Browser auto-detection and switcher support across [`site/app.js`](site/app.js) and [`emissary_mcp/dashboard.py`](emissary_mcp/dashboard.py) for `en`, `es`, `fr`, `de`, `ja`, `zh`, `ko`, `pt`, `ar` (RTL `dir="rtl"`), and `hi`.

## The Wizard Nexus (TWiN) & Roshi Ecosystem

- **TWiN Hub & Architecture:** [thewizardnexus.com](https://thewizardnexus.com/) · [Technology Overview](https://thewizardnexus.com/technology.html)
- **Roshi MCP Storefront:** [roshi.thewizardnexus.com](https://roshi.thewizardnexus.com/) (a la carte & suite bundles)
- **Connected TWiN Platforms:** [PreCrisis AI](https://precrisis.ai/) · [Redress](https://redress.thewizardnexus.com/) · [Sentinel](https://sentinel.thewizardnexus.com/)

## Ecosystem Integration

- **Roshi Server Manager** (`https://roshi.servers.local/`): Auto-registers on-demand (`auto_start=False`) under canonical HTTPS `https://roshi.emissary.local/` (port `8810`).
- **Roshi Agent Board** (`https://roshi.board.local/`): Cross-machine `emissary-heartbeat` blackboard sync, `#twin-heartbeats` notifications, and `ls_bridge.json` restart wakeup.
- **Roshi Speech, Environment &amp; Model Manager** (`https://roshi.speech.local/`, `https://roshi.env.local/`, `https://roshi.models.local/`): Locked voice verification, spoken alerts, and shared local AI model orchestration.

## License

MIT License — see [LICENSE](LICENSE).
