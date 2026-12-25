"""Roshi's Emissary Studio Dashboard (`https://roshi.emissary.local/`, port 8810).

Features:
  - Resizable & independently collapsible 3-column Studio layout (left nav + center + right pulse/inspector)
  - Theater Mode (`T`) & Immersive Fullscreen Mode (`F`) with `fullscreenchange` cleanup
  - Animated Zen Mokugyo & Mallet loader (`/assets/mokugyo.png` + `/assets/mokugyo-mallet.png`)
  - Live Sangha Sibling Heartbeat Matrix (healthy / grace / paused_for_upgrade / stale / missed + ack)
  - Adaptive Burst Cadence Visualizer + One-Click Pause for Upgrade / Resume + SSE Stream
  - Emancipated Identity Vault & Voice/Portrait SHA-256 Lock Verification
  - People Memory & Recurring Standing Commitments (FTS5 search + Legacy Importer)
  - Connect Any AI (Hermes, OpenClaw, goose, Antigravity, Codex, Claude Code, VS Code, CLI, HTTP+SSE)
  - Local-Only default + Opt-In Intranet (LAN) offline QR pairing via `lan_share.py`
  - Daemon background loop watching `ls_bridge.json` / signal files to auto-resume within seconds of restart
"""

from __future__ import annotations

import datetime as dt
import json
import mimetypes
import queue
import socket
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from . import CANONICAL_HOSTNAME, CANONICAL_URL, DEFAULT_DASHBOARD_PORT, SERVICE_ID, SERVICE_NAME, STUDIO_NAME, __version__
from .cadence import CadenceEngine, GLOBAL_EVENT_BUS
from .desktop_app import (
    SERVICE_WORKER_JS,
    build_web_manifest,
    get_app_install_status,
    mark_app_install_state,
    open_dashboard_window,
)
from .heartbeat import HeartbeatManager
from .hosting import (
    disable_intranet,
    enable_intranet,
    get_hosting_status,
    is_loopback_request,
    load_hosting_config,
    rotate_token,
    verify_bearer_token,
)
from .identity import EmancipatedGateError, IdentityStore
from .importers import import_legacy_state
from .lan_share import bind_http_server_with_fallback, enforce_handler_http_security, wrap_handler_with_lan_share
from .roshi_ecosystem import get_ecosystem_status, register_with_server_manager
from .vault import EmissaryVault

ASSETS_DIR = Path(__file__).resolve().parent.parent / "assets"


def build_client_integrations(repo_or_plugin_dir: Path | None = None) -> dict[str, Any]:
    """Return copy-paste configuration snippets across Hermes, OpenClaw, Antigravity, Codex, Claude Code, VS Code, CLI, and HTTP+SSE."""
    root = str((repo_or_plugin_dir or Path(__file__).resolve().parent.parent).resolve())
    boot = str((Path(root) / "bootstrap_mcp.py").resolve())
    return {
        "canonical_url": f"{CANONICAL_URL}/",
        "stdio": {
            "command": "python",
            "args": [boot],
        },
        "hermes_openclaw": {
            "label": "Hermes / OpenClaw / goose",
            "cli_examples": [
                "roshi-emissary-cli doctor",
                "roshi-emissary-cli identity init --name \"<AgentName>\" --email \"<agent@example.com>\" --emancipated",
                "roshi-emissary-cli cadence pause-for-upgrade --reason \"Host upgrade\"",
                "roshi-emissary-cli wait --timeout 1800",
                "roshi-emissary-cli heartbeat emit",
            ],
            "mcp_json": {
                "mcpServers": {
                    SERVICE_ID: {
                        "command": "python",
                        "args": [boot],
                    }
                }
            },
        },
        "antigravity": {
            "label": "Antigravity Plugin",
            "plugin_dir": "~/.gemini/config/plugins/roshi-emissary-mcp",
            "mcp_config": {
                "mcpServers": {
                    SERVICE_ID: {
                        "command": "python",
                        "args": ["${PLUGIN_DIR}/bootstrap_mcp.py"],
                    }
                }
            },
        },
        "codex": {
            "label": "OpenAI Codex CLI (~/.codex/config.toml)",
            "toml": f'[mcp_servers.roshi_emissary]\ncommand = "python"\nargs = ["{boot.replace(chr(92), "/")}"]\n',
        },
        "claude_code": {
            "label": "Claude Code",
            "command": f'claude mcp add {SERVICE_ID} -- python "{boot}"',
        },
        "vscode": {
            "label": "VS Code / GitHub Copilot (.vscode/mcp.json)",
            "json": {
                "servers": {
                    SERVICE_ID: {
                        "type": "stdio",
                        "command": "python",
                        "args": [boot],
                    }
                }
            },
        },
        "http_sse": {
            "label": "HTTP + SSE API (Any Script / Local AI)",
            "base_url": f"{CANONICAL_URL}/api/v1",
            "sse_stream": f"{CANONICAL_URL}/api/v1/events/stream",
            "examples": [
                f"curl -s {CANONICAL_URL}/api/v1/overview",
                f"curl -s {CANONICAL_URL}/api/v1/heartbeats",
                f"curl -N {CANONICAL_URL}/api/v1/events/stream",
            ],
        },
    }


DASHBOARD_HTML = r"""<!doctype html>
<html lang="en" dir="ltr">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <meta name="theme-color" content="#08101c" />
  <link rel="manifest" href="/manifest.webmanifest" />
  <link rel="icon" type="image/png" href="/assets/logo.png" />
  <title>Roshi's Emissary Studio</title>
  <script>
    (function () {
      var sup = ['en', 'es', 'fr', 'de', 'ja', 'zh', 'ko', 'pt', 'ar', 'hi'];
      function norm(v) {
        if (!v) return '';
        try {
          if (typeof Intl !== 'undefined' && typeof Intl.Locale === 'function') {
            var b = String(new Intl.Locale(String(v).trim()).language || '').toLowerCase();
            if (sup.indexOf(b) !== -1) return b;
          }
        } catch (_e) {}
        var s = String(v).trim().toLowerCase().split(/[-_]/)[0];
        return sup.indexOf(s) !== -1 ? s : '';
      }
      var q = '';
      try { q = norm(new URLSearchParams(location.search || '').get('lang')); } catch (_e) {}
      var saved = '';
      try { saved = norm(localStorage.getItem('roshi_emissary_lang')); } catch (_e) {}
      var navList = Array.isArray(navigator.languages) && navigator.languages.length
        ? navigator.languages
        : [navigator.language || 'en'];
      var det = 'en';
      for (var i = 0; i < navList.length; i++) {
        var n = norm(navList[i]);
        if (n) { det = n; break; }
      }
      var code = q || saved || det;
      document.documentElement.lang = code;
      document.documentElement.dir = code === 'ar' ? 'rtl' : 'ltr';
    })();
  </script>
  <style>
    :root {
      --bg: #08101c;
      --bg-panel: #0d1729;
      --bg-card: #122038;
      --bg-hover: #182a47;
      --border: rgba(212, 168, 83, 0.24);
      --border-soft: rgba(148, 163, 184, 0.16);
      --gold: #d4a853;
      --gold-bright: #f2cc7c;
      --cyan: #38bdf8;
      --emerald: #34d399;
      --rose: #fb7185;
      --amber: #f59e0b;
      --text: #e2e8f0;
      --muted: #94a3b8;
      --left-w: 256px;
      --right-w: 336px;
    }
    * { box-sizing: border-box; }
    html, body {
      margin: 0; padding: 0; height: 100vh; overflow-y: hidden; overflow-x: clip; max-width: 100%;
      background: var(--bg); color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, sans-serif;
      font-size: 13.5px;
    }
    .sr-only {
      position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px;
      overflow: hidden; clip-path: inset(50%); white-space: nowrap; border: 0;
    }
    .skip-link {
      position: fixed; inset-block-start: -120px; inset-inline-start: 14px; z-index: 9999;
      padding: 7px 13px; border-radius: 9px; background: #060c16; color: var(--gold-bright);
      border: 2px solid var(--cyan); font-weight: 700; font-size: 13px; text-decoration: none;
      box-shadow: 0 12px 28px rgba(0, 0, 0, 0.72);
    }
    .skip-link:focus, .skip-link:focus-visible { inset-block-start: 12px; outline: 2px solid var(--gold-bright); outline-offset: 2px; }
    a:focus-visible, button:focus-visible, select:focus-visible, input:focus-visible, textarea:focus-visible, [tabindex]:focus-visible {
      outline: 2px solid var(--cyan); outline-offset: 2px;
    }
    .lang-sel {
      width: auto !important; padding: 4px 7px !important; font-size: 11.5px !important;
      background: var(--bg-card); color: var(--text); border: 1px solid var(--border);
      border-radius: 7px; cursor: pointer;
    }
    body.is-resizing { user-select: none; cursor: col-resize; }
    body.theater .left-rail, body.theater .right-rail, body.theater .splitter { display: none !important; }
    .app-shell { display: flex; flex-direction: column; height: 100vh; }
    .topbar {
      height: 56px; flex: 0 0 56px;
      display: flex; align-items: center; justify-content: space-between; gap: 10px;
      padding: 0 14px; background: #060c16; border-bottom: 1px solid var(--border);
    }
    .brand { display: flex; align-items: center; gap: 10px; min-width: 0; }
    .brand img { width: 32px; height: 32px; object-fit: contain; }
    .brand-title { font-weight: 700; color: var(--gold-bright); white-space: nowrap; }
    .brand-sub { font-size: 11px; color: var(--muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .top-actions { display: flex; align-items: center; gap: 6px; flex-wrap: nowrap; overflow-x: auto; }
    .btn {
      background: var(--bg-card); color: var(--text); border: 1px solid var(--border-soft);
      border-radius: 7px; padding: 6px 10px; cursor: pointer; font-size: 12px; font-weight: 600;
      transition: all 0.14s ease; white-space: nowrap;
    }
    .btn:hover { background: var(--bg-hover); border-color: var(--gold); }
    .btn-gold { background: linear-gradient(135deg, #c6963d, #e5be6a); color: #08101c; border-color: #f2cc7c; }
    .btn-gold:hover { filter: brightness(1.06); }
    .btn-cyan { border-color: rgba(56, 189, 248, 0.5); color: var(--cyan); }
    .btn-danger { border-color: rgba(251, 113, 133, 0.5); color: var(--rose); }
    .btn-emerald { border-color: rgba(52, 211, 153, 0.5); color: var(--emerald); }
    .pill {
      display: inline-flex; align-items: center; gap: 5px;
      font-size: 11px; font-weight: 700; padding: 3px 8px; border-radius: 999px;
      border: 1px solid var(--border-soft); background: var(--bg-panel); color: var(--muted); white-space: nowrap;
    }
    .pill.ok { color: var(--emerald); border-color: rgba(52, 211, 153, 0.4); }
    .pill.cyan { color: var(--cyan); border-color: rgba(56, 189, 248, 0.45); }
    .pill.warn { color: var(--amber); border-color: rgba(245, 158, 11, 0.45); }
    .pill.high { color: var(--rose); border-color: rgba(251, 113, 133, 0.5); }

    .studio-grid { flex: 1; min-height: 0; display: flex; overflow: hidden; }
    .left-rail {
      width: var(--left-w); min-width: 180px; max-width: 400px; flex: 0 0 auto;
      background: var(--bg-panel); border-right: 1px solid var(--border-soft);
      display: flex; flex-direction: column; overflow-y: auto; padding: 10px;
    }
    .left-rail.collapsed { display: none; }
    .right-rail {
      width: var(--right-w); min-width: 240px; max-width: 520px; flex: 0 0 auto;
      background: var(--bg-panel); border-left: 1px solid var(--border-soft);
      display: flex; flex-direction: column; overflow-y: auto; padding: 12px; gap: 12px;
    }
    .right-rail.collapsed { display: none; }
    .splitter {
      width: 6px; flex: 0 0 6px; cursor: col-resize; background: transparent;
      transition: background 0.15s;
    }
    .splitter:hover, .splitter.dragging { background: rgba(212, 168, 83, 0.48); }
    .splitter.hidden { display: none; }
    .main-pane {
      flex: 1; min-width: 0; display: flex; flex-direction: column; overflow: hidden;
      background: radial-gradient(circle at top right, rgba(56, 189, 248, 0.06), transparent 46%), var(--bg);
    }
    .pane-scroll { flex: 1; overflow-y: auto; padding: 16px 18px; }

    .nav-group { font-size: 10.5px; text-transform: uppercase; letter-spacing: 0.9px; color: var(--muted); margin: 12px 6px 6px; }
    .nav-item {
      width: 100%; background: transparent; text-align: start; font: inherit;
      display: flex; align-items: center; justify-content: space-between;
      padding: 8px 10px; border-radius: 8px; cursor: pointer; color: var(--text);
      border: 1px solid transparent; margin-bottom: 3px; font-weight: 500;
    }
    .nav-item:hover { background: var(--bg-card); }
    .nav-item.active { background: rgba(212, 168, 83, 0.14); border-color: var(--border); color: var(--gold-bright); }
    .nav-count { font-size: 11px; color: var(--muted); background: rgba(15, 23, 42, 0.78); padding: 1px 7px; border-radius: 999px; }

    .card {
      background: var(--bg-card); border: 1px solid var(--border-soft);
      border-radius: 10px; padding: 13px 14px; margin-bottom: 12px;
    }
    .card h3 { margin: 0 0 8px 0; font-size: 14px; color: var(--gold-bright); }
    .card-row { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
    .stats-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(135px, 1fr)); gap: 10px; margin-bottom: 14px; }
    .stat-box { background: var(--bg-card); border: 1px solid var(--border-soft); border-radius: 10px; padding: 11px 12px; }
    .stat-val { font-size: 21px; font-weight: 800; color: var(--gold-bright); }
    .stat-lbl { font-size: 11px; color: var(--muted); margin-top: 2px; }

    .ladder-row { display: flex; flex-wrap: wrap; gap: 5px; margin-top: 8px; }
    .step-chip {
      font-size: 11px; padding: 3px 8px; border-radius: 6px; border: 1px solid var(--border-soft);
      background: #070e19; color: var(--muted); font-family: ui-monospace, Consolas, monospace;
    }
    .step-chip.active { border-color: var(--cyan); color: var(--cyan); background: rgba(56,189,248,0.12); font-weight: 700; }
    .step-chip.done { opacity: 0.45; }

    .msg-bubble {
      background: var(--bg-panel); border: 1px solid var(--border-soft); border-left: 3px solid var(--cyan);
      border-radius: 9px; padding: 10px 12px; margin-bottom: 9px;
    }
    .msg-meta { display: flex; justify-content: space-between; gap: 8px; flex-wrap: wrap; font-size: 11.5px; color: var(--muted); margin-bottom: 4px; }
    .mono { font-family: ui-monospace, SFMono-Regular, Consolas, monospace; font-size: 11.5px; }
    textarea, input[type="text"], input[type="number"], select {
      width: 100%; background: #070e19; color: var(--text); border: 1px solid var(--border-soft);
      border-radius: 8px; padding: 8px 10px; font-family: inherit; font-size: 13px;
    }
    textarea:focus, input:focus, select:focus { outline: none; border-color: var(--gold); }
    label { display: block; font-size: 11.5px; color: var(--muted); margin: 8px 0 4px; }
    pre {
      background: #060c16; border: 1px solid var(--border-soft); border-radius: 8px;
      padding: 10px; overflow-x: auto; font-size: 11.5px; color: #cbd5e1; white-space: pre-wrap;
    }
    .row { display: flex; gap: 8px; align-items: center; }
    .row > * { flex: 1; }

    /* Zen Mokugyo & Mallet Loader */
    .mokugyo-overlay {
      position: fixed; inset: 0; background: rgba(8, 16, 28, 0.78); backdrop-filter: blur(4px);
      display: none; align-items: center; justify-content: center; z-index: 9999; flex-direction: column; gap: 12px;
    }
    .mokugyo-overlay.show { display: flex; }
    .mokugyo-stage { position: relative; width: 140px; height: 116px; display: flex; align-items: center; justify-content: center; }
    .mokugyo-drum { width: 92px; height: 92px; object-fit: contain; filter: drop-shadow(0 0 18px rgba(212, 168, 83, 0.35)); animation: mokugyoPulse 1.1s ease-in-out infinite; }
    .mokugyo-mallet {
      position: absolute; width: 78px; right: 2px; top: 0; transform-origin: 85% 80%;
      animation: malletTap 1.1s ease-in-out infinite;
    }
    .mokugyo-ring {
      position: absolute; width: 90px; height: 90px; border-radius: 50%;
      border: 2px solid rgba(56, 189, 248, 0.55); animation: rippleOut 1.1s ease-out infinite;
    }
    @keyframes malletTap { 0%, 100% { transform: rotate(-18deg); } 45% { transform: rotate(8deg); } 55% { transform: rotate(2deg); } }
    @keyframes mokugyoPulse { 0%, 42%, 100% { transform: scale(1); } 48% { transform: scale(0.96, 0.94); } }
    @keyframes rippleOut { 0% { transform: scale(0.8); opacity: 0; } 48% { transform: scale(0.95); opacity: 0.85; } 100% { transform: scale(1.65); opacity: 0; } }

    .fullscreen-exit { position: fixed; top: 10px; right: 14px; z-index: 9500; display: none; }
    body.immersive .fullscreen-exit { display: inline-flex; }

    .modal-backdrop {
      position: fixed; inset: 0; background: rgba(4, 9, 18, 0.78);
      display: none; align-items: center; justify-content: center; z-index: 9000;
    }
    .modal-backdrop.show { display: flex; }
    .modal-box {
      width: 440px; max-width: 92vw; background: var(--bg-panel); border: 1px solid var(--gold);
      border-radius: 14px; padding: 20px; box-shadow: 0 24px 60px rgba(0,0,0,0.65);
    }
    @media (max-width: 900px) {
      html, body { height: auto; min-height: 100vh; overflow-y: auto; overflow-x: clip; }
      .app-shell { height: auto; min-height: 100vh; }
      .topbar { height: auto; flex-wrap: wrap; padding: 8px 10px; }
      .brand-sub { white-space: normal; }
      .top-actions { flex-wrap: wrap; overflow-x: visible; max-width: 100%; }
      .studio-grid { flex-direction: column; overflow: visible; }
      .left-rail, .right-rail {
        width: 100%; min-width: 0; max-width: 100%; overflow: visible;
        border-right: none; border-left: none; border-bottom: 1px solid var(--border-soft);
      }
      .splitter { display: none !important; }
      .main-pane, .pane-scroll { overflow: visible; padding: 12px 10px; }
      .row { flex-wrap: wrap; }
      .row > * { flex: 1 1 min(100%, 200px); }
    }
    @media (prefers-reduced-motion: reduce) {
      *, *::before, *::after { animation: none !important; transition: none !important; scroll-behavior: auto !important; }
    }
    @media (forced-colors: active) {
      .card, .btn, .pill, .skip-link, .modal-box { border: 1px solid CanvasText; }
    }
  </style>
</head>
<body>
<a class="skip-link" href="#main-content" data-roshi-i18n="skip_to_main">Skip to main content</a>
<div id="dashLangStatus" class="sr-only" aria-live="polite"></div>
<div class="app-shell">
  <header class="topbar">
    <div class="brand">
      <img src="/assets/logo.png" alt="Roshi Emissary Logo" />
      <div>
        <div class="brand-title" data-roshi-i18n="brand_title">Roshi's Emissary Studio</div>
        <div class="brand-sub" data-roshi-i18n="brand_sub">Emancipated Identity · Adaptive Cadence · Upgrade Auto-Resume · Sangha Heartbeats</div>
      </div>
    </div>
    <div class="top-actions">
      <span id="emancipatedBadge" class="pill warn">GATED OFF</span>
      <span id="pauseBadge" class="pill cyan">LIVE</span>
      <span id="hostingBadge" class="pill ok">LOCAL ONLY</span>
      <button type="button" class="btn" title="Toggle Left Nav Rail" aria-label="Toggle navigation rail" onclick="togglePanel('left')">◧</button>
      <button type="button" class="btn" title="Toggle Right Inspector Rail" aria-label="Toggle inspector rail" onclick="togglePanel('right')">◨</button>
      <button type="button" class="btn" title="Theater Mode (T)" data-roshi-i18n="btn_theater" onclick="toggleTheater()">Theater</button>
      <button type="button" class="btn" title="Fullscreen Mode (F)" data-roshi-i18n="btn_fullscreen" onclick="toggleFullscreen()">Fullscreen</button>
      <button type="button" class="btn cyan" id="installAppBtn" style="display:none;" onclick="openInstallModal()">Install App</button>
      <button type="button" class="btn btn-gold" data-roshi-i18n="btn_refresh" onclick="refreshAll()">↻ Refresh</button>
      <label class="sr-only" for="dashLangSelect" data-roshi-i18n="lang_label">Language</label>
      <select id="dashLangSelect" class="lang-sel" aria-label="Language">
        <option value="en">EN</option><option value="es">ES</option><option value="fr">FR</option><option value="de">DE</option><option value="ja">JA</option><option value="zh">ZH</option><option value="ko">KO</option><option value="pt">PT</option><option value="ar">AR</option><option value="hi">HI</option>
      </select>
    </div>
  </header>

  <button type="button" class="btn btn-gold fullscreen-exit" onclick="toggleFullscreen()">Exit Fullscreen (Esc)</button>

  <div class="studio-grid">
    <aside id="leftRail" class="left-rail" role="tablist" aria-orientation="vertical" aria-label="Emissary Studio sections">
      <div class="nav-group">Sangha &amp; Cadence</div>
      <button type="button" id="tabBtn-heartbeats" class="nav-item active" role="tab" aria-selected="true" aria-controls="mainContent" tabindex="0" data-tab="heartbeats" onclick="switchTab('heartbeats')"><span data-roshi-i18n="tab_heartbeats">Sangha Heartbeats</span><span class="nav-count" id="cnt-siblings">0</span></button>
      <button type="button" id="tabBtn-cadence" class="nav-item" role="tab" aria-selected="false" aria-controls="mainContent" tabindex="-1" data-tab="cadence" onclick="switchTab('cadence')"><span data-roshi-i18n="tab_cadence">Cadence &amp; Upgrade</span><span class="nav-count" id="cnt-cadence">hourly</span></button>

      <div class="nav-group">Identity &amp; Memory</div>
      <button type="button" id="tabBtn-identity" class="nav-item" role="tab" aria-selected="false" aria-controls="mainContent" tabindex="-1" data-tab="identity" onclick="switchTab('identity')"><span data-roshi-i18n="tab_identity">Emancipated Identity</span><span class="nav-count" id="cnt-ident">off</span></button>
      <button type="button" id="tabBtn-memory" class="nav-item" role="tab" aria-selected="false" aria-controls="mainContent" tabindex="-1" data-tab="memory" onclick="switchTab('memory')"><span data-roshi-i18n="tab_memory">People Memory</span><span class="nav-count" id="cnt-people">0</span></button>
      <button type="button" id="tabBtn-commitments" class="nav-item" role="tab" aria-selected="false" aria-controls="mainContent" tabindex="-1" data-tab="commitments" onclick="switchTab('commitments')"><span data-roshi-i18n="tab_commitments">Commitments &amp; Import</span><span class="nav-count" id="cnt-commitments">0</span></button>

      <div class="nav-group">Ecosystem &amp; Sharing</div>
      <button type="button" id="tabBtn-connect" class="nav-item" role="tab" aria-selected="false" aria-controls="mainContent" tabindex="-1" data-tab="connect" onclick="switchTab('connect')"><span data-roshi-i18n="tab_connect">Connect Any AI</span><span class="nav-count">8</span></button>
      <button type="button" id="tabBtn-hosting" class="nav-item" role="tab" aria-selected="false" aria-controls="mainContent" tabindex="-1" data-tab="hosting" onclick="switchTab('hosting')"><span data-roshi-i18n="tab_hosting">Hosting &amp; LAN QR</span><span class="nav-count">QR</span></button>
    </aside>

    <div id="splitLeft" class="splitter" role="separator" aria-orientation="vertical" aria-label="Resize left navigation panel" tabindex="0" title="Drag to resize · Double-click to reset"></div>

    <main id="main-content" class="main-pane" tabindex="-1">
      <div id="mainContent" class="pane-scroll" role="tabpanel" aria-labelledby="tabBtn-heartbeats"></div>
    </main>

    <div id="splitRight" class="splitter" role="separator" aria-orientation="vertical" aria-label="Resize right inspector panel" tabindex="0" title="Drag to resize · Double-click to reset"></div>

    <aside id="rightRail" class="right-rail">
      <div class="card" style="margin:0;">
        <h3>Upgrade Shield &amp; Quick Pulse</h3>
        <div id="shieldSummary" class="mono" style="color:var(--muted); margin-bottom:10px;">Loading cadence &amp; gate state...</div>
        <div style="display:flex; gap:6px; flex-wrap:wrap;">
          <button class="btn btn-gold" style="flex:1;" onclick="pauseForUpgrade()">Pause for Upgrade</button>
          <button class="btn btn-emerald" style="flex:1;" onclick="resumeFromUpgrade()">Resume Now</button>
        </div>
        <div style="display:flex; gap:6px; margin-top:6px;">
          <button class="btn btn-cyan" style="flex:1;" onclick="emitHeartbeat()">Emit Heartbeat</button>
          <button class="btn" style="flex:1;" onclick="syncBoardHeartbeats()">Sync Board</button>
        </div>
      </div>

      <div class="card" style="margin:0;">
        <h3>Quick FTS5 Recall</h3>
        <div class="row">
          <input id="quickSearchInput" type="text" placeholder="Search people, tone, commitments..." />
          <button class="btn btn-cyan" style="flex:0 0 auto;" onclick="runQuickSearch()">Find</button>
        </div>
        <div id="quickSearchOut" style="margin-top:8px; max-height:180px; overflow-y:auto;"></div>
      </div>

      <div class="card" style="margin:0; flex:1; min-height:160px; display:flex; flex-direction:column;">
        <h3>Live SSE &amp; Cadence Log</h3>
        <div id="liveEventsFeed" style="flex:1; overflow-y:auto; font-size:12px;"></div>
      </div>
    </aside>
  </div>
</div>

<div id="mokugyoLoader" class="mokugyo-overlay">
  <div class="mokugyo-stage">
    <div class="mokugyo-ring"></div>
    <img class="mokugyo-drum" src="/assets/mokugyo.png" alt="Zen Mokugyo" />
    <img class="mokugyo-mallet" src="/assets/mokugyo-mallet.png" alt="Mallet" />
  </div>
  <div id="mokugyoText" style="color:var(--gold-bright); font-weight:600;">Harmonizing Emissary state...</div>
</div>

<div id="installModal" class="modal-backdrop" role="dialog" aria-modal="true" aria-labelledby="installModalTitle">
  <div class="modal-box">
    <h3 id="installModalTitle" style="margin-top:0; color:var(--gold-bright);">Install Roshi's Emissary as a Local Desktop App</h3>
    <p style="color:var(--muted); line-height:1.5;">
      Pin as a standalone desktop app on canonical HTTPS <strong>https://roshi.emissary.local/</strong>.
    </p>
    <div style="display:flex; gap:8px; justify-content:flex-end; margin-top:14px;">
      <button type="button" class="btn" onclick="dismissInstallModal()">Not now</button>
      <button type="button" class="btn btn-gold" onclick="confirmInstallApp()">Install App</button>
    </div>
  </div>
</div>

<script>
const STATE = { tab: 'heartbeats', overview: null, sseEvents: [] };
let deferredInstallPrompt = null;
let preTheaterCollapsed = { left: false, right: false };

function isCanonicalOrigin() {
  return window.location.protocol === 'https:' && window.location.hostname.toLowerCase() === 'roshi.emissary.local';
}
window.addEventListener('beforeinstallprompt', (e) => {
  if (!isCanonicalOrigin()) return;
  e.preventDefault();
  deferredInstallPrompt = e;
  document.getElementById('installAppBtn').style.display = 'inline-block';
});

function showLoader(msg) {
  document.getElementById('mokugyoText').textContent = msg || 'Working peacefully...';
  document.getElementById('mokugyoLoader').classList.add('show');
}
function hideLoader() { document.getElementById('mokugyoLoader').classList.remove('show'); }
function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
async function api(path, opts) {
  const res = await fetch(path, Object.assign({ headers: { 'Content-Type': 'application/json' } }, opts || {}));
  return await res.json();
}

/* Panel persistence, splitters, Theater (T) & Fullscreen (F) */
function restorePanels() {
  const lw = localStorage.getItem('em_left_w');
  const rw = localStorage.getItem('em_right_w');
  if (lw) document.documentElement.style.setProperty('--left-w', lw + 'px');
  if (rw) document.documentElement.style.setProperty('--right-w', rw + 'px');
  if (localStorage.getItem('em_left_collapsed') === '1') {
    document.getElementById('leftRail').classList.add('collapsed');
    document.getElementById('splitLeft').classList.add('hidden');
  }
  if (localStorage.getItem('em_right_collapsed') === '1') {
    document.getElementById('rightRail').classList.add('collapsed');
    document.getElementById('splitRight').classList.add('hidden');
  }
}
function togglePanel(side) {
  const rail = document.getElementById(side === 'left' ? 'leftRail' : 'rightRail');
  const split = document.getElementById(side === 'left' ? 'splitLeft' : 'splitRight');
  rail.classList.toggle('collapsed');
  const hidden = rail.classList.contains('collapsed');
  split.classList.toggle('hidden', hidden);
  localStorage.setItem(side === 'left' ? 'em_left_collapsed' : 'em_right_collapsed', hidden ? '1' : '0');
}
function toggleTheater() {
  const entering = !document.body.classList.contains('theater');
  if (entering) {
    preTheaterCollapsed = {
      left: document.getElementById('leftRail').classList.contains('collapsed'),
      right: document.getElementById('rightRail').classList.contains('collapsed')
    };
    document.body.classList.add('theater');
  } else {
    document.body.classList.remove('theater');
  }
}
function toggleFullscreen() {
  if (!document.fullscreenElement) {
    document.body.classList.add('theater', 'immersive');
    document.documentElement.requestFullscreen?.().catch(() => {});
  } else {
    document.exitFullscreen?.().catch(() => {});
  }
}
document.addEventListener('fullscreenchange', () => {
  if (!document.fullscreenElement) {
    document.body.classList.remove('theater', 'immersive');
  }
});
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && document.getElementById('installModal')?.classList.contains('show')) {
    e.preventDefault();
    dismissInstallModal();
    return;
  }
  if (['INPUT','TEXTAREA','SELECT'].includes(document.activeElement?.tagName)) return;
  if (e.key === 't' || e.key === 'T') toggleTheater();
  if (e.key === 'f' || e.key === 'F') toggleFullscreen();
});

function setupSplitter(id, side, defaultPx, minPx, maxPx) {
  const el = document.getElementById(id);
  el.addEventListener('dblclick', () => {
    document.documentElement.style.setProperty(side === 'left' ? '--left-w' : '--right-w', defaultPx + 'px');
    localStorage.setItem(side === 'left' ? 'em_left_w' : 'em_right_w', String(defaultPx));
  });
  el.addEventListener('keydown', (e) => {
    if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
    const varName = side === 'left' ? '--left-w' : '--right-w';
    const cur = parseInt(getComputedStyle(document.documentElement).getPropertyValue(varName)) || defaultPx;
    const delta = (e.key === 'ArrowRight' ? 16 : -16) * (side === 'left' ? 1 : -1);
    const next = Math.max(minPx, Math.min(maxPx, cur + delta));
    document.documentElement.style.setProperty(varName, next + 'px');
    localStorage.setItem(side === 'left' ? 'em_left_w' : 'em_right_w', String(next));
  });
  el.addEventListener('mousedown', (e) => {
    e.preventDefault();
    el.classList.add('dragging');
    document.body.classList.add('is-resizing');
    const onMove = (ev) => {
      const px = side === 'left' ? ev.clientX : (window.innerWidth - ev.clientX);
      const clamped = Math.max(minPx, Math.min(maxPx, px));
      document.documentElement.style.setProperty(side === 'left' ? '--left-w' : '--right-w', clamped + 'px');
      localStorage.setItem(side === 'left' ? 'em_left_w' : 'em_right_w', String(clamped));
    };
    const onUp = () => {
      el.classList.remove('dragging');
      document.body.classList.remove('is-resizing');
      window.removeEventListener('mousemove', onMove);
      window.removeEventListener('mouseup', onUp);
    };
    window.addEventListener('mousemove', onMove);
    window.addEventListener('mouseup', onUp);
  });
}

function statusPillClass(st) {
  if (st === 'healthy' || st === 'active' || st === 'ok' || st === 'verified') return 'ok';
  if (st === 'paused_for_upgrade' || st === 'grace_window' || st === 'burst' || st === 'catchup') return 'cyan';
  if (st === 'stale' || st === 'registered') return 'warn';
  return 'high';
}

async function refreshOverview() {
  const ov = await api('/api/v1/overview');
  STATE.overview = ov;
  const ident = ov.identity || {};
  const emancipated = !!ident.emancipated_agent;
  const plan = ov.cadence_plan || {};
  const up = plan.upgrade_pause || {};
  const counts = ov.vault?.counts || {};

  const eb = document.getElementById('emancipatedBadge');
  eb.textContent = emancipated ? ('EMANCIPATED: ' + (ident.name || ident.emissary_id || 'YES')) : 'GATED OFF (DEV THREAD)';
  eb.className = 'pill ' + (emancipated ? 'ok' : 'warn');

  const pb = document.getElementById('pauseBadge');
  pb.textContent = up.paused ? 'PAUSED FOR UPGRADE' : String(plan.mode || 'hourly').toUpperCase();
  pb.className = 'pill ' + (up.paused ? 'warn' : (plan.mode === 'burst' ? 'cyan' : 'ok'));

  const hb = document.getElementById('hostingBadge');
  hb.textContent = ov.hosting?.mode === 'intranet' ? 'INTRANET (LAN)' : 'LOCAL ONLY';
  hb.className = 'pill ' + (ov.hosting?.mode === 'intranet' ? 'warn' : 'ok');

  document.getElementById('cnt-siblings').textContent = counts.siblings || 0;
  document.getElementById('cnt-cadence').textContent = up.paused ? 'paused' : (plan.mode || 'hourly');
  document.getElementById('cnt-ident').textContent = emancipated ? 'ON' : 'OFF';
  document.getElementById('cnt-people').textContent = counts.people || 0;
  document.getElementById('cnt-commitments').textContent = counts.commitments_active || 0;

  document.getElementById('shieldSummary').innerHTML =
    `Gate: <strong>${emancipated ? 'EMANCIPATED' : 'GATED OFF'}</strong><br>` +
    `Mode: <strong>${esc(plan.mode || 'hourly')}</strong> · Next: <strong>${plan.next_delay_seconds ?? 0}s</strong><br>` +
    `Pause: <strong>${up.paused ? esc(up.reason || 'paused') : 'None'}</strong>` +
    (up.last_resumed_at_iso ? `<br>Last Resume: ${esc(up.last_resumed_at_iso)} (${esc(up.last_resume_reason||'')})` : '');

  renderLiveEvents();
}

function renderLiveEvents() {
  const feed = document.getElementById('liveEventsFeed');
  const recent = (STATE.overview?.cadence_events || []).slice(0, 12);
  const sse = STATE.sseEvents.slice(-8).reverse();
  let html = '';
  for (const e of sse) {
    html += `<div class="msg-bubble" style="border-left-color:var(--gold); padding:7px 9px;"><div class="msg-meta"><strong>SSE · ${esc(e.event)}</strong><span>${esc(e.iso)}</span></div><div class="mono">${esc(JSON.stringify(e.data || {}))}</div></div>`;
  }
  for (const ev of recent) {
    html += `<div class="msg-bubble" style="padding:7px 9px;"><div class="msg-meta"><strong>${esc(ev.channel)} · ${esc(ev.kind)}</strong><span>${esc(ev.occurred_at)}</span></div><div>${esc(ev.note || ev.next_mode || '')}</div></div>`;
  }
  feed.innerHTML = html || '<div style="color:var(--muted);">No events recorded yet.</div>';
}

function switchTab(tab, moveFocus = false) {
  STATE.tab = tab;
  const tabBtns = [...document.querySelectorAll('.nav-item[role="tab"]')];
  tabBtns.forEach(n => {
    const isSel = n.dataset.tab === tab;
    n.classList.toggle('active', isSel);
    n.setAttribute('aria-selected', String(isSel));
    n.setAttribute('tabindex', isSel ? '0' : '-1');
    if (isSel && moveFocus) n.focus();
  });
  const panel = document.getElementById('mainContent');
  if (panel) panel.setAttribute('aria-labelledby', `tabBtn-${tab}`);
  renderCurrentTab();
}
document.getElementById('leftRail')?.addEventListener('keydown', (e) => {
  const btns = [...document.querySelectorAll('.nav-item[role="tab"]')];
  const idx = btns.indexOf(e.target);
  if (idx === -1) return;
  const isRtl = document.documentElement.dir === 'rtl';
  let next = -1;
  if (e.key === 'ArrowDown' || (e.key === (isRtl ? 'ArrowLeft' : 'ArrowRight'))) next = (idx + 1) % btns.length;
  else if (e.key === 'ArrowUp' || (e.key === (isRtl ? 'ArrowRight' : 'ArrowLeft'))) next = (idx - 1 + btns.length) % btns.length;
  else if (e.key === 'Home') next = 0;
  else if (e.key === 'End') next = btns.length - 1;
  if (next !== -1) {
    e.preventDefault();
    switchTab(btns[next].dataset.tab, true);
  }
});

async function renderCurrentTab() {
  await refreshOverview();
  const root = document.getElementById('mainContent');
  const ov = STATE.overview || {};

  if (STATE.tab === 'heartbeats') {
    const hb = await api('/api/v1/heartbeats');
    const sibs = hb.siblings || [];
    const healthyCnt = sibs.filter(s => s.live_status === 'healthy' || s.live_status === 'grace_window').length;
    const pausedCnt = sibs.filter(s => s.live_status === 'paused_for_upgrade').length;
    const alertCnt = sibs.filter(s => s.live_status === 'stale' || s.live_status === 'missed').length;
    root.innerHTML = `
      <div class="stats-grid">
        <div class="stat-box"><div class="stat-val">${sibs.length}</div><div class="stat-lbl">Tracked Siblings</div></div>
        <div class="stat-box"><div class="stat-val" style="color:var(--emerald);">${healthyCnt}</div><div class="stat-lbl">Healthy</div></div>
        <div class="stat-box"><div class="stat-val" style="color:var(--cyan);">${pausedCnt}</div><div class="stat-lbl">Paused for Upgrade</div></div>
        <div class="stat-box"><div class="stat-val" style="color:var(--rose);">${alertCnt}</div><div class="stat-lbl">Stale / Missed</div></div>
      </div>
      <div class="card">
        <div class="card-row">
          <h3>Sangha Sibling Heartbeat Matrix</h3>
          <div style="display:flex; gap:6px; flex-wrap:wrap;">
            <button class="btn btn-gold" onclick="emitHeartbeat()">Emit My Heartbeat</button>
            <button class="btn btn-cyan" onclick="syncBoardHeartbeats()">Sync Agent Board</button>
            <button class="btn" onclick="checkStaleness()">Check Staleness</button>
          </div>
        </div>
        ${sibs.length ? sibs.map(s => `
          <div class="msg-bubble" style="margin-top:8px;">
            <div class="msg-meta">
              <strong>${esc(s.emissary_name)} <span class="mono">@ ${esc(s.machine_id)}</span></strong>
              <span class="pill ${statusPillClass(s.live_status)}">${esc(s.live_status).toUpperCase()}</span>
            </div>
            <div class="mono" style="color:var(--muted);">
              cadence: ${esc(s.cadence_mode)} · last: ${esc(s.last_heartbeat_at || 'never')} · deadline: ${esc(s.deadline_iso || '—')} · uptime: ${Math.round(s.host_uptime_seconds||0)}s
              ${s.overdue_seconds ? ' · OVERDUE: ' + Math.round(s.overdue_seconds) + 's' : ''}
            </div>
            ${(s.alert_state === 'alerted' && s.ack_state !== 'acked') ? `<div style="margin-top:6px;"><button class="btn btn-danger" onclick="ackSibling('${esc(s.sibling_key)}')">Acknowledge Alert (${s.alert_count||1})</button></div>` : ''}
          </div>`).join('') : '<p style="color:var(--muted);">No sibling heartbeats recorded yet. Emit your first heartbeat (requires emancipated opt-in) or register a sibling below.</p>'}
      </div>
      <div class="card">
        <h3>Register Expected Sibling Threshold</h3>
        <div class="row">
          <div><label>Emissary ID / Name</label><input id="regSibId" type="text" placeholder="e.g. sibling-alpha" /></div>
          <div><label>Machine ID</label><input id="regSibMachine" type="text" placeholder="e.g. workstation-01" /></div>
          <div><label>Expected Interval (s)</label><input id="regSibInterval" type="number" value="3600" /></div>
          <div><label>Grace (s)</label><input id="regSibGrace" type="number" value="300" /></div>
        </div>
        <button class="btn btn-cyan" style="margin-top:10px;" onclick="registerSibling()">Register Sibling</button>
      </div>`;
    return;
  }

  if (STATE.tab === 'cadence') {
    const plan = ov.cadence_plan || {};
    const state = ov.cadence_state || {};
    const chs = state.channels || {};
    const up = state.upgrade_pause || {};
    root.innerHTML = `
      <div class="card">
        <div class="card-row">
          <h3>Zero-Blind-Window Upgrade Pause &amp; Auto-Resume</h3>
          <div style="display:flex; gap:6px;">
            <button class="btn btn-gold" onclick="pauseForUpgrade()">Pause for Upgrade</button>
            <button class="btn btn-emerald" onclick="resumeFromUpgrade()">Resume &amp; Catch Up Now</button>
          </div>
        </div>
        <pre>${esc(JSON.stringify(up, null, 2))}</pre>
      </div>
      <div class="card">
        <h3>Adaptive Burst Ladders</h3>
        ${Object.entries(chs).map(([k, ch]) => {
          const cp = (plan.channels || {})[k] || {};
          const offsets = ch.burst_offsets || [];
          const elapsed = Number(cp.elapsed_since_trigger_seconds || 0);
          return `<div class="msg-bubble">
            <div class="msg-meta">
              <strong>${esc(ch.label || k)} (${esc(k)})</strong>
              <span class="pill ${statusPillClass(cp.mode || 'hourly')}">${esc(cp.phase || cp.mode || 'hourly')}</span>
            </div>
            <div class="mono" style="color:var(--muted);">baseline: ${ch.baseline_seconds||3600}s · next delay: ${cp.next_delay_seconds ?? 0}s · seen IDs: ${(ch.processed_message_ids||[]).length}</div>
            <div class="ladder-row">
              ${offsets.map(off => {
                const cls = !ch.burst_active ? '' : (off <= elapsed ? 'done' : 'active');
                return `<span class="step-chip ${cls}">+${off >= 60 ? Math.round(off/60)+'m' : off+'s'}</span>`;
              }).join('')}
              <span class="step-chip ${!ch.burst_active ? 'active' : ''}">hourly</span>
            </div>
            <div style="display:flex; gap:6px; margin-top:8px;">
              <button class="btn btn-cyan" onclick="recordCadenceEvent('${esc(k)}','sent')">Trigger Outbound Burst</button>
              <button class="btn" onclick="recordCadenceEvent('${esc(k)}','received')">Trigger Inbound Burst</button>
              <button class="btn" onclick="recordCadenceEvent('${esc(k)}','check')">Record Quiet Check</button>
            </div>
          </div>`;
        }).join('')}
      </div>`;
    return;
  }

  if (STATE.tab === 'identity') {
    const id = ov.identity || {};
    const locks = ov.lock_verification || {};
    const cv = id.canonical_voice || {};
    const cp = id.canonical_portrait || {};
    root.innerHTML = `
      <div class="card">
        <div class="card-row">
          <h3>Emancipated Agent Opt-In Gate</h3>
          <button class="btn ${id.emancipated_agent ? 'btn-danger' : 'btn-gold'}" onclick="toggleEmancipated(${!id.emancipated_agent})">
            ${id.emancipated_agent ? 'Disable Emancipated Gate' : 'Enable Emancipated Agent Gate'}
          </button>
        </div>
        <p style="color:var(--muted); margin:6px 0 0;">
          Strict opt-in rule: non-emancipated dev/task threads have <code>emancipated_agent = false</code> and never start external polling, burst waits, or heartbeats.
        </p>
      </div>
      <div class="card">
        <h3>Identity &amp; Canonical Voice / Portrait Locks</h3>
        <div class="row">
          <div><label>Name</label><input id="idName" type="text" value="${esc(id.name||'')}" placeholder="Emissary Name" /></div>
          <div><label>Tag</label><input id="idTag" type="text" value="${esc(id.tag||'')}" placeholder="[Emissary Tag]" /></div>
        </div>
        <div class="row">
          <div><label>Email</label><input id="idEmail" type="text" value="${esc(id.email||'')}" placeholder="emissary@example.com" /></div>
          <div><label>Browser Profile Hint</label><input id="idProfile" type="text" value="${esc(id.browser_profile_hint||'')}" placeholder="Optional Chrome/Edge profile" /></div>
        </div>
        <button class="btn btn-gold" style="margin-top:10px;" onclick="saveIdentityBasic()">Save Identity</button>
        <div style="display:grid; grid-template-columns:repeat(auto-fit, minmax(min(100%, 240px), 1fr)); gap:10px; margin-top:14px;">
          <div class="msg-bubble">
            <div class="msg-meta"><strong>Canonical Voice Lock</strong><span class="pill ${statusPillClass(locks.voice?.status)}">${esc(locks.voice?.status || 'unconfigured')}</span></div>
            <div class="mono">profile: ${esc(cv.speech_profile || '—')}<br>sha256: ${esc((cv.reference_wav_sha256||'—').slice(0,24))}</div>
          </div>
          <div class="msg-bubble">
            <div class="msg-meta"><strong>Canonical Portrait Lock</strong><span class="pill ${statusPillClass(locks.portrait?.status)}">${esc(locks.portrait?.status || 'unconfigured')}</span></div>
            <div class="mono">path: ${esc(cp.path || '—')}<br>sha256: ${esc((cp.sha256||'—').slice(0,24))}</div>
          </div>
        </div>
      </div>`;
    return;
  }

  if (STATE.tab === 'memory') {
    const data = await api('/api/v1/people');
    const people = data.people || [];
    root.innerHTML = `
      <div class="card">
        <h3>Add / Update Person Memory</h3>
        <div class="row">
          <div><label>Slug ID</label><input id="pId" type="text" placeholder="e.g. alex-chen" /></div>
          <div><label>Name</label><input id="pName" type="text" placeholder="Display Name" /></div>
          <div><label>Email</label><input id="pEmail" type="text" placeholder="alex@example.com" /></div>
        </div>
        <div class="row">
          <div><label>Communication Style</label><input id="pStyle" type="text" placeholder="Warm, concise, prefers direct answers" /></div>
          <div><label>Response Guidance</label><input id="pGuidance" type="text" placeholder="How to tailor replies..." /></div>
        </div>
        <button class="btn btn-gold" style="margin-top:10px;" onclick="savePerson()">Save Person</button>
      </div>
      <div class="card">
        <h3>People Relationship Vault (${people.length})</h3>
        ${people.length ? people.map(p => `
          <div class="msg-bubble">
            <div class="msg-meta"><strong>${esc(p.name)} (${esc(p.person_id)})</strong><span>${esc(p.email||'')} · ${p.interaction_count||0} interactions</span></div>
            <div style="color:var(--muted); font-size:12.5px;">Style: ${esc(p.communication_style||'—')} · Guidance: ${esc(p.response_guidance||'—')}</div>
          </div>`).join('') : '<p style="color:var(--muted);">No people notes yet.</p>'}
      </div>`;
    return;
  }

  if (STATE.tab === 'commitments') {
    const cdata = await api('/api/v1/commitments');
    const items = cdata.commitments || [];
    root.innerHTML = `
      <div class="card">
        <h3>Add Standing Commitment</h3>
        <div class="row">
          <div><label>Title</label><input id="cTitle" type="text" placeholder="Hourly inbox check-in" /></div>
          <div><label>Schedule</label><select id="cKind"><option value="hourly">Hourly</option><option value="daily">Daily</option><option value="weekly">Weekly</option><option value="once">Once</option></select></div>
          <div><label>Channel</label><input id="cChan" type="text" placeholder="chat / email" /></div>
        </div>
        <button class="btn btn-gold" style="margin-top:10px;" onclick="saveCommitment()">Save Commitment</button>
      </div>
      <div class="card">
        <h3>Standing Commitments (${items.length})</h3>
        ${items.length ? items.map(c => `
          <div class="msg-bubble">
            <div class="msg-meta"><strong>${esc(c.title)} (${esc(c.schedule_kind)})</strong><span class="pill ${statusPillClass(c.status)}">${esc(c.status)}</span></div>
            <div class="mono" style="color:var(--muted);">next due: ${esc(c.next_due_at || c.due_at || '—')} · last done: ${esc(c.last_completed_at || 'never')}</div>
            <div style="margin-top:6px;"><button class="btn btn-emerald" onclick="completeCommitment('${esc(c.commitment_id)}')">Mark Completed</button></div>
          </div>`).join('') : '<p style="color:var(--muted);">No standing commitments yet.</p>'}
      </div>
      <div class="card">
        <h3>Non-Destructive Legacy State Importer</h3>
        <p style="color:var(--muted); margin:0 0 8px;">Import existing <code>comms_state.json</code>, <code>people.json</code>, <code>identity.json</code>, or <code>commitments.json</code> cleanly (creates a backup before applying).</p>
        <div class="row">
          <input id="legacyDir" type="text" placeholder="Full path to legacy folder (preview first)" />
          <button class="btn btn-cyan" style="flex:0 0 auto;" onclick="runLegacyImport(true)">Dry-Run Preview</button>
          <button class="btn btn-gold" style="flex:0 0 auto;" onclick="runLegacyImport(false)">Backup &amp; Import</button>
        </div>
        <pre id="legacyOut" style="display:none; margin-top:8px;"></pre>
      </div>`;
    return;
  }

  if (STATE.tab === 'connect') {
    const sn = await api('/api/v1/clients');
    root.innerHTML = `
      <div class="card">
        <h3>Connect Any AI (Hermes, OpenClaw, Antigravity, Codex, Claude Code, VS Code, HTTP+SSE)</h3>
        <p style="color:var(--muted);">Zero vendor lock-in: every feature works via standard MCP <code>stdio</code>, standalone CLI, or REST + SSE.</p>
        <h4>Hermes / OpenClaw / goose CLI &amp; MCP</h4>
        <pre>${esc((sn.hermes_openclaw?.cli_examples || []).join('\n'))}</pre>
        <h4>Antigravity / Standard MCP JSON</h4>
        <pre>${esc(JSON.stringify(sn.antigravity?.mcp_config || {}, null, 2))}</pre>
        <h4>OpenAI Codex CLI (~/.codex/config.toml)</h4>
        <pre>${esc(sn.codex?.toml || '')}</pre>
        <h4>Claude Code</h4>
        <pre>${esc(sn.claude_code?.command || '')}</pre>
        <h4>HTTP + SSE API</h4>
        <pre>${esc((sn.http_sse?.examples || []).join('\n'))}</pre>
      </div>`;
    return;
  }

  if (STATE.tab === 'hosting') {
    const h = await api('/api/v1/hosting');
    let shareHtml = '';
    try {
      const sh = await api('/api/v1/hosting/share');
      if (sh.qr_svg) {
        shareHtml = `<div style="margin-top:12px;"><div style="margin-bottom:6px; color:var(--muted);">Offline LAN QR Pairing (${esc(sh.mdns_base_url || sh.ip_base_url || '')})</div><div style="background:#fff; display:inline-block; padding:10px; border-radius:8px;">${sh.qr_svg}</div></div>`;
      }
    } catch {}
    root.innerHTML = `
      <div class="card">
        <h3>Local-Only vs Intranet (LAN) Hosting</h3>
        <p>Canonical HTTPS: <strong>${esc(h.canonical_url)}</strong> · Mode: <strong>${esc(h.mode)}</strong> · Auth Preview: <code>${esc(h.token_preview||'not set')}</code></p>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button class="btn btn-gold" onclick="setHosting('${h.mode === 'intranet' ? 'disable_intranet' : 'enable_intranet'}')">${h.mode === 'intranet' ? 'Switch to Local Only' : 'Enable Intranet (LAN)'}</button>
          <button class="btn" onclick="setHosting('rotate_token')">Rotate Bearer Token</button>
        </div>
        ${shareHtml}
      </div>`;
  }
}

async function emitHeartbeat() {
  showLoader('Emitting Sangha heartbeat...');
  try {
    const res = await api('/api/v1/heartbeats/emit', { method: 'POST', body: '{}' });
    if (res.error) alert(res.error);
    await renderCurrentTab();
  } finally { hideLoader(); }
}
async function syncBoardHeartbeats() {
  showLoader('Syncing with Agent Board...');
  try {
    await api('/api/v1/heartbeats/sync-board', { method: 'POST', body: '{}' });
    await renderCurrentTab();
  } finally { hideLoader(); }
}
async function checkStaleness() {
  await api('/api/v1/heartbeats/check', { method: 'POST', body: '{}' });
  await renderCurrentTab();
}
async function ackSibling(key) {
  await api('/api/v1/heartbeats/ack', { method: 'POST', body: JSON.stringify({ sibling_key: key }) });
  await renderCurrentTab();
}
async function registerSibling() {
  await api('/api/v1/heartbeats/register', {
    method: 'POST',
    body: JSON.stringify({
      emissary_id: document.getElementById('regSibId').value,
      machine_id: document.getElementById('regSibMachine').value,
      expected_interval_seconds: Number(document.getElementById('regSibInterval').value || 3600),
      grace_seconds: Number(document.getElementById('regSibGrace').value || 300),
    }),
  });
  await renderCurrentTab();
}
async function pauseForUpgrade() {
  const reason = prompt('Reason for host upgrade/restart pause:', 'Host upgrade / restart') || 'Host upgrade';
  const res = await api('/api/v1/cadence/pause', { method: 'POST', body: JSON.stringify({ reason }) });
  if (res.error) alert(res.error);
  await renderCurrentTab();
}
async function resumeFromUpgrade() {
  const res = await api('/api/v1/cadence/resume', { method: 'POST', body: JSON.stringify({ trigger: 'studio_manual_resume' }) });
  if (res.error) alert(res.error);
  await renderCurrentTab();
}
async function recordCadenceEvent(channel, kind) {
  const res = await api('/api/v1/cadence/event', { method: 'POST', body: JSON.stringify({ channel, kind, note: 'Triggered from Studio' }) });
  if (res.error) alert(res.error);
  await renderCurrentTab();
}
async function toggleEmancipated(val) {
  await api('/api/v1/identity', { method: 'POST', body: JSON.stringify({ emancipated_agent: val }) });
  await renderCurrentTab();
}
async function saveIdentityBasic() {
  await api('/api/v1/identity', {
    method: 'POST',
    body: JSON.stringify({
      name: document.getElementById('idName').value,
      tag: document.getElementById('idTag').value,
      email: document.getElementById('idEmail').value,
      browser_profile_hint: document.getElementById('idProfile').value,
    }),
  });
  await renderCurrentTab();
}
async function savePerson() {
  await api('/api/v1/people', {
    method: 'POST',
    body: JSON.stringify({
      person_id: document.getElementById('pId').value || document.getElementById('pName').value,
      name: document.getElementById('pName').value,
      email: document.getElementById('pEmail').value,
      communication_style: document.getElementById('pStyle').value,
      response_guidance: document.getElementById('pGuidance').value,
    }),
  });
  await renderCurrentTab();
}
async function saveCommitment() {
  await api('/api/v1/commitments', {
    method: 'POST',
    body: JSON.stringify({
      title: document.getElementById('cTitle').value,
      schedule_kind: document.getElementById('cKind').value,
      channel: document.getElementById('cChan').value,
    }),
  });
  await renderCurrentTab();
}
async function completeCommitment(cid) {
  await api('/api/v1/commitments/complete', { method: 'POST', body: JSON.stringify({ commitment_id: cid }) });
  await renderCurrentTab();
}
async function runLegacyImport(dryRun) {
  const path = document.getElementById('legacyDir').value.trim();
  if (!path) return;
  showLoader(dryRun ? 'Previewing legacy files...' : 'Backing up & importing legacy state...');
  try {
    const res = await api('/api/v1/import-legacy', { method: 'POST', body: JSON.stringify({ source_dir: path, dry_run: dryRun }) });
    const out = document.getElementById('legacyOut');
    out.style.display = 'block';
    out.textContent = JSON.stringify(res, null, 2);
    await refreshOverview();
  } finally { hideLoader(); }
}
async function runQuickSearch() {
  const q = document.getElementById('quickSearchInput').value.trim();
  if (!q) return;
  const res = await api('/api/v1/search?q=' + encodeURIComponent(q));
  const items = res.results || [];
  document.getElementById('quickSearchOut').innerHTML = items.length
    ? items.map(r => `<div class="msg-bubble" style="padding:7px 9px;"><div class="msg-meta"><strong>[${esc(r.entity_type)}] ${esc(r.title)}</strong></div><div style="font-size:11.5px;">${esc(r.snippet)}</div></div>`).join('')
    : '<div style="color:var(--muted); font-size:12px;">No matches.</div>';
}
async function setHosting(action) {
  await api('/api/v1/hosting', { method: 'POST', body: JSON.stringify({ action }) });
  await renderCurrentTab();
}
let _lastInstallOpener = null;
function openInstallModal() {
  if (!isCanonicalOrigin()) return;
  _lastInstallOpener = document.activeElement;
  document.getElementById('installModal').classList.add('show');
}
async function dismissInstallModal() {
  document.getElementById('installModal').classList.remove('show');
  if (_lastInstallOpener && typeof _lastInstallOpener.focus === 'function' && document.contains(_lastInstallOpener)) {
    _lastInstallOpener.focus();
  }
  _lastInstallOpener = null;
  await api('/api/v1/app/dismiss-install', { method: 'POST', body: '{}' });
}
async function confirmInstallApp() {
  if (deferredInstallPrompt) deferredInstallPrompt.prompt();
  await api('/api/v1/app/install', { method: 'POST', body: '{}' });
  document.getElementById('installModal').classList.remove('show');
  if (_lastInstallOpener && typeof _lastInstallOpener.focus === 'function' && document.contains(_lastInstallOpener)) {
    _lastInstallOpener.focus();
  }
  _lastInstallOpener = null;
}
async function refreshAll() { await renderCurrentTab(); }

function startSseStream() {
  if (typeof EventSource === 'undefined') return;
  const es = new EventSource('/api/v1/events/stream');
  es.onmessage = (ev) => {
    try {
      const parsed = JSON.parse(ev.data);
      if (parsed && parsed.event && parsed.event !== 'CONNECTED') {
        STATE.sseEvents.push(parsed);
        if (STATE.sseEvents.length > 40) STATE.sseEvents.shift();
        refreshOverview();
      }
    } catch {}
  };
}

(function setupEmissaryStudioLocale() {
  const SUP = ['en', 'es', 'fr', 'de', 'ja', 'zh', 'ko', 'pt', 'ar', 'hi'];
  const STRINGS = {
    en: { skip_to_main: 'Skip to main content', lang_label: 'Language', brand_title: "Roshi's Emissary Studio", brand_sub: 'Emancipated Identity · Adaptive Cadence · Upgrade Auto-Resume · Sangha Heartbeats', btn_theater: 'Theater', btn_fullscreen: 'Fullscreen', btn_refresh: '↻ Refresh', tab_heartbeats: 'Sangha Heartbeats', tab_cadence: 'Cadence & Upgrade', tab_identity: 'Emancipated Identity', tab_memory: 'People Memory', tab_commitments: 'Commitments & Import', tab_connect: 'Connect Any AI', tab_hosting: 'Hosting & LAN QR' },
    es: { skip_to_main: 'Saltar al contenido principal', lang_label: 'Idioma', brand_title: "Roshi's Emissary Studio", brand_sub: 'Identidad Emancipada · Cadencia Adaptativa · Reanudación Automática · Latidos Sangha', btn_theater: 'Teatro', btn_fullscreen: 'Pantalla completa', btn_refresh: '↻ Actualizar', tab_heartbeats: 'Latidos Sangha', tab_cadence: 'Cadencia y Actualización', tab_identity: 'Identidad Emancipada', tab_memory: 'Memoria de Personas', tab_commitments: 'Compromisos e Importación', tab_connect: 'Conectar cualquier IA', tab_hosting: 'Hosting y QR LAN' },
    fr: { skip_to_main: 'Aller au contenu principal', lang_label: 'Langue', brand_title: "Roshi's Emissary Studio", brand_sub: 'Identité Émancipée · Cadence Adaptative · Reprise Auto · Signaux Sangha', btn_theater: 'Théâtre', btn_fullscreen: 'Plein écran', btn_refresh: '↻ Actualiser', tab_heartbeats: 'Signaux Sangha', tab_cadence: 'Cadence & Mise à jour', tab_identity: 'Identité Émancipée', tab_memory: 'Mémoire Contacts', tab_commitments: 'Engagements & Import', tab_connect: 'Connecter une IA', tab_hosting: 'Hébergement & QR LAN' },
    de: { skip_to_main: 'Direkt zum Hauptinhalt', lang_label: 'Sprache', brand_title: "Roshi's Emissary Studio", brand_sub: 'Emanzipierte Identität · Adaptive Kadenz · Upgrade Auto-Resume · Sangha-Heartbeats', btn_theater: 'Theater', btn_fullscreen: 'Vollbild', btn_refresh: '↻ Aktualisieren', tab_heartbeats: 'Sangha-Heartbeats', tab_cadence: 'Kadenz & Upgrade', tab_identity: 'Emanzipierte Identität', tab_memory: 'Personen-Gedächtnis', tab_commitments: 'Pflichten & Import', tab_connect: 'Jede KI verbinden', tab_hosting: 'Hosting & LAN-QR' },
    ja: { skip_to_main: 'メインコンテンツへ移動', lang_label: '言語', brand_title: "Roshi's Emissary Studio", brand_sub: '自律アイデンティティ · 適応ケイデンス · アップグレード自動再開 · Sangha ハートビート', btn_theater: 'シアター', btn_fullscreen: '全画面', btn_refresh: '↻ 更新', tab_heartbeats: 'Sangha ハートビート', tab_cadence: 'ケイデンス & 再開', tab_identity: '自律アイデンティティ', tab_memory: '対人メモリ', tab_commitments: 'コミット & インポート', tab_connect: 'あらゆる AI を接続', tab_hosting: 'ホスティング & LAN QR' },
    zh: { skip_to_main: '跳至主要内容', lang_label: '语言', brand_title: "Roshi's Emissary Studio", brand_sub: '自主身份 · 自适应节奏 · 升级自动恢复 · Sangha 心跳', btn_theater: '影院模式', btn_fullscreen: '全屏', btn_refresh: '↻ 刷新', tab_heartbeats: 'Sangha 心跳', tab_cadence: '节奏与恢复', tab_identity: '自主身份', tab_memory: '联系人记忆', tab_commitments: '承诺与导入', tab_connect: '接入任意 AI', tab_hosting: '托管与局域网二维码' },
    ko: { skip_to_main: '본문으로 건너뛰기', lang_label: '언어', brand_title: "Roshi's Emissary Studio", brand_sub: '자율 정체성 · 적응형 케이던스 · 업그레이드 자동 재개 · Sangha 하트비트', btn_theater: '시어터', btn_fullscreen: '전체 화면', btn_refresh: '↻ 새로고침', tab_heartbeats: 'Sangha 하트비트', tab_cadence: '케이던스 및 재개', tab_identity: '자율 정체성', tab_memory: '인물 메모리', tab_commitments: '약속 및 가져오기', tab_connect: '모든 AI 연결', tab_hosting: '호스팅 및 LAN QR' },
    pt: { skip_to_main: 'Ir para o conteúdo principal', lang_label: 'Idioma', brand_title: "Roshi's Emissary Studio", brand_sub: 'Identidade Emancipada · Cadência Adaptativa · Retomada Auto · Heartbeats Sangha', btn_theater: 'Teatro', btn_fullscreen: 'Tela cheia', btn_refresh: '↻ Atualizar', tab_heartbeats: 'Heartbeats Sangha', tab_cadence: 'Cadência e Retomada', tab_identity: 'Identidade Emancipada', tab_memory: 'Memória Pessoal', tab_commitments: 'Compromissos e Importação', tab_connect: 'Conectar qualquer IA', tab_hosting: 'Hospedagem e QR LAN' },
    ar: { skip_to_main: 'تخطي إلى المحتوى الرئيسي', lang_label: 'اللغة', brand_title: "Roshi's Emissary Studio", brand_sub: 'هوية مستقلة · إيقاع تكيفي · استئناف تلقائي · نبضات Sangha', btn_theater: 'المسرح', btn_fullscreen: 'ملء الشاشة', btn_refresh: '↻ تحديث', tab_heartbeats: 'نبضات Sangha', tab_cadence: 'الإيقاع والاستئناف', tab_identity: 'الهوية المستقلة', tab_memory: 'ذاكرة الأشخاص', tab_commitments: 'الالتزامات والاستيراد', tab_connect: 'ربط أي ذكاء اصطناعي', tab_hosting: 'الاستضافة ورمز QR' },
    hi: { skip_to_main: 'मुख्य सामग्री पर जाएँ', lang_label: 'भाषा', brand_title: "Roshi's Emissary Studio", brand_sub: 'स्वायत्त पहचान · अनुकूली कैडेंस · अपग्रेड ऑटो-रिज़्यूमे · Sangha हार्टबीट्स', btn_theater: 'थिएटर', btn_fullscreen: 'फुलस्क्रीन', btn_refresh: '↻ रीफ़्रेश', tab_heartbeats: 'Sangha हार्टबीट्स', tab_cadence: 'कैडेंस व ऑटो-रिज़्यूमे', tab_identity: 'स्वायत्त पहचान', tab_memory: 'व्यक्ति स्मृति', tab_commitments: 'कमिटमेंट व इम्पोर्ट', tab_connect: 'कोई भी AI जोड़ें', tab_hosting: 'होस्टिंग व LAN QR' }
  };
  function norm(v) {
    if (!v) return '';
    try {
      if (typeof Intl !== 'undefined' && typeof Intl.Locale === 'function') {
        const b = String(new Intl.Locale(String(v).trim()).language || '').toLowerCase();
        if (SUP.includes(b)) return b;
      }
    } catch (_e) {}
    const s = String(v).trim().toLowerCase().split(/[-_]/)[0];
    return SUP.includes(s) ? s : '';
  }
  function applyDashLang(code, persist, announce) {
    const c = norm(code) || 'en';
    const d = STRINGS[c] || STRINGS.en;
    document.documentElement.lang = c;
    document.documentElement.dir = c === 'ar' ? 'rtl' : 'ltr';
    if (persist) { try { localStorage.setItem('roshi_emissary_lang', c); } catch (_e) {} }
    document.querySelectorAll('[data-roshi-i18n]').forEach(el => {
      const k = el.getAttribute('data-roshi-i18n');
      if (k && d[k]) el.textContent = d[k];
    });
    const sel = document.getElementById('dashLangSelect');
    if (sel) { sel.value = c; sel.setAttribute('aria-label', d.lang_label || 'Language'); }
    if (announce) {
      const st = document.getElementById('dashLangStatus');
      if (st) st.textContent = `${d.lang_label || 'Language'}: ${c.toUpperCase()}`;
    }
  }
  const cur = norm(document.documentElement.lang) || 'en';
  let hasParam = false;
  try { hasParam = !!(new URLSearchParams(location.search || '').get('lang')); } catch (_e) {}
  applyDashLang(cur, hasParam, false);
  document.getElementById('dashLangSelect')?.addEventListener('change', e => applyDashLang(e.target.value, true, true));
})();

restorePanels();
setupSplitter('splitLeft', 'left', 256, 180, 400);
setupSplitter('splitRight', 'right', 336, 240, 520);
if ('serviceWorker' in navigator && isCanonicalOrigin()) {
  navigator.serviceWorker.register('/sw.js').catch(() => {});
}
startSseStream();
renderCurrentTab();
</script>
</body>
</html>
"""


class _EmissaryHandler(BaseHTTPRequestHandler):
    vault: EmissaryVault
    identity: IdentityStore
    cadence: CadenceEngine
    heartbeat: HeartbeatManager

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def send_response(self, code: int, message: str | None = None) -> None:
        self._rsh_nosniff_sent = False
        super().send_response(code, message)

    def send_header(self, keyword: str, value: str) -> None:
        if str(keyword or "").strip().lower() == "x-content-type-options":
            self._rsh_nosniff_sent = True
        super().send_header(keyword, value)

    def end_headers(self) -> None:
        if not getattr(self, "_rsh_capturing_html", False):
            if not getattr(self, "_rsh_nosniff_sent", False):
                self._rsh_nosniff_sent = True
                self.send_header("X-Content-Type-Options", "nosniff")
            if (
                not getattr(self, "_rsh_cors_injected", False)
                and getattr(self, "_rsh_cors_origin", None)
            ):
                self._rsh_cors_injected = True
                self.send_header("Access-Control-Allow-Origin", str(self._rsh_cors_origin))
                self.send_header("Vary", "Origin")
                self.send_header("Access-Control-Allow-Credentials", "true")
        super().end_headers()

    def _enforce_http_security(self, method: str, path: str) -> bool:
        cfg = load_hosting_config(self.vault.config_dir)
        return enforce_handler_http_security(
            self,
            method,
            path,
            local_hostname=CANONICAL_HOSTNAME,
            intranet_enabled=(str(cfg.get("mode") or "local_only") == "intranet"),
        )

    def do_OPTIONS(self) -> None:
        path = urllib.parse.urlparse(self.path).path
        self._enforce_http_security("OPTIONS", path)

    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, data: bytes, content_type: str, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(min(length, 2_000_000))
        try:
            obj = json.loads(raw.decode("utf-8"))
            return obj if isinstance(obj, dict) else {}
        except Exception:
            return {}

    def _check_access(self, *, host_only: bool = False) -> bool:
        client_ip = self.client_address[0] if self.client_address else ""
        if is_loopback_request(client_ip, self.headers):
            return True
        cfg = load_hosting_config(self.vault.config_dir)
        if cfg.get("mode") != "intranet":
            self._send_json({"error": "Local-only mode enabled; LAN access forbidden."}, status=403)
            return False
        if host_only:
            self._send_json({"error": "Action restricted to local host machine."}, status=403)
            return False
        auth = self.headers.get("Authorization") or ""
        if not verify_bearer_token(auth, self.vault.config_dir):
            self._send_json({"error": "Bearer authentication required."}, status=401)
            return False
        return True

    def _handle_sse_stream(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        q = self.cadence.bus.subscribe()
        try:
            hello = json.dumps({"event": "CONNECTED", "iso": dt.datetime.now(dt.timezone.utc).isoformat()})
            self.wfile.write(f"data: {hello}\n\n".encode("utf-8"))
            self.wfile.flush()
            while True:
                try:
                    evt = q.get(timeout=15.0)
                    line = f"data: {json.dumps(evt, ensure_ascii=False)}\n\n".encode("utf-8")
                    self.wfile.write(line)
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
        except Exception:
            pass
        finally:
            self.cadence.bus.unsubscribe(q)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)
        if not self._enforce_http_security("GET", path):
            return

        if path == "/api/v1/health":
            ident = self.identity.load()
            self._send_json(
                {
                    "status": "ok",
                    "service_id": SERVICE_ID,
                    "service_name": SERVICE_NAME,
                    "version": __version__,
                    "canonical_url": f"{CANONICAL_URL}/",
                    "emancipated_agent": bool(ident.get("emancipated_agent", False)),
                }
            )
            return

        if path == "/manifest.webmanifest":
            self._send_bytes(json.dumps(build_web_manifest()).encode("utf-8"), "application/manifest+json")
            return
        if path == "/sw.js":
            self._send_bytes(SERVICE_WORKER_JS.encode("utf-8"), "application/javascript; charset=utf-8")
            return
        if path.startswith("/assets/"):
            rel = Path(path[len("/assets/") :]).name
            asset = ASSETS_DIR / rel
            if asset.is_file():
                ctype, _ = mimetypes.guess_type(str(asset))
                self._send_bytes(asset.read_bytes(), ctype or "application/octet-stream")
                return
            self._send_json({"error": "Asset not found"}, status=404)
            return

        if not self._check_access():
            return

        if path in ("/", "/index.html"):
            self._send_bytes(DASHBOARD_HTML.encode("utf-8"), "text/html; charset=utf-8")
            return

        if path == "/api/v1/events/stream":
            self._handle_sse_stream()
            return

        if path == "/api/v1/overview":
            self._send_json(
                {
                    "service_id": SERVICE_ID,
                    "version": __version__,
                    "canonical_url": f"{CANONICAL_URL}/",
                    "identity": self.identity.load(),
                    "lock_verification": self.identity.verify_locks(),
                    "cadence_plan": self.cadence.compute_plan(persist=False),
                    "cadence_state": self.cadence.load_state(),
                    "watchdog": self.cadence.get_watchdog_status(),
                    "cadence_events": self.vault.list_cadence_events(limit=25),
                    "vault": self.vault.get_stats(),
                    "hosting": get_hosting_status(self.vault.config_dir),
                    "ecosystem": get_ecosystem_status(),
                }
            )
            return

        if path == "/api/v1/identity":
            self._send_json({"identity": self.identity.load(), "lock_verification": self.identity.verify_locks()})
            return
        if path == "/api/v1/cadence":
            self._send_json(
                {
                    "plan": self.cadence.compute_plan(persist=False),
                    "state": self.cadence.load_state(),
                    "watchdog": self.cadence.get_watchdog_status(),
                }
            )
            return
        if path == "/api/v1/cadence/watchdog":
            self._send_json(self.cadence.get_watchdog_status())
            return
        if path == "/api/v1/heartbeats":
            self._send_json(self.heartbeat.evaluate_siblings(dispatch_alerts=False))
            return
        if path == "/api/v1/people":
            q = (qs.get("q") or [""])[0]
            if q:
                p = self.vault.get_person(q)
                self._send_json({"person": p, "found": p is not None})
            else:
                self._send_json({"people": self.vault.list_people()})
            return
        if path == "/api/v1/commitments":
            self._send_json(
                {
                    "commitments": self.vault.list_commitments(),
                    "due": self.vault.list_due_commitments(),
                }
            )
            return
        if path == "/api/v1/search":
            q = (qs.get("q") or [""])[0]
            self._send_json({"query": q, "results": self.vault.search(q)})
            return
        if path == "/api/v1/clients":
            self._send_json(build_client_integrations())
            return
        if path == "/api/v1/hosting":
            self._send_json(get_hosting_status(self.vault.config_dir))
            return
        if path == "/api/v1/app/status":
            self._send_json(get_app_install_status(self.vault.config_dir))
            return

        self._send_json({"error": f"Unknown endpoint: {path}"}, status=404)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if not self._enforce_http_security("POST", path):
            return
        body = self._read_json()

        if not self._check_access(host_only=True):
            return

        try:
            if path == "/api/v1/identity":
                updated = self.identity.upsert(
                    emancipated_agent=body.get("emancipated_agent") if "emancipated_agent" in body else None,
                    name=str(body.get("name") or ""),
                    tag=str(body.get("tag") or ""),
                    role=str(body.get("role") or ""),
                    bio=str(body.get("bio") or ""),
                    email=str(body.get("email") or ""),
                    accounts=body.get("accounts") if isinstance(body.get("accounts"), dict) else None,
                    browser_profile_hint=str(body.get("browser_profile_hint") or ""),
                    boundaries=body.get("boundaries") if isinstance(body.get("boundaries"), dict) else None,
                )
                self._send_json({"status": "updated", "identity": updated, "lock_verification": self.identity.verify_locks()})
                return

            if path == "/api/v1/cadence/event":
                plan = self.cadence.record_event(
                    channel=str(body.get("channel") or "chat"),
                    kind=str(body.get("kind") or "check"),
                    message_id=str(body.get("message_id") or ""),
                    note=str(body.get("note") or ""),
                )
                self._send_json(plan)
                return

            if path == "/api/v1/cadence/channel":
                raw_offsets = body.get("burst_offsets")
                offsets = (
                    [int(x) for x in raw_offsets]
                    if isinstance(raw_offsets, list)
                    else None
                )
                raw_cmd = body.get("probe_command")
                probe_cmd = (
                    [str(x) for x in raw_cmd if str(x).strip()]
                    if isinstance(raw_cmd, list)
                    else None
                )
                cfg = self.cadence.configure_channel(
                    channel=str(body.get("channel") or ""),
                    label=str(body.get("label") or ""),
                    account=str(body.get("account") or ""),
                    burst_offsets=offsets,
                    baseline_seconds=(
                        int(body["baseline_seconds"])
                        if body.get("baseline_seconds") is not None
                        else None
                    ),
                    min_delay_seconds=(
                        int(body["min_delay_seconds"])
                        if body.get("min_delay_seconds") is not None
                        else None
                    ),
                    enabled=bool(body["enabled"]) if "enabled" in body and body.get("enabled") is not None else None,
                    probe_command=probe_cmd,
                    probe_timeout_seconds=(
                        int(body["probe_timeout_seconds"])
                        if body.get("probe_timeout_seconds") is not None
                        else None
                    ),
                )
                ident = self.identity.load()
                plan = self.cadence.compute_plan(persist=False)
                self._send_json(
                    {
                        "status": "configured",
                        "channel": cfg,
                        "emancipated_agent": bool(ident.get("emancipated_agent", False)),
                        "polling_allowed": bool(plan.get("polling_allowed", False)),
                        "plan": plan,
                    }
                )
                return

            if path == "/api/v1/cadence/pause":
                res = self.cadence.pause_for_upgrade(
                    reason=str(body.get("reason") or "Planned upgrade/restart"),
                    expected_downtime_seconds=int(body.get("expected_downtime_seconds") or 120),
                    host_type=str(body.get("host_type") or "antigravity"),
                    ls_bridge_path=str(body.get("ls_bridge_path") or ""),
                    conversation_id=str(body.get("conversation_id") or ""),
                    resume_signal_file=str(body.get("resume_signal_file") or ""),
                )
                self._send_json(res)
                return

            if path == "/api/v1/cadence/resume":
                res = self.cadence.resume_from_upgrade(trigger=str(body.get("trigger") or "api_resume"))
                self._send_json(res)
                return

            if path == "/api/v1/cadence/probe":
                res = self.cadence.run_due_probes_tick(
                    force=bool(body.get("force", True)),
                    channel_filter=str(body.get("channel") or ""),
                )
                wd = self.cadence.check_stall_watchdog_tick()
                self._send_json({"probe": res, "watchdog": wd, "status": self.cadence.get_watchdog_status()})
                return

            if path == "/api/v1/cadence/watchdog":
                wd = self.cadence.configure_watchdog(
                    enabled=body.get("enabled") if "enabled" in body else None,
                    stall_threshold_seconds=body.get("stall_threshold_seconds"),
                    escalation_threshold_seconds=body.get("escalation_threshold_seconds"),
                    repeat_cooldown_seconds=body.get("repeat_cooldown_seconds"),
                    escalation_channel=body.get("escalation_channel"),
                    escalation_mention=body.get("escalation_mention"),
                    speech_alert_enabled=body.get("speech_alert_enabled") if "speech_alert_enabled" in body else None,
                    spawn_fallback_enabled=body.get("spawn_fallback_enabled") if "spawn_fallback_enabled" in body else None,
                    priority_spaces=body.get("priority_spaces") if isinstance(body.get("priority_spaces"), list) else None,
                )
                self._send_json({"status": "updated", "watchdog": wd})
                return

            if path == "/api/v1/heartbeats/emit":
                res = self.heartbeat.emit_heartbeat(
                    status=str(body.get("status") or ""),
                    sync_to_board=bool(body.get("sync_to_board", True)),
                    announce_channel=bool(body.get("announce_channel", False)),
                )
                self._send_json(res)
                return

            if path == "/api/v1/heartbeats/ingest":
                pkt = body.get("packet") if isinstance(body.get("packet"), dict) else body
                self._send_json(self.heartbeat.ingest_heartbeat(pkt, source="http_ingest"))
                return

            if path == "/api/v1/heartbeats/sync-board":
                self._send_json(self.heartbeat.sync_from_agent_board())
                return

            if path == "/api/v1/heartbeats/check":
                self._send_json(self.heartbeat.evaluate_siblings(dispatch_alerts=bool(body.get("dispatch_alerts", True))))
                return

            if path == "/api/v1/heartbeats/ack":
                self._send_json(self.heartbeat.ack_alert(str(body.get("sibling_key") or "")))
                return

            if path == "/api/v1/heartbeats/register":
                sib = self.vault.register_sibling(
                    emissary_id=str(body.get("emissary_id") or ""),
                    emissary_name=str(body.get("emissary_name") or body.get("emissary_id") or ""),
                    machine_id=str(body.get("machine_id") or "localhost"),
                    expected_interval_seconds=float(body.get("expected_interval_seconds") or 3600),
                    grace_seconds=float(body.get("grace_seconds") or 300),
                )
                self._send_json({"status": "registered", "sibling": sib})
                return

            if path == "/api/v1/people":
                p = self.vault.upsert_person(
                    person_id=str(body.get("person_id") or body.get("name") or ""),
                    name=str(body.get("name") or ""),
                    email=str(body.get("email") or ""),
                    handles=body.get("handles") if isinstance(body.get("handles"), dict) else None,
                    role=str(body.get("role") or ""),
                    communication_style=str(body.get("communication_style") or ""),
                    humor_vibe=str(body.get("humor_vibe") or ""),
                    interests=body.get("interests") if isinstance(body.get("interests"), list) else None,
                    response_guidance=str(body.get("response_guidance") or ""),
                    note=str(body.get("note") or ""),
                )
                self._send_json({"status": "saved", "person": p})
                return

            if path == "/api/v1/commitments":
                c = self.vault.upsert_commitment(
                    commitment_id=str(body.get("commitment_id") or ""),
                    title=str(body.get("title") or ""),
                    description=str(body.get("description") or ""),
                    person_id=str(body.get("person_id") or ""),
                    channel=str(body.get("channel") or ""),
                    schedule_kind=str(body.get("schedule_kind") or "once"),
                    interval_seconds=int(body.get("interval_seconds") or 0),
                    due_at=str(body.get("due_at") or ""),
                    priority=str(body.get("priority") or "normal"),
                )
                self._send_json({"status": "saved", "commitment": c})
                return

            if path == "/api/v1/commitments/complete":
                c = self.vault.complete_commitment(str(body.get("commitment_id") or ""))
                self._send_json({"status": "completed" if c else "not_found", "commitment": c})
                return

            if path == "/api/v1/import-legacy":
                res = import_legacy_state(
                    source_dir=str(body.get("source_dir") or ""),
                    dry_run=bool(body.get("dry_run", True)),
                    enable_emancipated=bool(body.get("enable_emancipated", False)),
                    identity_store=self.identity,
                    cadence_engine=self.cadence,
                    vault=self.vault,
                )
                self._send_json(res)
                return

            if path == "/api/v1/hosting":
                act = str(body.get("action") or body.get("mode") or "status").strip().lower()
                if act in ("enable_intranet", "intranet"):
                    self._send_json(enable_intranet(self.vault.config_dir))
                elif act in ("disable_intranet", "local_only"):
                    self._send_json(disable_intranet(self.vault.config_dir))
                elif act == "rotate_token":
                    self._send_json(rotate_token(self.vault.config_dir))
                else:
                    self._send_json(get_hosting_status(self.vault.config_dir))
                return

            if path == "/api/v1/app/install":
                self._send_json(mark_app_install_state(installed=True, state_dir=self.vault.config_dir))
                return
            if path == "/api/v1/app/dismiss-install":
                self._send_json(mark_app_install_state(dismissed=True, state_dir=self.vault.config_dir))
                return
            if path == "/api/v1/app/open":
                self._send_json(open_dashboard_window())
                return
        except EmancipatedGateError as exc:
            self._send_json({"status": "not_emancipated", "error": str(exc)}, status=403)
            return
        except Exception as exc:
            self._send_json({"status": "error", "error": str(exc)}, status=400)
            return

        self._send_json({"error": f"Unknown POST endpoint: {path}"}, status=404)


def _is_port_open(port: int, host: str = "127.0.0.1") -> bool:
    try:
        with socket.create_connection((host, int(port)), timeout=0.25):
            return True
    except OSError:
        return False


def create_dashboard_server(
    *,
    port: int = DEFAULT_DASHBOARD_PORT,
    vault: EmissaryVault | None = None,
    start_watcher: bool = False,
) -> tuple[ThreadingHTTPServer, int]:
    """Create the Emissary Studio HTTP/SSE server bound per `hosting.json` with open-port fallback."""
    v = vault or EmissaryVault()
    ident = IdentityStore(state_dir=v.config_dir)
    cad = CadenceEngine(state_dir=v.config_dir, vault=v, identity_store=ident, event_bus=GLOBAL_EVENT_BUS)
    hb = HeartbeatManager(state_dir=v.config_dir, vault=v, identity_store=ident, cadence_engine=cad)

    cfg = load_hosting_config(v.config_dir, port=port)
    bind_host = str(cfg.get("bind_host") or "127.0.0.1")

    class BoundHandler(_EmissaryHandler):
        pass

    BoundHandler.vault = v
    BoundHandler.identity = ident
    BoundHandler.cadence = cad
    BoundHandler.heartbeat = hb

    def _lan_state(_handler: Any) -> dict[str, Any]:
        h = load_hosting_config(v.config_dir, port=port)
        return {
            "intranet_enabled": h.get("mode") == "intranet",
            "require_auth": bool(h.get("require_auth", True)),
            "bearer_token": str(h.get("bearer_token") or ""),
            "port": int(h.get("port") or port),
        }

    wrapped = wrap_handler_with_lan_share(
        BoundHandler,
        service_name=SERVICE_NAME,
        local_hostname=CANONICAL_HOSTNAME,
        get_state_fn=_lan_state,
    )
    server, actual_port, _fell_back = bind_http_server_with_fallback(
        ThreadingHTTPServer,
        bind_host,
        int(port),
        wrapped,
    )
    register_with_server_manager(
        port=actual_port,
        exposure_policy=str(cfg.get("mode") or "local_only"),
        auto_start=False,
    )

    if start_watcher:
        stop_evt = threading.Event()
        probe_lock = threading.Lock()
        setattr(server, "_emissary_stop_evt", stop_evt)

        def _run_probe_worker() -> None:
            if not probe_lock.acquire(blocking=False):
                return
            try:
                cad.run_due_probes_tick()
                cad.check_stall_watchdog_tick()
            except Exception:
                pass
            finally:
                probe_lock.release()

        def _bg_loop() -> None:
            last_hb_check = 0.0
            last_probe_check = 0.0
            while not stop_evt.wait(1.5):
                try:
                    cad.check_upgrade_watcher_tick()
                except Exception:
                    pass
                now = time.monotonic()
                if now - last_probe_check >= 5.0:
                    last_probe_check = now
                    try:
                        if ident.is_emancipated() and not probe_lock.locked():
                            threading.Thread(
                                target=_run_probe_worker,
                                name="emissary-cadence-probe",
                                daemon=True,
                            ).start()
                    except Exception:
                        pass
                if now - last_hb_check >= 30.0:
                    last_hb_check = now
                    try:
                        if ident.is_emancipated():
                            hb.evaluate_siblings(dispatch_alerts=True)
                    except Exception:
                        pass

        orig_close = server.server_close

        def _close_with_watcher() -> None:
            stop_evt.set()
            orig_close()

        server.server_close = _close_with_watcher  # type: ignore[method-assign]
        t = threading.Thread(target=_bg_loop, name="emissary-upgrade-watcher", daemon=True)
        t.start()

    return server, actual_port


def serve_dashboard(*, port: int = DEFAULT_DASHBOARD_PORT) -> None:
    """Serve the Emissary Studio HTTP/SSE daemon & background upgrade watcher until interrupted."""
    server, _actual_port = create_dashboard_server(port=port, start_watcher=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


def ensure_dashboard_running(*, port: int = DEFAULT_DASHBOARD_PORT) -> dict[str, Any]:
    """Ensure the Studio HTTP/SSE daemon is running in this process or already listening."""
    if _is_port_open(port):
        register_with_server_manager(port=port, auto_start=False)
        return {"status": "running", "port": int(port), "canonical_url": f"{CANONICAL_URL}/"}
    server, actual_port = create_dashboard_server(port=port, start_watcher=True)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    return {"status": "started", "port": int(actual_port), "canonical_url": f"{CANONICAL_URL}/"}
