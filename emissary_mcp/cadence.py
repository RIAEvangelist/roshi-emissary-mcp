"""Daemon-owned Adaptive Burst Cadence Engine & Zero-Blind-Window Upgrade Pause/Auto-Resume.

Features:
  - Strictly gated on `emancipated_agent: true` (`IdentityStore.require_emancipated()`).
  - Extensible per-channel burst ladders:
      * `chat`  (default): 1m x 10 -> 5m x 2 -> 30m x 1 -> hourly (3600s)
      * `email` (default): 15m x 4 -> hourly (3600s)
      * Custom channels via `configure_channel(...)`
  - First-class `pause_for_upgrade` & `auto_resume`:
      * Snapshots pre-pause host fingerprint (`ls_bridge.json`, conversation_id, PID/signal).
      * Halts active polling cleanly without dropping burst state.
      * Watches for host restart (e.g. `ls_bridge.json` rotation / signal file) in the daemon loop
        and wakes the emissary thread within seconds with immediate catch-up (`catchup_pending=True`),
        eliminating the 59-minute hourly blind window.
  - Thread-safe `CadenceEventBus` backing both SSE streams and zero-token `wait` CLI blockers.
"""

from __future__ import annotations

import collections
import datetime as dt
import json
import os
import queue
import socket
import subprocess
import threading
import time
import urllib.request
import uuid
from pathlib import Path
from typing import Any

from .config import (
    ensure_private_dir,
    get_default_agent_board_bridge_path,
    get_default_config_dir,
    tighten_file_permissions,
)
from .identity import IdentityStore, utc_now_iso
from .roshi_ecosystem import notify_speech, post_agent_board_message, trigger_agent_board_restart_recovery
from .vault import EmissaryVault

HOURLY_SECONDS = 3600
DEFAULT_CHAT_OFFSETS: list[int] = [60 * i for i in range(1, 11)] + [900, 1200, 3000]
DEFAULT_EMAIL_OFFSETS: list[int] = [900, 1800, 2700, 3600]

_STATE_LOCK = threading.RLock()


def ts_to_iso(ts: float | None = None) -> str:
    """Convert epoch seconds to UTC ISO-8601 `Z` string."""
    t = time.time() if ts is None else float(ts)
    return dt.datetime.fromtimestamp(t, tz=dt.timezone.utc).isoformat().replace("+00:00", "Z")


def default_channels_state() -> dict[str, dict[str, Any]]:
    """Return clean, zero-PII default adaptive channel configs (`chat` and `email`)."""
    return {
        "chat": {
            "channel": "chat",
            "label": "Chat",
            "enabled": True,
            "account": "",
            "baseline_seconds": HOURLY_SECONDS,
            "burst_offsets": list(DEFAULT_CHAT_OFFSETS),
            "min_delay_seconds": 15,
            "last_check_ts": 0.0,
            "last_sent_ts": 0.0,
            "last_received_ts": 0.0,
            "burst_anchor_ts": 0.0,
            "burst_active": False,
            "catchup_pending": False,
            "probe_command": [],
            "probe_timeout_seconds": 90,
            "last_probe_ts": 0.0,
            "last_probe_ok_ts": 0.0,
            "consecutive_errors": 0,
            "last_error": "",
            "processed_message_ids": [],
        },
        "email": {
            "channel": "email",
            "label": "Email",
            "enabled": True,
            "account": "",
            "baseline_seconds": HOURLY_SECONDS,
            "burst_offsets": list(DEFAULT_EMAIL_OFFSETS),
            "min_delay_seconds": 15,
            "last_check_ts": 0.0,
            "last_sent_ts": 0.0,
            "last_received_ts": 0.0,
            "burst_anchor_ts": 0.0,
            "burst_active": False,
            "catchup_pending": False,
            "probe_command": [],
            "probe_timeout_seconds": 90,
            "last_probe_ts": 0.0,
            "last_probe_ok_ts": 0.0,
            "consecutive_errors": 0,
            "last_error": "",
            "processed_message_ids": [],
        },
    }


def default_watchdog_state() -> dict[str, Any]:
    """Return zero-PII default stall/blackout watchdog config & runtime state."""
    return {
        "enabled": True,
        "stall_threshold_seconds": 240,
        "escalation_threshold_seconds": 480,
        "repeat_cooldown_seconds": 600,
        "escalation_channel": "",
        "escalation_mention": "",
        "speech_alert_enabled": True,
        "spawn_fallback_enabled": True,
        "priority_spaces": [],
        "pending_inbound": {},
        "last_probe_summary": {},
        "last_watchdog_check_ts": 0.0,
    }


def default_upgrade_pause_state() -> dict[str, Any]:
    """Return default `upgrade_pause` control state."""
    return {
        "paused": False,
        "pause_id": "",
        "reason": "",
        "host_type": "antigravity",
        "paused_at_ts": 0.0,
        "paused_at_iso": "",
        "expected_downtime_seconds": 120,
        "ls_bridge_path": "",
        "pre_ls_address": "",
        "pre_env_ls_address": "",
        "pre_ls_updated_at": 0.0,
        "conversation_id": "",
        "resume_signal_file": "",
        "pre_paused_channels": [],
        "auto_resumed": False,
        "last_resumed_at_ts": 0.0,
        "last_resumed_at_iso": "",
        "last_resume_reason": "",
        "wake_dispatched_pause_id": "",
    }


class CadenceEventBus:
    """Thread-safe in-process pub/sub bus for SSE streams and zero-token wait callers."""

    def __init__(self, maxlen: int = 200) -> None:
        self._lock = threading.Lock()
        self._recent: collections.deque[dict[str, Any]] = collections.deque(maxlen=maxlen)
        self._subscribers: list[queue.Queue[dict[str, Any]]] = []

    def publish(self, event_type: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Publish an event to all active SSE/wait subscribers."""
        evt = {
            "event_id": f"evt_{uuid.uuid4().hex[:12]}",
            "event": event_type,
            "ts": time.time(),
            "iso": utc_now_iso(),
            "data": dict(payload or {}),
        }
        with self._lock:
            self._recent.append(evt)
            dead: list[queue.Queue[dict[str, Any]]] = []
            for q in self._subscribers:
                try:
                    q.put_nowait(evt)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                if q in self._subscribers:
                    self._subscribers.remove(q)
        return evt

    def subscribe(self) -> queue.Queue[dict[str, Any]]:
        """Create a dedicated event queue for a blocking listener."""
        q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=256)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[dict[str, Any]]) -> None:
        """Remove a closed listener queue."""
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def recent_events(self, limit: int = 25) -> list[dict[str, Any]]:
        """Return recent events most-recent-last."""
        with self._lock:
            items = list(self._recent)
        return items[-max(1, min(int(limit), 200)) :]


GLOBAL_EVENT_BUS = CadenceEventBus()


def _read_ls_bridge_info(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            return raw
    except Exception:
        pass
    return {}


def _probe_antigravity_ls_reachable(ls_address: str, csrf_token: str = "") -> bool:
    addr = (ls_address or "").strip()
    if not addr:
        return False
    host = addr.split(":", 1)[0].strip().lower()
    if host not in ("127.0.0.1", "localhost", "::1", "[::1]"):
        return False
    if csrf_token:
        req = urllib.request.Request(
            f"http://{addr}/product.v1.ConversationService/ListConversations",
            data=b'{"pageSize":1}',
            headers={
                "Content-Type": "application/json",
                "Connect-Protocol-Version": "1",
                "x-antigravity-csrf-token": csrf_token,
            },
            method="POST",
        )
        try:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with opener.open(req, timeout=1.0) as resp:
                return 200 <= resp.status < 300
        except Exception:
            return False
    try:
        port = int(addr.rsplit(":", 1)[1])
        with socket.create_connection((host.strip("[]"), port), timeout=0.4):
            return True
    except Exception:
        return False


def _format_burst_phase(channel_name: str, offsets: list[int], next_offset: int, remaining: int, elapsed: float) -> str:
    if offsets == DEFAULT_EMAIL_OFFSETS:
        return f"{channel_name}_15m_burst ({remaining} checks left)"
    if offsets == DEFAULT_CHAT_OFFSETS:
        if next_offset <= 600:
            return f"{channel_name}_1m_burst ({next_offset // 60}m / 10m)"
        if next_offset <= 1200:
            return f"{channel_name}_5m_burst ({next_offset // 60}m / 20m)"
        return f"{channel_name}_30m_cooldown (+50m final check)"
    return f"{channel_name}_burst_step (next +{next_offset}s, elapsed {int(round(elapsed))}s, {remaining} left)"


class CadenceEngine:
    """Persistent adaptive burst scheduler with pause-for-upgrade & zero-blind-window auto-resume."""

    def __init__(
        self,
        *,
        state_dir: Path | None = None,
        vault: EmissaryVault | None = None,
        identity_store: IdentityStore | None = None,
        event_bus: CadenceEventBus | None = None,
    ) -> None:
        self.state_dir = ensure_private_dir(Path(state_dir or get_default_config_dir()))
        self.state_path = self.state_dir / "cadence_state.json"
        self.vault = vault or EmissaryVault(config_dir=self.state_dir)
        self.identity = identity_store or IdentityStore(state_dir=self.state_dir)
        self.bus = event_bus or GLOBAL_EVENT_BUS

    def load_state(self) -> dict[str, Any]:
        """Load persisted cadence state or return clean default channels + pause state."""
        default: dict[str, Any] = {
            "version": 1,
            "conversation_id": os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "").strip(),
            "channels": default_channels_state(),
            "upgrade_pause": default_upgrade_pause_state(),
            "watchdog": default_watchdog_state(),
            "updated_at": utc_now_iso(),
        }
        if not self.state_path.is_file():
            return default
        try:
            raw = json.loads(self.state_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return default
            if raw.get("conversation_id"):
                default["conversation_id"] = str(raw["conversation_id"])
            raw_ch = raw.get("channels")
            if isinstance(raw_ch, dict):
                for ch_name, ch_val in raw_ch.items():
                    if not isinstance(ch_val, dict):
                        continue
                    base = default["channels"].get(
                        ch_name,
                        {
                            "channel": ch_name,
                            "label": ch_name.replace("_", " ").title(),
                            "enabled": True,
                            "account": "",
                            "baseline_seconds": HOURLY_SECONDS,
                            "burst_offsets": list(DEFAULT_CHAT_OFFSETS),
                            "min_delay_seconds": 15,
                            "last_check_ts": 0.0,
                            "last_sent_ts": 0.0,
                            "last_received_ts": 0.0,
                            "burst_anchor_ts": 0.0,
                            "burst_active": False,
                            "catchup_pending": False,
                            "probe_command": [],
                            "probe_timeout_seconds": 90,
                            "last_probe_ts": 0.0,
                            "last_probe_ok_ts": 0.0,
                            "consecutive_errors": 0,
                            "last_error": "",
                            "processed_message_ids": [],
                        },
                    )
                    merged = dict(base)
                    merged.update(ch_val)
                    default["channels"][ch_name] = merged
            raw_up = raw.get("upgrade_pause")
            if isinstance(raw_up, dict):
                default["upgrade_pause"].update(raw_up)
            raw_wd = raw.get("watchdog")
            if isinstance(raw_wd, dict):
                default["watchdog"].update(raw_wd)
                if not isinstance(default["watchdog"].get("pending_inbound"), dict):
                    default["watchdog"]["pending_inbound"] = {}
            if raw.get("updated_at"):
                default["updated_at"] = str(raw["updated_at"])
            return default
        except Exception:
            return default

    def save_state(self, state: dict[str, Any]) -> dict[str, Any]:
        """Atomically persist `cadence_state.json` (bounding processed ID caches)."""
        with _STATE_LOCK:
            for ch_val in (state.get("channels") or {}).values():
                if isinstance(ch_val, dict):
                    ids = ch_val.get("processed_message_ids") or []
                    if len(ids) > 2000:
                        ch_val["processed_message_ids"] = ids[-2000:]
            state["updated_at"] = utc_now_iso()
            tmp = self.state_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(state, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            tighten_file_permissions(tmp)
            tmp.replace(self.state_path)
            tighten_file_permissions(self.state_path)
            return state

    def _compute_channel_schedule(
        self,
        ch_name: str,
        ch_state: dict[str, Any],
        now_ts: float,
        *,
        paused: bool,
    ) -> dict[str, Any]:
        baseline = max(30, int(ch_state.get("baseline_seconds") or HOURLY_SECONDS))
        offsets = sorted({int(x) for x in (ch_state.get("burst_offsets") or []) if int(x) > 0})
        min_delay = max(1, int(ch_state.get("min_delay_seconds") or 15))
        enabled = bool(ch_state.get("enabled", True))

        if not enabled:
            return {
                "channel": ch_name,
                "enabled": False,
                "mode": "disabled",
                "phase": "disabled",
                "next_delay_seconds": baseline,
                "next_due_ts": 0.0,
                "remaining_burst_checks": 0,
            }

        if paused:
            return {
                "channel": ch_name,
                "enabled": True,
                "mode": "paused_for_upgrade",
                "phase": "paused_for_upgrade",
                "next_delay_seconds": 0,
                "next_due_ts": 0.0,
                "remaining_burst_checks": len(offsets) if ch_state.get("burst_active") else 0,
            }

        if bool(ch_state.get("catchup_pending")):
            return {
                "channel": ch_name,
                "enabled": True,
                "mode": "catchup",
                "phase": f"{ch_name}_post_upgrade_catchup",
                "next_delay_seconds": 0,
                "next_due_ts": now_ts,
                "remaining_burst_checks": len(offsets) if ch_state.get("burst_active") else 0,
                "catchup_pending": True,
            }

        anchor = float(ch_state.get("burst_anchor_ts") or 0.0)
        active = bool(ch_state.get("burst_active")) and anchor > 0.0 and bool(offsets)
        if not active:
            last_chk = float(ch_state.get("last_check_ts") or 0.0)
            due_ts = (last_chk + baseline) if last_chk > 0 else (now_ts + baseline)
            delay = max(0, int(round(due_ts - now_ts)))
            return {
                "channel": ch_name,
                "enabled": True,
                "mode": "hourly" if baseline == HOURLY_SECONDS else "baseline",
                "phase": "hourly_baseline" if baseline == HOURLY_SECONDS else "baseline",
                "next_delay_seconds": delay or baseline,
                "next_due_ts": due_ts if delay > 0 else (now_ts + baseline),
                "remaining_burst_checks": 0,
            }

        elapsed = max(0.0, now_ts - anchor)
        next_offset: int | None = None
        remaining = 0
        for idx, off in enumerate(offsets):
            if off > elapsed + 2.0:
                next_offset = off
                remaining = len(offsets) - idx
                break

        if next_offset is None:
            ch_state["burst_active"] = False
            return {
                "channel": ch_name,
                "enabled": True,
                "mode": "hourly" if baseline == HOURLY_SECONDS else "baseline",
                "phase": "returned_to_hourly",
                "next_delay_seconds": baseline,
                "next_due_ts": now_ts + baseline,
                "remaining_burst_checks": 0,
            }

        delay = max(min_delay, int(round(next_offset - elapsed)))
        phase = _format_burst_phase(ch_name, offsets, next_offset, remaining, elapsed)
        return {
            "channel": ch_name,
            "enabled": True,
            "mode": "burst",
            "phase": phase,
            "next_delay_seconds": delay,
            "next_due_ts": anchor + next_offset,
            "remaining_burst_checks": remaining,
            "elapsed_since_trigger_seconds": round(elapsed, 1),
        }

    def compute_plan(self, *, now_ts: float | None = None, persist: bool = True) -> dict[str, Any]:
        """Compute the next adaptive check plan across all registered channels."""
        ident = self.identity.load()
        emancipated = bool(ident.get("emancipated_agent", False))
        t = time.time() if now_ts is None else float(now_ts)
        with _STATE_LOCK:
            state = self.load_state()
            up = state["upgrade_pause"]
            paused = bool(up.get("paused", False))
            per_channel: dict[str, Any] = {}
            for ch_name, ch_state in state["channels"].items():
                per_channel[ch_name] = self._compute_channel_schedule(ch_name, ch_state, t, paused=paused)
            if persist:
                self.save_state(state)

        if not emancipated:
            return {
                "status": "not_emancipated",
                "emancipated_agent": False,
                "polling_allowed": False,
                "now_iso": ts_to_iso(t),
                "mode": "gated_off",
                "use_short_timer": False,
                "next_delay_seconds": HOURLY_SECONDS,
                "channels_to_check": [],
                "channels": per_channel,
                "upgrade_pause": up,
                "instruction": "Non-emancipated thread: external polling and burst loops are disabled.",
            }

        if paused:
            return {
                "status": "paused_for_upgrade",
                "emancipated_agent": True,
                "polling_allowed": False,
                "now_iso": ts_to_iso(t),
                "mode": "paused_for_upgrade",
                "use_short_timer": False,
                "next_delay_seconds": 0,
                "channels_to_check": [],
                "channels": per_channel,
                "upgrade_pause": up,
                "instruction": "Paused for upgrade. Daemon restart watcher will auto-resume immediately when host returns.",
            }

        enabled_plans = [p for p in per_channel.values() if p.get("enabled")]
        catchup_channels = [p["channel"] for p in enabled_plans if p.get("mode") == "catchup"]
        if catchup_channels:
            return {
                "status": "ok",
                "emancipated_agent": True,
                "polling_allowed": True,
                "now_iso": ts_to_iso(t),
                "mode": "catchup",
                "use_short_timer": True,
                "catchup_immediately": True,
                "next_delay_seconds": 0,
                "next_due_iso": ts_to_iso(t),
                "channels_to_check": catchup_channels,
                "channels": per_channel,
                "upgrade_pause": up,
                "instruction": (
                    f"Run immediate post-upgrade catch-up check for {', '.join(catchup_channels)} "
                    "and record results via manage_cadence(action='record_event', kind='check')."
                ),
            }

        burst_plans = [p for p in enabled_plans if p.get("mode") == "burst"]
        if not burst_plans:
            return {
                "status": "ok",
                "emancipated_agent": True,
                "polling_allowed": True,
                "now_iso": ts_to_iso(t),
                "mode": "hourly",
                "use_short_timer": False,
                "next_delay_seconds": min((p["next_delay_seconds"] for p in enabled_plans), default=HOURLY_SECONDS),
                "channels_to_check": [p["channel"] for p in enabled_plans],
                "channels": per_channel,
                "upgrade_pause": up,
                "instruction": "All channels are in baseline/hourly cadence. Wait for baseline interval or SSE wake.",
            }

        next_delay = min(int(p["next_delay_seconds"]) for p in burst_plans)
        due_channels = [p["channel"] for p in burst_plans if int(p["next_delay_seconds"]) <= next_delay + 10]
        return {
            "status": "ok",
            "emancipated_agent": True,
            "polling_allowed": True,
            "now_iso": ts_to_iso(t),
            "mode": "burst",
            "use_short_timer": True,
            "next_delay_seconds": next_delay,
            "next_due_iso": ts_to_iso(t + next_delay),
            "channels_to_check": due_channels,
            "channels": per_channel,
            "upgrade_pause": up,
            "instruction": (
                f"Burst active for {', '.join(due_channels)} (next check in {next_delay}s). "
                "Use zero-token `emissary wait` or daemon SSE stream to wake only on unseen activity."
            ),
        }

    def configure_channel(
        self,
        *,
        channel: str,
        label: str = "",
        account: str = "",
        burst_offsets: list[int] | None = None,
        baseline_seconds: int | None = None,
        min_delay_seconds: int | None = None,
        enabled: bool | None = None,
        probe_command: list[str] | None = None,
        probe_timeout_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Register or update an adaptive channel configuration."""
        ch = (channel or "").strip().lower()
        if not ch:
            raise ValueError("channel name is required.")
        with _STATE_LOCK:
            state = self.load_state()
            existing = state["channels"].get(
                ch,
                {
                    "channel": ch,
                    "label": label or ch.replace("_", " ").title(),
                    "enabled": True,
                    "account": "",
                    "baseline_seconds": HOURLY_SECONDS,
                    "burst_offsets": list(DEFAULT_CHAT_OFFSETS),
                    "min_delay_seconds": 15,
                    "last_check_ts": 0.0,
                    "last_sent_ts": 0.0,
                    "last_received_ts": 0.0,
                    "burst_anchor_ts": 0.0,
                    "burst_active": False,
                    "catchup_pending": False,
                    "probe_command": [],
                    "probe_timeout_seconds": 90,
                    "processed_message_ids": [],
                },
            )
            if label.strip():
                existing["label"] = label.strip()
            if account.strip():
                existing["account"] = account.strip()
            if burst_offsets is not None:
                existing["burst_offsets"] = sorted({int(x) for x in burst_offsets if int(x) > 0})
            if baseline_seconds is not None:
                existing["baseline_seconds"] = max(30, int(baseline_seconds))
            if min_delay_seconds is not None:
                existing["min_delay_seconds"] = max(1, int(min_delay_seconds))
            if enabled is not None:
                existing["enabled"] = bool(enabled)
            if probe_command is not None:
                existing["probe_command"] = [str(x) for x in probe_command if str(x).strip()]
            if probe_timeout_seconds is not None:
                existing["probe_timeout_seconds"] = max(15, int(probe_timeout_seconds))
            state["channels"][ch] = existing
            self.save_state(state)
            return existing

    def record_event(
        self,
        *,
        channel: str,
        kind: str,
        message_id: str = "",
        note: str = "",
        ts: float | None = None,
    ) -> dict[str, Any]:
        """Record a `check`, `sent`, or `received` event and return updated schedule plan."""
        self.identity.require_emancipated(f"cadence.record_event({channel}, {kind})")
        ch = (channel or "").strip().lower()
        k = (kind or "").strip().lower()
        if k not in ("check", "sent", "received"):
            raise ValueError(f"Unsupported cadence event kind '{kind}'. Expected check, sent, or received.")
        now_ts = time.time() if ts is None or float(ts) <= 0 else float(ts)

        with _STATE_LOCK:
            state = self.load_state()
            if ch not in state["channels"]:
                self.configure_channel(channel=ch)
                state = self.load_state()
            ch_state = state["channels"][ch]
            # Monotonic timestamp guard: recording a historical message (--ts in the past)
            # must NEVER regress active burst anchors or last_check/last_sent/last_received timestamps.
            prev_check = float(ch_state.get("last_check_ts") or 0.0)
            prev_sent = float(ch_state.get("last_sent_ts") or 0.0)
            prev_recv = float(ch_state.get("last_received_ts") or 0.0)
            prev_anchor = float(ch_state.get("burst_anchor_ts") or 0.0)
            is_historical = bool(ts is not None and float(ts) > 0 and prev_check > 0 and now_ts + 5.0 < prev_check)

            if not is_historical:
                ch_state["last_check_ts"] = max(prev_check, now_ts)
                ch_state["catchup_pending"] = False
                if k == "sent":
                    ch_state["last_sent_ts"] = max(prev_sent, now_ts)
                    ch_state["burst_anchor_ts"] = max(prev_anchor, now_ts)
                    ch_state["burst_active"] = True
                elif k == "received":
                    ch_state["last_received_ts"] = max(prev_recv, now_ts)
                    ch_state["burst_anchor_ts"] = max(prev_anchor, now_ts)
                    ch_state["burst_active"] = True
            if message_id.strip():
                ids = ch_state.setdefault("processed_message_ids", [])
                if message_id.strip() not in ids:
                    ids.append(message_id.strip())
            if k == "sent" and not is_historical:
                pending = (state.get("watchdog") or {}).get("pending_inbound")
                if isinstance(pending, dict) and pending:
                    msg_space = message_id.strip().split("/messages/", 1)[0] if "/messages/" in message_id else ""
                    to_clear = []
                    for pkey, pval in pending.items():
                        if not isinstance(pval, dict):
                            continue
                        if str(pval.get("channel") or "") != ch:
                            continue
                        if msg_space and str(pval.get("space_id") or "") and str(pval.get("space_id")) != msg_space:
                            continue
                        to_clear.append(pkey)
                    for pkey in to_clear:
                        pending.pop(pkey, None)
            self.save_state(state)

        effective_now = max(prev_check, now_ts) if is_historical else now_ts
        plan = self.compute_plan(now_ts=effective_now, persist=True)
        self.vault.record_cadence_event(
            channel=ch,
            kind=k,
            message_id=message_id.strip(),
            note=note.strip(),
            next_mode=str(plan.get("mode") or ""),
            next_delay_seconds=int(plan.get("next_delay_seconds") or 0),
            occurred_at=ts_to_iso(now_ts),
        )
        if k in ("sent", "received"):
            self.bus.publish(
                "NEW_ACTIVITY" if k == "received" else "OUTBOUND_ACTIVITY",
                {"channel": ch, "kind": k, "message_id": message_id.strip(), "plan_mode": plan["mode"]},
            )
        return plan

    def is_seen(self, *, channel: str, message_id: str) -> dict[str, Any]:
        """Check whether `message_id` has already been recorded on `channel`."""
        ch = (channel or "").strip().lower()
        state = self.load_state()
        ids = (state.get("channels", {}).get(ch) or {}).get("processed_message_ids", [])
        return {"channel": ch, "message_id": message_id, "seen": message_id in ids}

    def set_conversation_target(self, conversation_id: str) -> dict[str, Any]:
        """Store the host Antigravity conversation ID for post-upgrade wakeup routing."""
        with _STATE_LOCK:
            state = self.load_state()
            state["conversation_id"] = conversation_id.strip()
            if state["upgrade_pause"].get("paused"):
                state["upgrade_pause"]["conversation_id"] = conversation_id.strip()
            self.save_state(state)
        return {"conversation_id": conversation_id.strip()}

    # ── Zero-Blind-Window Pause for Upgrade & Auto-Resume ─────────────────────

    def pause_for_upgrade(
        self,
        *,
        reason: str = "Planned host upgrade/restart",
        expected_downtime_seconds: int = 120,
        host_type: str = "antigravity",
        ls_bridge_path: str = "",
        conversation_id: str = "",
        resume_signal_file: str = "",
        now_ts: float | None = None,
    ) -> dict[str, Any]:
        """Halt active polling cleanly, snapshot host fingerprint, and arm zero-blind-window auto-resume."""
        ident = self.identity.require_emancipated("cadence.pause_for_upgrade")
        t = time.time() if now_ts is None else float(now_ts)
        bridge_path = Path(ls_bridge_path.strip()).expanduser() if ls_bridge_path.strip() else get_default_agent_board_bridge_path()
        snap = _read_ls_bridge_info(bridge_path)
        pre_bridge_addr = str(snap.get("ls_address") or "").strip()
        pre_env_addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
        pre_upd = float(snap.get("updated_at") or 0.0)

        with _STATE_LOCK:
            state = self.load_state()
            cid = conversation_id.strip() or str(state.get("conversation_id") or os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "")).strip()
            if cid:
                state["conversation_id"] = cid
            bursting = [ch for ch, cs in state["channels"].items() if cs.get("burst_active")]
            pause_id = f"upg_{uuid.uuid4().hex[:10]}"
            state["upgrade_pause"] = {
                "paused": True,
                "pause_id": pause_id,
                "reason": reason.strip() or "Planned host upgrade/restart",
                "host_type": (host_type or "antigravity").strip().lower(),
                "paused_at_ts": t,
                "paused_at_iso": ts_to_iso(t),
                "expected_downtime_seconds": max(10, int(expected_downtime_seconds or 120)),
                "ls_bridge_path": str(bridge_path),
                "pre_ls_address": pre_bridge_addr,
                "pre_env_ls_address": pre_env_addr,
                "pre_ls_updated_at": pre_upd,
                "conversation_id": cid,
                "resume_signal_file": resume_signal_file.strip(),
                "pre_paused_channels": bursting,
                "auto_resumed": False,
                "last_resumed_at_ts": float(state["upgrade_pause"].get("last_resumed_at_ts") or 0.0),
                "last_resumed_at_iso": str(state["upgrade_pause"].get("last_resumed_at_iso") or ""),
                "last_resume_reason": "",
                "wake_dispatched_pause_id": "",
            }
            self.save_state(state)

        self.vault.record_cadence_event(
            channel="system",
            kind="pause_for_upgrade",
            message_id=pause_id,
            note=reason.strip(),
            next_mode="paused_for_upgrade",
            next_delay_seconds=0,
            occurred_at=ts_to_iso(t),
        )
        self.bus.publish(
            "PAUSE_FOR_UPGRADE",
            {
                "pause_id": pause_id,
                "emissary_name": ident.get("name") or "",
                "reason": reason.strip(),
                "host_type": host_type,
                "pre_ls_address": pre_bridge_addr or pre_env_addr,
                "conversation_id": cid,
            },
        )
        return {
            "status": "paused_for_upgrade",
            "pause_id": pause_id,
            "upgrade_pause": state["upgrade_pause"],
            "plan": self.compute_plan(now_ts=t, persist=False),
        }

    def detect_upgrade_restart(self, *, probe_loopback: bool = True, now_ts: float | None = None) -> dict[str, Any]:
        """Inspect host restart signals (`ls_bridge.json` rotation, env address change, or signal file)."""
        t = time.time() if now_ts is None else float(now_ts)
        state = self.load_state()
        up = state.get("upgrade_pause") or {}
        if not up.get("paused"):
            return {"paused": False, "restarted": False, "reason": "not_paused"}

        paused_at = float(up.get("paused_at_ts") or 0.0)
        pre_addr = str(up.get("pre_ls_address") or "").strip()
        pre_env_addr = str(up.get("pre_env_ls_address") or "").strip()
        pre_upd = float(up.get("pre_ls_updated_at") or 0.0)

        # 1. Custom signal file (great for Hermes / systemd / launcher hooks)
        sig_raw = str(up.get("resume_signal_file") or "").strip()
        if sig_raw:
            sig_path = Path(sig_raw).expanduser()
            if sig_path.is_file():
                try:
                    if sig_path.stat().st_mtime >= paused_at - 1.0:
                        return {"paused": True, "restarted": True, "trigger": "resume_signal_file", "signal_file": str(sig_path)}
                except OSError:
                    pass

        # 2. Current process env ANTIGRAVITY_LS_ADDRESS rotation
        env_addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "").strip()
        env_tok = os.environ.get("ANTIGRAVITY_CSRF_TOKEN", "").strip()
        if env_addr and pre_env_addr and env_addr != pre_env_addr:
            if not probe_loopback or _probe_antigravity_ls_reachable(env_addr, env_tok):
                return {"paused": True, "restarted": True, "trigger": "env_ls_address_rotated", "new_ls_address": env_addr}

        # 3. Persisted Agent Board `ls_bridge.json` rotation or fresh timestamp after pause
        bridge_raw = str(up.get("ls_bridge_path") or "").strip()
        bridge_path = Path(bridge_raw).expanduser() if bridge_raw else get_default_agent_board_bridge_path()
        snap = _read_ls_bridge_info(bridge_path)
        new_addr = str(snap.get("ls_address") or "").strip()
        new_tok = str(snap.get("csrf_token") or "").strip()
        new_upd = float(snap.get("updated_at") or 0.0)

        addr_changed = bool(new_addr and new_addr != pre_addr)
        timestamp_advanced = bool(new_addr and new_upd > max(pre_upd, paused_at))
        if addr_changed or timestamp_advanced:
            if not probe_loopback or _probe_antigravity_ls_reachable(new_addr, new_tok):
                return {
                    "paused": True,
                    "restarted": True,
                    "trigger": "ls_bridge_rotated" if addr_changed else "ls_bridge_refreshed",
                    "new_ls_address": new_addr,
                    "csrf_token": new_tok,
                    "updated_at": new_upd,
                }

        return {
            "paused": True,
            "restarted": False,
            "elapsed_paused_seconds": round(max(0.0, t - paused_at), 1),
            "reason": "waiting_for_host_restart",
        }

    def resume_from_upgrade(
        self,
        *,
        trigger: str = "manual_resume",
        dispatch_wake: bool = True,
        new_ls_address: str = "",
        csrf_token: str = "",
        now_ts: float | None = None,
    ) -> dict[str, Any]:
        """Resume cadence immediately with post-upgrade catch-up & single-shot thread wakeup."""
        self.identity.require_emancipated("cadence.resume")
        t = time.time() if now_ts is None else float(now_ts)
        with _STATE_LOCK:
            state = self.load_state()
            up = state["upgrade_pause"]
            pause_id = str(up.get("pause_id") or "")
            was_paused = bool(up.get("paused", False))
            already_woken = bool(pause_id and up.get("wake_dispatched_pause_id") == pause_id)

            up["paused"] = False
            up["auto_resumed"] = True
            up["last_resumed_at_ts"] = t
            up["last_resumed_at_iso"] = ts_to_iso(t)
            up["last_resume_reason"] = trigger
            if dispatch_wake and pause_id:
                up["wake_dispatched_pause_id"] = pause_id

            # Eliminate the 59-minute blind window: mark enabled channels for immediate catch-up
            for ch_name, ch_state in state["channels"].items():
                if ch_state.get("enabled", True):
                    ch_state["catchup_pending"] = True
                    if ch_name in (up.get("pre_paused_channels") or []) and ch_state.get("burst_anchor_ts"):
                        # Re-anchor interrupted burst smoothly across downtime
                        downtime = max(0.0, t - float(up.get("paused_at_ts") or t))
                        ch_state["burst_anchor_ts"] = float(ch_state["burst_anchor_ts"]) + downtime
                        ch_state["burst_active"] = True
            self.save_state(state)

        self.vault.record_cadence_event(
            channel="system",
            kind="auto_resume" if trigger != "manual_resume" else "manual_resume",
            message_id=pause_id,
            note=f"Resumed via {trigger}; catch-up armed immediately",
            next_mode="catchup",
            next_delay_seconds=0,
            occurred_at=ts_to_iso(t),
        )

        wake_res: dict[str, Any] = {"dispatched": False, "already_woken": already_woken}
        if dispatch_wake and not already_woken:
            evt = self.bus.publish(
                "AUTO_RESUME",
                {
                    "pause_id": pause_id,
                    "trigger": trigger,
                    "was_paused": was_paused,
                    "catchup_immediately": True,
                    "conversation_id": str(up.get("conversation_id") or ""),
                },
            )
            wake_res["sse_event_id"] = evt["event_id"]
            wake_res["dispatched"] = True

            # Optional Antigravity / Agent Board wake (best-effort, non-blocking, gracefully degrades standalone)
            cid = str(up.get("conversation_id") or "").strip()
            if cid:
                board_msg = post_agent_board_message(
                    scope="dm",
                    recipient_id=cid,
                    subject="Emissary Auto-Resume After Upgrade",
                    body=(
                        f"Host restart detected ({trigger}). Upgrade pause {pause_id or 'active'} cleared "
                        "with immediate catch-up armed across active channels (zero blind window)."
                    ),
                    priority="high",
                    wake_policy="wake_standby",
                )
                wake_res["agent_board_dm"] = board_msg
                if new_ls_address:
                    wake_res["agent_board_restart"] = trigger_agent_board_restart_recovery(
                        agent_id=cid,
                        ls_address=new_ls_address,
                        csrf_token=csrf_token,
                    )

        plan = self.compute_plan(now_ts=t, persist=False)
        return {
            "status": "resumed",
            "pause_id": pause_id,
            "trigger": trigger,
            "catchup_immediately": True,
            "wake": wake_res,
            "upgrade_pause": state["upgrade_pause"],
            "plan": plan,
        }

    def check_upgrade_watcher_tick(self, *, probe_loopback: bool = True, now_ts: float | None = None) -> dict[str, Any] | None:
        """Called by the background daemon every ~1.5s to auto-resume immediately on host restart."""
        if not self.identity.is_emancipated():
            return None
        det = self.detect_upgrade_restart(probe_loopback=probe_loopback, now_ts=now_ts)
        if det.get("restarted"):
            return self.resume_from_upgrade(
                trigger=str(det.get("trigger") or "auto_resume"),
                dispatch_wake=True,
                new_ls_address=str(det.get("new_ls_address") or ""),
                csrf_token=str(det.get("csrf_token") or ""),
                now_ts=now_ts,
            )
        return None

    # ── Daemon-Owned Adaptive Probe Runner & Stall/Blackout Watchdog ──────────

    def configure_watchdog(
        self,
        *,
        enabled: bool | None = None,
        stall_threshold_seconds: int | None = None,
        escalation_threshold_seconds: int | None = None,
        repeat_cooldown_seconds: int | None = None,
        escalation_channel: str | None = None,
        escalation_mention: str | None = None,
        speech_alert_enabled: bool | None = None,
        spawn_fallback_enabled: bool | None = None,
        priority_spaces: list[str] | None = None,
    ) -> dict[str, Any]:
        """Configure the unanswered-message stall & blackout watchdog (stored privately in runtime state)."""
        with _STATE_LOCK:
            state = self.load_state()
            wd = state.setdefault("watchdog", default_watchdog_state())
            if enabled is not None:
                wd["enabled"] = bool(enabled)
            if stall_threshold_seconds is not None:
                wd["stall_threshold_seconds"] = max(30, int(stall_threshold_seconds))
            if escalation_threshold_seconds is not None:
                wd["escalation_threshold_seconds"] = max(60, int(escalation_threshold_seconds))
            if repeat_cooldown_seconds is not None:
                wd["repeat_cooldown_seconds"] = max(30, int(repeat_cooldown_seconds))
            if escalation_channel is not None:
                wd["escalation_channel"] = escalation_channel.strip()
            if escalation_mention is not None:
                wd["escalation_mention"] = escalation_mention.strip()
            if speech_alert_enabled is not None:
                wd["speech_alert_enabled"] = bool(speech_alert_enabled)
            if spawn_fallback_enabled is not None:
                wd["spawn_fallback_enabled"] = bool(spawn_fallback_enabled)
            if priority_spaces is not None:
                wd["priority_spaces"] = [str(s).strip() for s in priority_spaces if str(s).strip()]
            self.save_state(state)
            return dict(wd)

    def get_watchdog_status(self, *, now_ts: float | None = None) -> dict[str, Any]:
        """Return current stall watchdog configuration, pending unanswered inbound items, and channel probe health."""
        t = time.time() if now_ts is None else float(now_ts)
        state = self.load_state()
        wd = state.get("watchdog") or default_watchdog_state()
        pending_list: list[dict[str, Any]] = []
        for pkey, item in (wd.get("pending_inbound") or {}).items():
            if not isinstance(item, dict):
                continue
            det_ts = float(item.get("detected_at_ts") or t)
            age_s = max(0.0, round(t - det_ts, 1))
            pending_list.append(
                {
                    "key": pkey,
                    **item,
                    "unanswered_seconds": age_s,
                    "stalled": age_s >= float(wd.get("stall_threshold_seconds") or 240),
                }
            )
        channels_health: dict[str, Any] = {}
        for ch_name, ch_val in (state.get("channels") or {}).items():
            if not isinstance(ch_val, dict):
                continue
            lp = float(ch_val.get("last_probe_ts") or 0.0)
            lpok = float(ch_val.get("last_probe_ok_ts") or 0.0)
            channels_health[ch_name] = {
                "enabled": bool(ch_val.get("enabled", True)),
                "has_probe": bool(ch_val.get("probe_command")),
                "baseline_seconds": int(ch_val.get("baseline_seconds") or HOURLY_SECONDS),
                "burst_active": bool(ch_val.get("burst_active")),
                "last_probe_iso": ts_to_iso(lp) if lp > 0 else "",
                "last_probe_ok_iso": ts_to_iso(lpok) if lpok > 0 else "",
                "consecutive_errors": int(ch_val.get("consecutive_errors") or 0),
                "last_error": str(ch_val.get("last_error") or ""),
            }
        return {
            "enabled": bool(wd.get("enabled", True)),
            "conversation_id": str(state.get("conversation_id") or ""),
            "stall_threshold_seconds": int(wd.get("stall_threshold_seconds") or 240),
            "escalation_threshold_seconds": int(wd.get("escalation_threshold_seconds") or 480),
            "repeat_cooldown_seconds": int(wd.get("repeat_cooldown_seconds") or 600),
            "escalation_channel": str(wd.get("escalation_channel") or ""),
            "speech_alert_enabled": bool(wd.get("speech_alert_enabled", True)),
            "spawn_fallback_enabled": bool(wd.get("spawn_fallback_enabled", True)),
            "pending_count": len(pending_list),
            "pending_inbound": pending_list,
            "channels": channels_health,
            "last_probe_summary": wd.get("last_probe_summary") or {},
        }

    @staticmethod
    def _is_channel_probe_due(ch_state: dict[str, Any], now_ts: float, *, force: bool = False) -> bool:
        """Determine whether a configured channel probe should execute on this daemon tick."""
        if not ch_state.get("enabled", True):
            return False
        if not ch_state.get("probe_command"):
            return False
        if force or bool(ch_state.get("catchup_pending")):
            return True

        last_probe = float(ch_state.get("last_probe_ts") or 0.0)
        consec_err = int(ch_state.get("consecutive_errors") or 0)
        if consec_err > 0 and last_probe > 0:
            backoff = min(300.0, 30.0 * consec_err)
            if (now_ts - last_probe) < backoff:
                return False

        baseline = max(30, int(ch_state.get("baseline_seconds") or HOURLY_SECONDS))
        offsets = sorted({int(x) for x in (ch_state.get("burst_offsets") or []) if int(x) > 0})
        anchor = float(ch_state.get("burst_anchor_ts") or 0.0)
        active = bool(ch_state.get("burst_active")) and anchor > 0.0 and bool(offsets)

        if active:
            elapsed = max(0.0, now_ts - anchor)
            due_checkpoint = 0.0
            for off in offsets:
                if off <= elapsed + 1.0:
                    due_checkpoint = anchor + float(off)
                else:
                    break
            if due_checkpoint > 0.0 and last_probe < due_checkpoint:
                return True
            if elapsed > float(offsets[-1]) + 2.0:
                return last_probe <= 0.0 or (now_ts - last_probe) >= baseline
            return False

        return last_probe <= 0.0 or (now_ts - last_probe) >= baseline

    def run_due_probes_tick(
        self,
        *,
        now_ts: float | None = None,
        force: bool = False,
        channel_filter: str = "",
    ) -> dict[str, Any]:
        """Execute any due channel probe commands in the standalone daemon & update cadence + watchdog state."""
        if not self.identity.is_emancipated():
            return {"status": "not_emancipated", "probed": []}

        t = time.time() if now_ts is None else float(now_ts)
        state = self.load_state()
        if bool((state.get("upgrade_pause") or {}).get("paused")):
            return {"status": "paused_for_upgrade", "probed": []}

        due_channels: list[tuple[str, list[str], float]] = []
        target_ch = channel_filter.strip().lower()
        for ch_name, ch_state in (state.get("channels") or {}).items():
            if target_ch and ch_name != target_ch:
                continue
            if not isinstance(ch_state, dict):
                continue
            if self._is_channel_probe_due(ch_state, t, force=force):
                cmd = [str(x) for x in (ch_state.get("probe_command") or []) if str(x).strip()]
                timeout_s = max(15.0, float(ch_state.get("probe_timeout_seconds") or 90.0))
                if cmd:
                    due_channels.append((ch_name, cmd, timeout_s))

        if not due_channels:
            return {"status": "idle", "probed": []}

        probed_results: list[dict[str, Any]] = []
        for ch_name, cmd, timeout_s in due_channels:
            probe_out = _run_probe_command(cmd, timeout=timeout_s)
            run_ts = time.time() if now_ts is None else float(now_ts)

            if not isinstance(probe_out, dict) or probe_out.get("status") == "error":
                err_msg = (
                    str(probe_out.get("error") or "probe_returned_error")
                    if isinstance(probe_out, dict)
                    else "probe_failed_or_invalid_json"
                )
                with _STATE_LOCK:
                    st = self.load_state()
                    cs = st["channels"].get(ch_name)
                    if isinstance(cs, dict):
                        cs["last_probe_ts"] = run_ts
                        cs["consecutive_errors"] = int(cs.get("consecutive_errors") or 0) + 1
                        cs["last_error"] = err_msg[:400]
                        self.save_state(st)
                self.bus.publish("PROBE_ERROR", {"channel": ch_name, "error": err_msg[:200]})
                probed_results.append({"channel": ch_name, "status": "error", "error": err_msg[:200]})
                continue

            unseen_incoming = [
                item for item in (probe_out.get("unseen_incoming") or []) if isinstance(item, dict)
            ]
            unanswered_inbound = [
                item for item in (probe_out.get("unanswered_inbound") or []) if isinstance(item, dict)
            ]
            replied_spaces = {str(s).strip() for s in (probe_out.get("replied_spaces") or []) if str(s).strip()}
            new_activity = bool(
                probe_out.get("new_activity")
                or probe_out.get("any_changed")
                or probe_out.get("unseen_ids")
                or unseen_incoming
            )

            with _STATE_LOCK:
                st = self.load_state()
                cs = st["channels"].get(ch_name)
                if isinstance(cs, dict):
                    cs["last_probe_ts"] = run_ts
                    cs["last_probe_ok_ts"] = run_ts
                    cs["consecutive_errors"] = 0
                    cs["last_error"] = ""
                    offsets = sorted({int(x) for x in (cs.get("burst_offsets") or []) if int(x) > 0})
                    anchor = float(cs.get("burst_anchor_ts") or 0.0)
                    if cs.get("burst_active") and offsets and anchor > 0 and (run_ts - anchor) > float(offsets[-1]) + 2.0:
                        cs["burst_active"] = False
                wd = st.setdefault("watchdog", default_watchdog_state())
                pending = wd.setdefault("pending_inbound", {})
                for pkey in list(pending.keys()):
                    pval = pending.get(pkey)
                    if isinstance(pval, dict) and str(pval.get("channel") or "") == ch_name:
                        sid = str(pval.get("space_id") or "")
                        if sid and sid in replied_spaces:
                            pending.pop(pkey, None)
                for item in unanswered_inbound:
                    sid = str(item.get("space_id") or "").strip()
                    mid = str(item.get("message_id") or "").strip()
                    if not sid and not mid:
                        continue
                    pkey = f"{ch_name}::{sid or mid}"
                    existing = pending.get(pkey) if isinstance(pending.get(pkey), dict) else None
                    msg_ts = float(item.get("message_ts") or 0.0)
                    if existing and existing.get("message_id") == mid:
                        det_ts = float(existing.get("detected_at_ts") or run_ts)
                        last_alert_ts = float(existing.get("last_alert_ts") or 0.0)
                        alert_count = int(existing.get("alert_count") or 0)
                        escalated_at_ts = float(existing.get("escalated_at_ts") or 0.0)
                    else:
                        det_ts = msg_ts if (msg_ts > 0 and (run_ts - msg_ts) <= 3600) else run_ts
                        last_alert_ts = 0.0
                        alert_count = 0
                        escalated_at_ts = 0.0
                    pending[pkey] = {
                        "channel": ch_name,
                        "space_id": sid,
                        "space_label": str(item.get("space_label") or sid),
                        "message_id": mid,
                        "sender": str(item.get("sender") or ""),
                        "preview": str(item.get("preview") or "")[:240],
                        "detected_at_ts": det_ts,
                        "detected_at_iso": ts_to_iso(det_ts),
                        "last_seen_ts": run_ts,
                        "last_alert_ts": last_alert_ts,
                        "alert_count": alert_count,
                        "escalated_at_ts": escalated_at_ts,
                    }
                wd["last_probe_summary"] = {
                    "channel": ch_name,
                    "at": ts_to_iso(run_ts),
                    "new_activity": new_activity,
                    "unseen_count": len(unseen_incoming),
                    "unanswered_count": len(unanswered_inbound),
                    "synced_spaces": probe_out.get("synced_spaces") or [],
                }
                cid = str(st.get("conversation_id") or "").strip()
                self.save_state(st)

            if new_activity:
                first_mid = ""
                if unseen_incoming:
                    first_mid = str(unseen_incoming[0].get("message_id") or "")
                elif isinstance(probe_out.get("unseen_ids"), list) and probe_out["unseen_ids"]:
                    first_mid = str(probe_out["unseen_ids"][0])
                note_parts = [
                    f"{item.get('space_label') or item.get('space_id')}: {item.get('sender') or 'incoming'}"
                    for item in unseen_incoming[:3]
                ]
                plan = self.record_event(
                    channel=ch_name,
                    kind="received",
                    message_id=first_mid,
                    note=f"Daemon probe detected new activity ({', '.join(note_parts) or 'change'})",
                    ts=run_ts,
                )
                if len(unseen_incoming) > 1:
                    with _STATE_LOCK:
                        st2 = self.load_state()
                        ids = st2["channels"][ch_name].setdefault("processed_message_ids", [])
                        for extra in unseen_incoming[1:]:
                            emid = str(extra.get("message_id") or "").strip()
                            if emid and emid not in ids:
                                ids.append(emid)
                        self.save_state(st2)

                wake_res: dict[str, Any] = {"dispatched": False}
                if cid:
                    lines = [
                        f"- [{item.get('space_label') or item.get('space_id')}] {item.get('sender') or 'sender'}: {str(item.get('preview') or '')[:200]}"
                        for item in unseen_incoming[:5]
                    ]
                    wake_body = (
                        f"Daemon probe detected new incoming `{ch_name}` activity (burst reset to 1m ladder):\n"
                        + ("\n".join(lines) if lines else "Check live channel messages immediately.")
                    )
                    wake_res = post_agent_board_message(
                        scope="dm",
                        recipient_id=cid,
                        topic="emissary.new_activity",
                        subject=f"New incoming {ch_name} activity detected",
                        body=wake_body,
                        priority="high",
                        wake_policy="wake_standby",
                    )
                probed_results.append(
                    {
                        "channel": ch_name,
                        "status": "new_activity",
                        "unseen_count": len(unseen_incoming),
                        "plan_mode": plan.get("mode"),
                        "wake": wake_res,
                    }
                )
            else:
                plan = self.record_event(
                    channel=ch_name,
                    kind="check",
                    note=f"Daemon silent probe: quiet (synced {len(probe_out.get('synced_spaces') or [])} space(s))",
                    ts=run_ts,
                )
                probed_results.append(
                    {
                        "channel": ch_name,
                        "status": "quiet",
                        "plan_mode": plan.get("mode"),
                        "next_delay_seconds": plan.get("next_delay_seconds"),
                    }
                )

        return {"status": "ok", "probed": probed_results}

    def check_stall_watchdog_tick(self, *, now_ts: float | None = None) -> dict[str, Any]:
        """Detect unanswered inbound messages past stall threshold and emit strictly coalesced wake/escalation alerts."""
        if not self.identity.is_emancipated():
            return {"status": "not_emancipated", "alerts": []}

        t = time.time() if now_ts is None else float(now_ts)
        with _STATE_LOCK:
            state = self.load_state()
            if bool((state.get("upgrade_pause") or {}).get("paused")):
                return {"status": "paused_for_upgrade", "alerts": []}
            wd = state.setdefault("watchdog", default_watchdog_state())
            wd["last_watchdog_check_ts"] = t
            if not wd.get("enabled", True):
                self.save_state(state)
                return {"status": "disabled", "alerts": []}

            stall_s = max(30.0, float(wd.get("stall_threshold_seconds") or 240.0))
            escalate_s = max(stall_s, float(wd.get("escalation_threshold_seconds") or 480.0))
            cooldown_s = max(30.0, float(wd.get("repeat_cooldown_seconds") or 600.0))
            pending = wd.get("pending_inbound") or {}
            cid = str(state.get("conversation_id") or "").strip()
            esc_chan = str(wd.get("escalation_channel") or "").strip()
            esc_mention = str(wd.get("escalation_mention") or "").strip()
            speech_on = bool(wd.get("speech_alert_enabled", True))
            spawn_fb = bool(wd.get("spawn_fallback_enabled", True))

            due_alerts: list[tuple[str, dict[str, Any], float, bool]] = []
            for pkey, item in pending.items():
                if not isinstance(item, dict):
                    continue
                det_ts = float(item.get("detected_at_ts") or t)
                age_s = max(0.0, t - det_ts)
                if age_s < stall_s:
                    continue
                last_alert = float(item.get("last_alert_ts") or 0.0)
                if last_alert > 0 and (t - last_alert) < cooldown_s:
                    continue
                needs_escalation = bool(esc_chan and age_s >= escalate_s and float(item.get("escalated_at_ts") or 0.0) <= 0)
                item["last_alert_ts"] = t
                item["alert_count"] = int(item.get("alert_count") or 0) + 1
                if needs_escalation:
                    item["escalated_at_ts"] = t
                due_alerts.append((pkey, dict(item), age_s, needs_escalation))

            self.save_state(state)

        dispatched: list[dict[str, Any]] = []
        ident = self.identity.load()
        agent_name = str(ident.get("name") or "Emissary")
        for pkey, item, age_s, needs_escalation in due_alerts:
            mins = max(1, int(round(age_s / 60.0)))
            space_lbl = str(item.get("space_label") or item.get("space_id") or item.get("channel") or "chat")
            sender_lbl = str(item.get("sender") or "user")
            preview = str(item.get("preview") or "")[:200]

            evt = self.bus.publish(
                "STALL_ALERT",
                {
                    "key": pkey,
                    "space_id": item.get("space_id") or "",
                    "space_label": space_lbl,
                    "message_id": item.get("message_id") or "",
                    "unanswered_seconds": round(age_s, 1),
                    "alert_count": item.get("alert_count", 1),
                },
            )
            self.vault.record_cadence_event(
                channel=str(item.get("channel") or "chat"),
                kind="stall_alert",
                message_id=str(item.get("message_id") or ""),
                note=f"Unanswered inbound in {space_lbl} for ~{mins}m (alert #{item.get('alert_count', 1)})",
                next_mode="burst",
                next_delay_seconds=60,
                occurred_at=ts_to_iso(t),
            )

            dm_res: dict[str, Any] = {"posted": False}
            if cid:
                dm_res = post_agent_board_message(
                    scope="dm",
                    recipient_id=cid,
                    topic="emissary.stall_watchdog",
                    subject=f"WATCHDOG: Unanswered message in {space_lbl} (~{mins}m)",
                    body=(
                        f"Stall watchdog alert (#{item.get('alert_count', 1)}): incoming message from {sender_lbl} "
                        f"in {space_lbl} ({item.get('space_id') or ''}) has gone unanswered for ~{mins} minute(s).\n"
                        f"Preview: {preview}\n\n"
                        "Primary thread may be compacting or wedged — respond immediately and record outbound reply."
                    ),
                    priority="high",
                    wake_policy="spawn_relay" if spawn_fb else "wake_standby",
                )

            esc_res: dict[str, Any] = {"posted": False}
            if esc_chan and (needs_escalation or not dm_res.get("posted")):
                mention_prefix = f"{esc_mention} " if esc_mention else ""
                esc_res = post_agent_board_message(
                    scope="channel",
                    channel_name=esc_chan,
                    topic="emissary.stall_escalation",
                    subject=f"Emissary Stall Watchdog: {agent_name} unanswered in {space_lbl} (~{mins}m)",
                    body=(
                        f"{mention_prefix}{agent_name} stall watchdog: incoming message in {space_lbl} "
                        f"has gone unanswered for ~{mins}m (primary thread wake_posted={bool(dm_res.get('posted'))}). "
                        "Please nudge or check if the primary thread is compacting/wedged."
                    ),
                    priority="high",
                )

            speech_res: dict[str, Any] = {"sent": False}
            if speech_on:
                speech_res = notify_speech(
                    f"{agent_name} watchdog: an incoming message in {space_lbl} has been waiting {mins} minutes.",
                    event_type="alert",
                )

            dispatched.append(
                {
                    "key": pkey,
                    "unanswered_seconds": round(age_s, 1),
                    "sse_event_id": evt["event_id"],
                    "dm": dm_res,
                    "escalation": esc_res,
                    "speech": speech_res,
                }
            )

        return {"status": "ok", "alerts": dispatched}


def _run_probe_command(cmd: list[str], timeout: float = 30.0) -> dict[str, Any] | None:
    if not cmd:
        return None
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        out = (proc.stdout or "").strip()
        if proc.returncode != 0 or not out:
            return None
        return json.loads(out)
    except Exception:
        return None


def wait_for_wakeup(
    engine: CadenceEngine,
    *,
    timeout_seconds: float = 1800.0,
    run_probes: bool = False,
    exit_on_pause: bool = False,
) -> dict[str, Any]:
    """Zero-token blocking waiter that wakes ONLY on real events, probes, or upgrade auto-resume."""
    engine.identity.require_emancipated("wait")
    deadline = time.monotonic() + max(1.0, float(timeout_seconds))
    q = engine.bus.subscribe()
    checks_run = 0
    try:
        while True:
            plan = engine.compute_plan(persist=True)
            mode = str(plan.get("mode") or "")

            if mode == "paused_for_upgrade":
                if exit_on_pause:
                    return {"event": "PAUSE_FOR_UPGRADE", "checks_run": checks_run, "plan": plan}
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return {"event": "WAIT_TIMEOUT", "checks_run": checks_run, "plan": plan}
                try:
                    evt = q.get(timeout=min(1.5, rem))
                    if evt.get("event") in ("AUTO_RESUME", "NEW_ACTIVITY", "HEARTBEAT_ALERT"):
                        return {"event": evt["event"], "checks_run": checks_run, "payload": evt, "plan": engine.compute_plan(persist=False)}
                except queue.Empty:
                    resumed = engine.check_upgrade_watcher_tick()
                    if resumed:
                        return {"event": "AUTO_RESUME", "checks_run": checks_run, "resumed": resumed}
                continue

            if mode == "catchup":
                return {"event": "AUTO_RESUME", "checks_run": checks_run, "plan": plan}

            if mode == "hourly" and not plan.get("use_short_timer"):
                if checks_run > 0:
                    return {"event": "BURST_QUIET_DONE", "checks_run": checks_run, "plan": plan}

            delay = max(1.0, float(plan.get("next_delay_seconds") or 60.0))
            rem = deadline - time.monotonic()
            if rem <= 0:
                return {"event": "WAIT_TIMEOUT", "checks_run": checks_run, "plan": plan}
            sleep_for = min(delay, rem)

            try:
                evt = q.get(timeout=sleep_for)
                if evt.get("event") in ("NEW_ACTIVITY", "AUTO_RESUME", "HEARTBEAT_ALERT", "PAUSE_FOR_UPGRADE"):
                    if evt.get("event") == "PAUSE_FOR_UPGRADE" and not exit_on_pause:
                        continue
                    return {"event": evt["event"], "checks_run": checks_run, "payload": evt, "plan": engine.compute_plan(persist=False)}
            except queue.Empty:
                pass

            if time.monotonic() >= deadline:
                return {"event": "WAIT_TIMEOUT", "checks_run": checks_run, "plan": engine.compute_plan(persist=False)}

            checks_run += 1
            if run_probes:
                state = engine.load_state()
                for ch_name in plan.get("channels_to_check") or []:
                    cmd = list((state.get("channels", {}).get(ch_name) or {}).get("probe_command") or [])
                    if not cmd:
                        continue
                    probe_res = _run_probe_command(cmd)
                    if isinstance(probe_res, dict) and (probe_res.get("any_changed") or probe_res.get("unseen_ids") or probe_res.get("new_activity")):
                        return {
                            "event": "NEW_ACTIVITY",
                            "channel": ch_name,
                            "checks_run": checks_run,
                            "probe": probe_res,
                        }
                    engine.record_event(channel=ch_name, kind="check", note=f"Silent wait check #{checks_run}: quiet")
    finally:
        engine.bus.unsubscribe(q)
