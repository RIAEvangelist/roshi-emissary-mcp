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
from .roshi_ecosystem import post_agent_board_message, trigger_agent_board_restart_recovery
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
            "processed_message_ids": [],
        },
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
                            "processed_message_ids": [],
                        },
                    )
                    merged = dict(base)
                    merged.update(ch_val)
                    default["channels"][ch_name] = merged
            raw_up = raw.get("upgrade_pause")
            if isinstance(raw_up, dict):
                default["upgrade_pause"].update(raw_up)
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
            ch_state["last_check_ts"] = now_ts
            ch_state["catchup_pending"] = False
            if k == "sent":
                ch_state["last_sent_ts"] = now_ts
                ch_state["burst_anchor_ts"] = now_ts
                ch_state["burst_active"] = True
            elif k == "received":
                ch_state["last_received_ts"] = now_ts
                ch_state["burst_anchor_ts"] = now_ts
                ch_state["burst_active"] = True
            if message_id.strip():
                ids = ch_state.setdefault("processed_message_ids", [])
                if message_id.strip() not in ids:
                    ids.append(message_id.strip())
            self.save_state(state)

        plan = self.compute_plan(now_ts=now_ts, persist=True)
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
