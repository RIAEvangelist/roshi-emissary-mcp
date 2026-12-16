"""Sangha Sibling Heartbeats & Remote Liveness Engine for Roshi's Emissary MCP.

Priority v1 Feature:
  - Emits compact integrity-hashed (and optionally HMAC-SHA256 signed) heartbeat packets
    with emissary name, machine ID, status, cadence mode, last check timestamp,
    next expected check-in, and host uptime.
  - Persists locally in SQLite (`emissary.db`) AND syncs cross-machine via `roshi-agent-board-mcp`
    (`emissary-heartbeat` blackboard namespace + `#twin-heartbeats` channel, degrading gracefully).
  - Detects missed/stale sibling check-ins past `expected_interval + grace_seconds` while
    honoring `paused_for_upgrade` grace windows, emitting strictly coalesced anti-spam alerts
    and automatic recovery events.
"""

from __future__ import annotations

import ctypes
import hashlib
import hmac
import json
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from .cadence import CadenceEngine, GLOBAL_EVENT_BUS, ts_to_iso
from .config import ensure_private_dir, get_default_config_dir
from .identity import IdentityStore, slugify_emissary_id, utc_now_iso
from .roshi_ecosystem import (
    fetch_agent_board_resources,
    notify_speech,
    post_agent_board_message,
    post_agent_board_resource,
)
from .vault import EmissaryVault

HEARTBEAT_NAMESPACE = "emissary-heartbeat"
HEARTBEAT_CHANNEL = "twin-heartbeats"
DEFAULT_GRACE_SECONDS = 300.0
DEFAULT_UPGRADE_GRACE_SECONDS = 900.0
_PROCESS_START_MONOTONIC = time.monotonic()


def get_host_uptime_seconds() -> float:
    """Return OS host uptime in seconds cross-platform (pure stdlib)."""
    if sys.platform == "win32":
        try:
            k32 = ctypes.windll.kernel32
            k32.GetTickCount64.restype = ctypes.c_uint64
            return round(float(k32.GetTickCount64()) / 1000.0, 1)
        except Exception:
            pass
    elif sys.platform.startswith("linux"):
        try:
            p = Path("/proc/uptime")
            if p.is_file():
                return round(float(p.read_text(encoding="utf-8").split()[0]), 1)
        except Exception:
            pass
    return round(max(0.0, time.monotonic() - _PROCESS_START_MONOTONIC), 1)


def _resolve_hmac_secret(state_dir: Path | None = None, explicit_secret: str = "") -> str:
    if explicit_secret.strip():
        return explicit_secret.strip()
    env_key = os.environ.get("ROSHI_SANGHA_HEARTBEAT_KEY", "").strip()
    if env_key:
        return env_key
    if state_dir:
        key_file = Path(state_dir) / "heartbeat_key.txt"
        if key_file.is_file():
            try:
                return key_file.read_text(encoding="utf-8").strip()
            except OSError:
                pass
    return ""


def _canonical_packet_bytes(packet: dict[str, Any]) -> bytes:
    core = {
        k: v
        for k, v in packet.items()
        if k not in ("payload_sha256", "signature", "signature_valid")
    }
    return json.dumps(core, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def sign_heartbeat_packet(packet: dict[str, Any], *, hmac_secret: str = "", state_dir: Path | None = None) -> dict[str, Any]:
    """Attach `payload_sha256` and optional HMAC-SHA256 `signature` to a heartbeat packet."""
    out = dict(packet)
    raw = _canonical_packet_bytes(out)
    out["payload_sha256"] = hashlib.sha256(raw).hexdigest()
    secret = _resolve_hmac_secret(state_dir, hmac_secret)
    if secret:
        out["signature"] = hmac.new(secret.encode("utf-8"), raw, hashlib.sha256).hexdigest()
        out["signature_valid"] = True
    else:
        out["signature"] = ""
        out["signature_valid"] = False
    return out


def verify_heartbeat_packet(packet: dict[str, Any], *, hmac_secret: str = "", state_dir: Path | None = None) -> dict[str, Any]:
    """Verify `payload_sha256` and optional HMAC-SHA256 signature on an incoming packet."""
    raw = _canonical_packet_bytes(packet)
    expected_sha = hashlib.sha256(raw).hexdigest()
    given_sha = str(packet.get("payload_sha256") or "").strip().lower()
    hash_ok = (not given_sha) or hmac.compare_digest(expected_sha, given_sha)

    secret = _resolve_hmac_secret(state_dir, hmac_secret)
    given_sig = str(packet.get("signature") or "").strip().lower()
    if secret and given_sig:
        expected_sig = hmac.new(secret.encode("utf-8"), raw, hashlib.sha256).hexdigest()
        sig_ok = hmac.compare_digest(expected_sig, given_sig)
    else:
        sig_ok = False
    return {"hash_ok": hash_ok, "signature_valid": sig_ok, "signed": bool(given_sig)}


class HeartbeatManager:
    """Sangha sibling heartbeat emitter, Agent Board sync adapter, and coalesced liveness monitor."""

    def __init__(
        self,
        *,
        state_dir: Path | None = None,
        vault: EmissaryVault | None = None,
        identity_store: IdentityStore | None = None,
        cadence_engine: CadenceEngine | None = None,
    ) -> None:
        self.state_dir = ensure_private_dir(Path(state_dir or get_default_config_dir()))
        self.vault = vault or EmissaryVault(config_dir=self.state_dir)
        self.identity = identity_store or IdentityStore(state_dir=self.state_dir)
        self.cadence = cadence_engine or CadenceEngine(
            state_dir=self.state_dir,
            vault=self.vault,
            identity_store=self.identity,
        )

    def emit_heartbeat(
        self,
        *,
        status: str = "",
        grace_seconds: float = DEFAULT_GRACE_SECONDS,
        upgrade_grace_seconds: float = DEFAULT_UPGRADE_GRACE_SECONDS,
        sync_to_board: bool = True,
        announce_channel: bool = False,
        hmac_secret: str = "",
        now_ts: float | None = None,
    ) -> dict[str, Any]:
        """Emit an integrity-hashed heartbeat locally and optionally sync via Agent Board."""
        ident = self.identity.require_emancipated("heartbeat.emit")
        t = time.time() if now_ts is None else float(now_ts)
        plan = self.cadence.compute_plan(now_ts=t, persist=False)
        cadence_mode = str(plan.get("mode") or "hourly")

        eff_status = status.strip() or (
            "paused_for_upgrade"
            if cadence_mode == "paused_for_upgrade"
            else ("burst" if cadence_mode == "burst" else "active")
        )
        channels = plan.get("channels") or {}
        last_check = max((float((c or {}).get("last_check_ts") or 0.0) for c in self.cadence.load_state()["channels"].values()), default=0.0)
        next_delay = int(plan.get("next_delay_seconds") or 3600)
        expected_interval = float(max(60, next_delay if cadence_mode != "paused_for_upgrade" else 3600))
        next_expected = (t + expected_interval) if eff_status != "paused_for_upgrade" else (t + float(upgrade_grace_seconds))

        emissary_name = str(ident.get("name") or ident.get("emissary_id") or "emissary")
        emissary_id = str(ident.get("emissary_id") or slugify_emissary_id(emissary_name))
        machine_id = str(ident.get("machine_id") or "localhost")

        packet = sign_heartbeat_packet(
            {
                "heartbeat_id": f"hb_{uuid.uuid4().hex[:14]}",
                "emissary_id": emissary_id,
                "emissary_name": emissary_name,
                "machine_id": machine_id,
                "status": eff_status,
                "cadence_mode": cadence_mode,
                "last_check_ts": last_check or t,
                "last_check_iso": ts_to_iso(last_check or t),
                "next_expected_ts": next_expected,
                "next_expected_iso": ts_to_iso(next_expected),
                "expected_interval_seconds": expected_interval,
                "grace_seconds": float(grace_seconds),
                "upgrade_grace_seconds": float(upgrade_grace_seconds),
                "host_uptime_seconds": get_host_uptime_seconds(),
                "emitted_at_ts": t,
                "emitted_at_iso": ts_to_iso(t),
            },
            hmac_secret=hmac_secret,
            state_dir=self.state_dir,
        )
        sibling_row = self.vault.record_heartbeat(packet, source="local_emit")

        board_sync: dict[str, Any] = {"posted": False}
        if sync_to_board:
            res_key = f"heartbeat:{machine_id}:{emissary_id}"
            board_sync = post_agent_board_resource(
                resource_key=res_key,
                namespace=HEARTBEAT_NAMESPACE,
                title=f"Heartbeat: {emissary_name} ({machine_id})",
                content=json.dumps(packet, ensure_ascii=False),
                content_type="json",
                tags=["emissary-heartbeat", machine_id, emissary_id, eff_status],
                author_agent_id=emissary_id,
            )
            if announce_channel:
                board_sync["channel_post"] = post_agent_board_message(
                    sender_id=emissary_id,
                    scope="channel",
                    channel_name=HEARTBEAT_CHANNEL,
                    topic="emissary.heartbeat",
                    subject=f"{emissary_name} ({machine_id}): {eff_status}",
                    body=(
                        f"Status={eff_status} | cadence={cadence_mode} | "
                        f"next_expected={packet['next_expected_iso']} | uptime={packet['host_uptime_seconds']}s"
                    ),
                    priority="low",
                )

        return {
            "status": "emitted",
            "packet": packet,
            "sibling": sibling_row,
            "board_sync": board_sync,
        }

    def ingest_heartbeat(
        self,
        packet: dict[str, Any],
        *,
        source: str = "ingest",
        hmac_secret: str = "",
        require_valid_signature: bool = False,
    ) -> dict[str, Any]:
        """Verify and store an incoming sibling heartbeat packet."""
        ver = verify_heartbeat_packet(packet, hmac_secret=hmac_secret, state_dir=self.state_dir)
        if not ver["hash_ok"]:
            raise ValueError("Heartbeat packet payload_sha256 integrity mismatch.")
        if require_valid_signature and not ver["signature_valid"]:
            raise PermissionError("Heartbeat packet HMAC signature missing or invalid.")
        enriched = dict(packet)
        if ver["signature_valid"]:
            enriched["signature_valid"] = True
        sibling = self.vault.record_heartbeat(enriched, source=source)
        return {"status": "ingested", "verification": ver, "sibling": sibling}

    def sync_from_agent_board(self, *, hmac_secret: str = "") -> dict[str, Any]:
        """Pull sibling heartbeat packets from Agent Board (`emissary-heartbeat` namespace)."""
        resources = fetch_agent_board_resources(namespace=HEARTBEAT_NAMESPACE)
        ingested: list[dict[str, Any]] = []
        errors: list[str] = []
        for res in resources:
            raw_content = str(res.get("content") or "").strip()
            if not raw_content:
                continue
            try:
                pkt = json.loads(raw_content)
                if isinstance(pkt, dict) and (pkt.get("emissary_id") or pkt.get("emissary_name")):
                    out = self.ingest_heartbeat(pkt, source="agent_board_sync", hmac_secret=hmac_secret)
                    ingested.append(out["sibling"])
            except Exception as exc:
                errors.append(f"{res.get('resource_key', '?')}: {exc}")
        return {"status": "ok", "fetched": len(resources), "ingested": len(ingested), "errors": errors}

    def evaluate_siblings(
        self,
        *,
        now_ts: float | None = None,
        repeat_cooldown_seconds: float = 0.0,
        dispatch_alerts: bool = True,
    ) -> dict[str, Any]:
        """Evaluate every sibling's liveness (`healthy`, `grace_window`, `paused_for_upgrade`, `stale`, `missed`) with coalesced alerting."""
        t = time.time() if now_ts is None else float(now_ts)
        siblings = self.vault.list_siblings()
        evaluated: list[dict[str, Any]] = []
        alerts: list[dict[str, Any]] = []
        recoveries: list[dict[str, Any]] = []

        for sib in siblings:
            key = str(sib["sibling_key"])
            stored_status = str(sib.get("status") or "registered").lower()
            expected_int = float(sib.get("expected_interval_seconds") or 3600.0)
            grace = float(sib.get("grace_seconds") or DEFAULT_GRACE_SECONDS)
            upgrade_grace = float(sib.get("upgrade_grace_seconds") or DEFAULT_UPGRADE_GRACE_SECONDS)
            last_hb_ts = float(sib.get("last_heartbeat_ts") or 0.0)
            next_exp_ts = float(sib.get("next_expected_ts") or 0.0)
            paused_at_ts = float(sib.get("paused_at_ts") or 0.0)

            deadline = 0.0
            overdue_sec = 0.0
            if stored_status == "paused_for_upgrade":
                anchor = paused_at_ts or last_hb_ts or t
                deadline = anchor + upgrade_grace
                if t <= deadline:
                    live_status = "paused_for_upgrade"
                else:
                    live_status = "missed"
                    overdue_sec = t - deadline
            elif next_exp_ts > 0:
                deadline = next_exp_ts + grace
                if t <= next_exp_ts:
                    live_status = "healthy"
                elif t <= deadline:
                    live_status = "grace_window"
                else:
                    overdue_sec = t - deadline
                    live_status = "stale" if overdue_sec < expected_int else "missed"
            elif last_hb_ts > 0:
                base_due = last_hb_ts + expected_int
                deadline = base_due + grace
                if t <= base_due:
                    live_status = "healthy"
                elif t <= deadline:
                    live_status = "grace_window"
                else:
                    overdue_sec = t - deadline
                    live_status = "stale" if overdue_sec < expected_int else "missed"
            else:
                live_status = "registered"

            episode_ts = last_hb_ts or paused_at_ts or next_exp_ts
            prev_alert_state = str(sib.get("alert_state") or "ok")
            last_alerted_at = float(sib.get("last_alerted_at_ts") or 0.0)
            last_alerted_ep = float(sib.get("last_alerted_episode_ts") or 0.0)
            ack_state = str(sib.get("ack_state") or "")

            alert_emitted = False
            if live_status in ("stale", "missed"):
                new_episode = (prev_alert_state != "alerted") or (abs(last_alerted_ep - episode_ts) > 1e-3)
                cooldown_elapsed = (
                    repeat_cooldown_seconds > 0
                    and ack_state != "acked"
                    and (t - last_alerted_at) >= float(repeat_cooldown_seconds)
                )
                if new_episode or cooldown_elapsed:
                    updated = self.vault.update_sibling_alert_state(
                        key,
                        alert_state="alerted",
                        last_alerted_at_ts=t,
                        last_alerted_episode_ts=episode_ts,
                        increment_count=True,
                    )
                    sib = updated or sib
                    alert_emitted = True
                    alert_obj = {
                        "sibling_key": key,
                        "emissary_name": sib.get("emissary_name"),
                        "machine_id": sib.get("machine_id"),
                        "live_status": live_status,
                        "overdue_seconds": round(overdue_sec, 1),
                        "last_heartbeat_at": sib.get("last_heartbeat_at") or "",
                        "alert_count": int(sib.get("alert_count") or 1),
                    }
                    alerts.append(alert_obj)
                    if dispatch_alerts:
                        self._dispatch_coalesced_alert(alert_obj)
            elif prev_alert_state == "alerted" and live_status in ("healthy", "grace_window", "paused_for_upgrade"):
                updated = self.vault.update_sibling_alert_state(key, alert_state="ok", ack_state="")
                sib = updated or sib
                rec_obj = {
                    "sibling_key": key,
                    "emissary_name": sib.get("emissary_name"),
                    "machine_id": sib.get("machine_id"),
                    "live_status": live_status,
                    "recovered_at": ts_to_iso(t),
                }
                recoveries.append(rec_obj)
                if dispatch_alerts:
                    post_agent_board_message(
                        scope="channel",
                        channel_name=HEARTBEAT_CHANNEL,
                        topic="emissary.heartbeat.recovered",
                        subject=f"Recovered: {sib.get('emissary_name')} ({sib.get('machine_id')})",
                        body=f"Sibling {sib.get('emissary_name')} on {sib.get('machine_id')} is {live_status} again.",
                        priority="normal",
                    )

            item = dict(sib)
            item["live_status"] = live_status
            item["deadline_ts"] = deadline
            item["deadline_iso"] = ts_to_iso(deadline) if deadline > 0 else ""
            item["overdue_seconds"] = round(overdue_sec, 1)
            item["alert_emitted_now"] = alert_emitted
            evaluated.append(item)

        return {
            "evaluated_at": ts_to_iso(t),
            "count": len(evaluated),
            "siblings": evaluated,
            "alerts_emitted": alerts,
            "recoveries": recoveries,
        }

    def _dispatch_coalesced_alert(self, alert_obj: dict[str, Any]) -> None:
        name = str(alert_obj.get("emissary_name") or alert_obj.get("sibling_key"))
        machine = str(alert_obj.get("machine_id") or "")
        st = str(alert_obj.get("live_status") or "stale").upper()
        overdue = int(round(float(alert_obj.get("overdue_seconds") or 0)))
        msg = f"Sibling emissary {name} on {machine} missed check-in ({st}, overdue {overdue}s)."
        GLOBAL_EVENT_BUS.publish("HEARTBEAT_ALERT", alert_obj)
        post_agent_board_message(
            scope="channel",
            channel_name=HEARTBEAT_CHANNEL,
            topic="emissary.heartbeat.missed",
            subject=f"{st}: {name} ({machine})",
            body=msg,
            priority="high",
        )
        ident = self.identity.load()
        if bool((ident.get("boundaries") or {}).get("allow_speech_alerts", True)):
            notify_speech(msg, event_type="alert")

    def ack_alert(self, sibling_key: str) -> dict[str, Any]:
        """Acknowledge an active sibling alert so repeat cooldown alerts stay quiet."""
        updated = self.vault.update_sibling_alert_state(sibling_key, alert_state="alerted", ack_state="acked")
        if not updated:
            return {"status": "not_found", "sibling_key": sibling_key}
        return {"status": "acked", "sibling": updated}
