"""Tests for Adaptive Burst Cadence ladders, zero-token waiter, and Upgrade Pause / Auto-Resume."""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path

import pytest

from emissary_mcp.cadence import CadenceEngine, CadenceEventBus, wait_for_wakeup
from emissary_mcp.identity import IdentityStore
from emissary_mcp.vault import EmissaryVault


@pytest.fixture()
def cadence_ctx(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("ANTIGRAVITY_CONVERSATION_ID", raising=False)
    monkeypatch.delenv("ANTIGRAVITY_LS_ADDRESS", raising=False)
    from emissary_mcp import cadence as cadence_mod

    monkeypatch.setattr(cadence_mod, "post_agent_board_message", lambda **_kw: {"posted": False})
    monkeypatch.setattr(cadence_mod, "trigger_agent_board_restart_recovery", lambda **_kw: {"notified": False})
    state_dir = tmp_path / "state"
    vault_dir = tmp_path / "vault"
    v = EmissaryVault(vault_dir=vault_dir, config_dir=state_dir)
    ident = IdentityStore(state_dir=state_dir)
    ident.upsert(emancipated_agent=True, name="Agent Alpha", email="alpha@example.com")
    bus = CadenceEventBus()
    cad = CadenceEngine(state_dir=state_dir, vault=v, identity_store=ident, event_bus=bus)
    return cad, ident, v, bus


def test_chat_and_email_burst_ladders(cadence_ctx) -> None:
    cad, _ident, _v, _bus = cadence_ctx
    t0 = 1_700_000_000.0

    # Chat: 1m x 10 -> 5m x 2 -> 30m x 1 -> hourly
    p = cad.record_event(channel="chat", kind="sent", message_id="c1", ts=t0)
    assert p["mode"] == "burst"
    assert p["next_delay_seconds"] == 60

    p_mid = cad.compute_plan(now_ts=t0 + 605.0)
    assert p_mid["mode"] == "burst"
    assert "5m_burst" in p_mid["channels"]["chat"]["phase"]
    assert p_mid["next_delay_seconds"] == 295

    p_30 = cad.compute_plan(now_ts=t0 + 1205.0)
    assert "30m_cooldown" in p_30["channels"]["chat"]["phase"]
    assert p_30["next_delay_seconds"] == 1795

    p_done = cad.compute_plan(now_ts=t0 + 3005.0)
    assert p_done["mode"] == "hourly"
    assert p_done["use_short_timer"] is False

    # Email: 15m x 4 -> hourly
    pe = cad.record_event(channel="email", kind="sent", message_id="e1", ts=t0)
    assert pe["mode"] == "burst"
    assert pe["next_delay_seconds"] == 900
    pe2 = cad.compute_plan(now_ts=t0 + 1805.0)
    assert pe2["next_delay_seconds"] == 895
    pe_done = cad.compute_plan(now_ts=t0 + 3605.0)
    assert pe_done["mode"] == "hourly"


def test_custom_channel_and_is_seen(cadence_ctx) -> None:
    cad, _ident, _v, _bus = cadence_ctx
    cad.configure_channel(channel="signal", burst_offsets=[30, 90], baseline_seconds=1800, min_delay_seconds=5)
    t0 = 1_700_000_000.0
    plan = cad.record_event(channel="signal", kind="received", message_id="sig-42", ts=t0)
    assert plan["mode"] == "burst"
    assert plan["next_delay_seconds"] == 30
    assert cad.is_seen(channel="signal", message_id="sig-42")["seen"] is True
    assert cad.is_seen(channel="signal", message_id="sig-99")["seen"] is False


def test_pause_for_upgrade_and_ls_bridge_auto_resume(cadence_ctx, tmp_path: Path) -> None:
    cad, _ident, _v, _bus = cadence_ctx
    bridge = tmp_path / "ls_bridge.json"
    bridge.write_text(json.dumps({"ls_address": "127.0.0.1:50001", "csrf_token": "tok1", "updated_at": 100.0}), encoding="utf-8")

    t0 = 1_700_000_000.0
    cad.record_event(channel="chat", kind="received", message_id="c-pre", ts=t0)
    paused = cad.pause_for_upgrade(
        reason="Antigravity version update",
        ls_bridge_path=str(bridge),
        conversation_id="conv-123",
        now_ts=t0 + 10.0,
    )
    assert paused["status"] == "paused_for_upgrade"
    assert paused["plan"]["polling_allowed"] is False

    # Not yet restarted
    assert cad.check_upgrade_watcher_tick(probe_loopback=False, now_ts=t0 + 20.0) is None

    # Simulate host restart writing rotated ls_address
    bridge.write_text(json.dumps({"ls_address": "127.0.0.1:59999", "csrf_token": "tok2", "updated_at": t0 + 35.0}), encoding="utf-8")
    resumed = cad.check_upgrade_watcher_tick(probe_loopback=False, now_ts=t0 + 36.0)
    assert resumed is not None
    assert resumed["status"] == "resumed"
    assert resumed["trigger"] == "ls_bridge_rotated"
    assert resumed["catchup_immediately"] is True
    assert resumed["wake"]["dispatched"] is True
    assert resumed["plan"]["mode"] == "catchup"
    assert resumed["plan"]["next_delay_seconds"] == 0

    # Calling watcher tick again does NOT re-trigger duplicate wakes
    assert cad.check_upgrade_watcher_tick(probe_loopback=False, now_ts=t0 + 40.0) is None

    # Recording check clears catchup_pending per channel; once both chat & email catch up, chat resumes burst
    after_chat = cad.record_event(channel="chat", kind="check", note="Post-upgrade chat catchup", ts=t0 + 41.0)
    assert after_chat["channels_to_check"] == ["email"]
    after_both = cad.record_event(channel="email", kind="check", note="Post-upgrade email catchup", ts=t0 + 42.0)
    assert after_both["mode"] == "burst"


def test_wait_for_wakeup_returns_immediately_on_auto_resume(cadence_ctx, tmp_path: Path) -> None:
    cad, _ident, _v, _bus = cadence_ctx
    sig = tmp_path / "host_restarted.flag"
    cad.pause_for_upgrade(reason="Wait test", resume_signal_file=str(sig))

    result: dict = {}

    def _waiter() -> None:
        result.update(wait_for_wakeup(cad, timeout_seconds=10.0))

    th = threading.Thread(target=_waiter, daemon=True)
    th.start()
    time.sleep(0.15)
    sig.write_text("up\n", encoding="utf-8")
    cad.check_upgrade_watcher_tick(probe_loopback=False)
    th.join(timeout=3.0)
    assert not th.is_alive()
    assert result.get("event") == "AUTO_RESUME"


def test_historical_timestamp_does_not_clobber_active_burst(cadence_ctx) -> None:
    cad, _ident, _v, _bus = cadence_ctx
    t_now = 1_797_815_000.0
    p1 = cad.record_event(channel="chat", kind="sent", message_id="m_current", ts=t_now)
    assert p1["mode"] == "burst"

    # Recording a historical message from 2 days earlier must NOT overwrite burst_anchor_ts or kill burst
    p2 = cad.record_event(channel="chat", kind="received", message_id="m_old", ts=t_now - 172_800.0)
    assert p2["mode"] == "burst"
    assert cad.is_seen(channel="chat", message_id="m_old")["seen"] is True
    st = cad.load_state()["channels"]["chat"]
    assert st["burst_anchor_ts"] == t_now
    assert st["last_check_ts"] == t_now


def test_daemon_probe_cadence_and_stall_watchdog(cadence_ctx, monkeypatch) -> None:
    from emissary_mcp import cadence as cadence_mod

    cad, _ident, _v, bus = cadence_ctx
    posted_msgs: list[dict] = []
    speech_msgs: list[str] = []

    def _fake_board(**kw):
        posted_msgs.append(kw)
        return {"posted": True, "message": {"message_id": f"m-{len(posted_msgs)}"}}

    def _fake_speech(msg: str, **_kw):
        speech_msgs.append(msg)
        return {"sent": True}

    monkeypatch.setattr(cadence_mod, "post_agent_board_message", _fake_board)
    monkeypatch.setattr(cadence_mod, "notify_speech", _fake_speech)

    cad.set_conversation_target("conv-emissary-main")
    cad.configure_channel(
        channel="chat",
        baseline_seconds=180,
        burst_offsets=[60, 120, 300],
        probe_command=["python", "-c", "print('{}')"],
    )
    cad.configure_watchdog(
        enabled=True,
        stall_threshold_seconds=240,
        escalation_threshold_seconds=480,
        repeat_cooldown_seconds=600,
        escalation_channel="team-updates",
        escalation_mention="@sibling",
        speech_alert_enabled=True,
        spawn_fallback_enabled=True,
    )

    t0 = 1_798_000_000.0
    # 1. Probe finds a brand-new unanswered inbound message -> resets burst to 1m + wakes thread
    probe_payload = {
        "status": "ok",
        "new_activity": True,
        "synced_spaces": ["spaces/TEST_DM"],
        "unseen_incoming": [
            {
                "space_id": "spaces/TEST_DM",
                "space_label": "Partner DM",
                "message_id": "spaces/TEST_DM/messages/in_1",
                "sender": "Partner",
                "preview": "Hey, did you review the draft?",
                "message_ts": t0,
            }
        ],
        "unanswered_inbound": [
            {
                "space_id": "spaces/TEST_DM",
                "space_label": "Partner DM",
                "message_id": "spaces/TEST_DM/messages/in_1",
                "sender": "Partner",
                "preview": "Hey, did you review the draft?",
                "message_ts": t0,
            }
        ],
        "replied_spaces": [],
    }
    monkeypatch.setattr(cadence_mod, "_run_probe_command", lambda _cmd, timeout=90.0: probe_payload)
    res1 = cad.run_due_probes_tick(now_ts=t0)
    assert res1["status"] == "ok"
    assert res1["probed"][0]["status"] == "new_activity"
    assert len(posted_msgs) == 1
    assert posted_msgs[0]["wake_policy"] == "wake_standby"

    # 2. At +120s (before 240s stall threshold): watchdog does not alert yet
    wd_early = cad.check_stall_watchdog_tick(now_ts=t0 + 120.0)
    assert wd_early["alerts"] == []

    # 3. At +250s (past 240s threshold): watchdog emits coalesced DM (spawn_relay) + speech alert
    wd_stall = cad.check_stall_watchdog_tick(now_ts=t0 + 250.0)
    assert len(wd_stall["alerts"]) == 1
    assert posted_msgs[-1]["wake_policy"] == "spawn_relay"
    assert len(speech_msgs) == 1

    # 4. At +300s (inside 600s repeat cooldown): watchdog stays silent (strict anti-spam coalescing!)
    wd_cool = cad.check_stall_watchdog_tick(now_ts=t0 + 300.0)
    assert wd_cool["alerts"] == []

    # 5. At +900s (past cooldown + escalation_threshold): escalates to escalation_channel
    wd_esc = cad.check_stall_watchdog_tick(now_ts=t0 + 900.0)
    assert len(wd_esc["alerts"]) == 1
    assert any(m.get("channel_name") == "team-updates" for m in posted_msgs)

    # 6. Recording outbound reply clears pending_inbound immediately
    cad.record_event(channel="chat", kind="sent", message_id="spaces/TEST_DM/messages/out_1", ts=t0 + 910.0)
    assert cad.get_watchdog_status(now_ts=t0 + 920.0)["pending_count"] == 0
    assert cad.check_stall_watchdog_tick(now_ts=t0 + 2000.0)["alerts"] == []
