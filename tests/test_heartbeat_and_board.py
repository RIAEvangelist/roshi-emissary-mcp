"""Tests for Sangha Sibling Heartbeats: signing, staleness, upgrade grace, coalesced alerts & Board sync."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from emissary_mcp import roshi_ecosystem
from emissary_mcp.cadence import CadenceEngine
from emissary_mcp.heartbeat import HeartbeatManager, verify_heartbeat_packet
from emissary_mcp.identity import IdentityStore
from emissary_mcp.vault import EmissaryVault


@pytest.fixture()
def hb_ctx(tmp_path: Path):
    state_dir = tmp_path / "state"
    vault_dir = tmp_path / "vault"
    v = EmissaryVault(vault_dir=vault_dir, config_dir=state_dir)
    ident = IdentityStore(state_dir=state_dir)
    ident.upsert(emancipated_agent=True, name="Agent Alpha", machine_id="workstation-01")
    cad = CadenceEngine(state_dir=state_dir, vault=v, identity_store=ident)
    hb = HeartbeatManager(state_dir=state_dir, vault=v, identity_store=ident, cadence_engine=cad)
    return hb, v, ident, cad


def test_heartbeat_signing_and_tamper_detection(hb_ctx) -> None:
    hb, _v, _ident, _cad = hb_ctx
    emitted = hb.emit_heartbeat(sync_to_board=False, hmac_secret="test-sangha-key")
    pkt = emitted["packet"]
    assert pkt["emissary_name"] == "Agent Alpha"
    assert pkt["machine_id"] == "workstation-01"
    ver = verify_heartbeat_packet(pkt, hmac_secret="test-sangha-key")
    assert ver["hash_ok"] is True
    assert ver["signature_valid"] is True

    tampered = dict(pkt)
    tampered["status"] = "hijacked"
    with pytest.raises(ValueError):
        hb.ingest_heartbeat(tampered, hmac_secret="test-sangha-key")


def test_staleness_coalesced_alerts_and_upgrade_grace(hb_ctx) -> None:
    hb, v, _ident, _cad = hb_ctx
    t0 = 1_700_000_000.0

    # Sibling 1: active, expects check-in within 600s + 60s grace
    hb.ingest_heartbeat(
        {
            "emissary_id": "sibling-beta",
            "emissary_name": "Sibling Beta",
            "machine_id": "workstation-02",
            "status": "active",
            "cadence_mode": "hourly",
            "last_check_ts": t0,
            "next_expected_ts": t0 + 600.0,
            "expected_interval_seconds": 600.0,
            "grace_seconds": 60.0,
            "emitted_at_ts": t0,
        }
    )
    # Sibling 2: paused_for_upgrade with 900s upgrade grace
    hb.ingest_heartbeat(
        {
            "emissary_id": "sibling-gamma",
            "emissary_name": "Sibling Gamma",
            "machine_id": "workstation-03",
            "status": "paused_for_upgrade",
            "cadence_mode": "paused_for_upgrade",
            "upgrade_grace_seconds": 900.0,
            "emitted_at_ts": t0,
        }
    )

    # Healthy at t0 + 300s
    r1 = hb.evaluate_siblings(now_ts=t0 + 300.0, dispatch_alerts=False)
    by_id = {s["emissary_id"]: s for s in r1["siblings"]}
    assert by_id["sibling-beta"]["live_status"] == "healthy"
    assert by_id["sibling-gamma"]["live_status"] == "paused_for_upgrade"
    assert len(r1["alerts_emitted"]) == 0

    # Grace window at t0 + 630s
    r2 = hb.evaluate_siblings(now_ts=t0 + 630.0, dispatch_alerts=False)
    assert {s["emissary_id"]: s for s in r2["siblings"]}["sibling-beta"]["live_status"] == "grace_window"

    # Past grace at t0 + 700s -> stale, emits ONE coalesced alert
    r3 = hb.evaluate_siblings(now_ts=t0 + 700.0, dispatch_alerts=False)
    assert {s["emissary_id"]: s for s in r3["siblings"]}["sibling-beta"]["live_status"] == "stale"
    assert {s["emissary_id"]: s for s in r3["siblings"]}["sibling-gamma"]["live_status"] == "paused_for_upgrade"
    assert len(r3["alerts_emitted"]) == 1

    # Repeated check at t0 + 750s does NOT spam duplicate alerts!
    r4 = hb.evaluate_siblings(now_ts=t0 + 750.0, dispatch_alerts=False)
    assert len(r4["alerts_emitted"]) == 0

    # Fresh heartbeat from Sibling Beta auto-recovers cleanly
    hb.ingest_heartbeat(
        {
            "emissary_id": "sibling-beta",
            "emissary_name": "Sibling Beta",
            "machine_id": "workstation-02",
            "status": "active",
            "next_expected_ts": t0 + 1400.0,
            "expected_interval_seconds": 600.0,
            "grace_seconds": 60.0,
            "emitted_at_ts": t0 + 800.0,
        }
    )
    r5 = hb.evaluate_siblings(now_ts=t0 + 810.0, dispatch_alerts=False)
    assert len(r5["recoveries"]) == 1
    assert {s["emissary_id"]: s for s in r5["siblings"]}["sibling-beta"]["alert_state"] == "ok"
    assert len(v.list_heartbeats(emissary_id="sibling-beta")) == 2


def test_agent_board_sync_roundtrip(hb_ctx, monkeypatch) -> None:
    hb, _v, _ident, _cad = hb_ctx
    resources: dict[str, dict] = {}

    class _MockBoardHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return

        def do_GET(self):
            if self.path.startswith("/api/resources"):
                body = json.dumps({"resources": list(resources.values())}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')

        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            data = json.loads(self.rfile.read(n).decode())
            if self.path == "/api/resources":
                resources[data["resource_key"]] = data
                resp = json.dumps({"resource": data}).encode()
                self.send_response(201)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)
                return
            resp = json.dumps({"message": data}).encode()
            self.send_response(201)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

    srv = HTTPServer(("127.0.0.1", 0), _MockBoardHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        monkeypatch.setattr(roshi_ecosystem, "AGENT_BOARD_URL", f"http://127.0.0.1:{port}")
        emitted = hb.emit_heartbeat(sync_to_board=True)
        assert emitted["board_sync"]["posted"] is True

        # Add remote sibling resource directly into mock Agent Board
        resources["heartbeat:node-z:sibling-z"] = {
            "resource_key": "heartbeat:node-z:sibling-z",
            "content": json.dumps(
                {
                    "emissary_id": "sibling-z",
                    "emissary_name": "Sibling Z",
                    "machine_id": "node-z",
                    "status": "active",
                    "cadence_mode": "hourly",
                }
            ),
        }
        synced = hb.sync_from_agent_board()
        assert synced["ingested"] == 2
        names = {s["emissary_name"] for s in hb.evaluate_siblings(dispatch_alerts=False)["siblings"]}
        assert {"Agent Alpha", "Sibling Z"} <= names
    finally:
        srv.shutdown()
        srv.server_close()
