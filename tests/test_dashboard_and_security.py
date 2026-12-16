"""Tests for Emissary Studio HTTP/SSE API, LAN Bearer Auth, Process Identity & QR Pairing."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from pathlib import Path

from emissary_mcp.dashboard import DASHBOARD_HTML, create_dashboard_server
from emissary_mcp.hosting import enable_intranet, get_hosting_status
from emissary_mcp.identity import IdentityStore
from emissary_mcp.lan_share import build_qr_matrix, render_qr_svg
from emissary_mcp.process_identity import build_vs_version_info_bytes
from emissary_mcp.vault import EmissaryVault


def _req(url: str, *, method: str = "GET", body: dict | None = None, headers: dict[str, str] | None = None) -> tuple[int, dict | str]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = dict(headers or {})
    if data is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=3.0) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            try:
                return resp.status, json.loads(raw)
            except Exception:
                return resp.status, raw
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            return err.code, json.loads(raw)
        except Exception:
            return err.code, raw


def test_dashboard_endpoints_and_lan_auth(tmp_path: Path, monkeypatch) -> None:
    from emissary_mcp import dashboard as dash_mod
    from emissary_mcp import hosting as host_mod

    monkeypatch.setattr(dash_mod, "register_with_server_manager", lambda **_kw: {"registered": False})
    monkeypatch.setattr(host_mod, "register_with_server_manager", lambda **_kw: {"registered": False})
    state_dir = tmp_path / "state"
    vault_dir = tmp_path / "vault"
    v = EmissaryVault(vault_dir=vault_dir, config_dir=state_dir)
    IdentityStore(state_dir=state_dir).upsert(emancipated_agent=True, name="Studio Test")

    srv, port = create_dashboard_server(port=0, vault=v, start_watcher=False)
    import threading

    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    base = f"http://127.0.0.1:{port}"
    try:
        st, health = _req(f"{base}/api/v1/health")
        assert st == 200
        assert health["status"] == "ok"
        assert health["emancipated_agent"] is True

        st_m, manifest = _req(f"{base}/manifest.webmanifest")
        assert st_m == 200
        assert manifest["start_url"] == "/"

        st_html, html = _req(f"{base}/")
        assert st_html == 200
        assert "Roshi's Emissary Studio" in str(html)
        assert "mokugyo.png" in str(html)

        # LAN simulation via X-Forwarded-For blocked in local_only mode
        st_lan, _ = _req(f"{base}/api/v1/overview", headers={"X-Forwarded-For": "192.168.1.44"})
        assert st_lan == 403

        # Opt-in intranet enforces Bearer auth and keeps POST host_only
        h_info = enable_intranet(state_dir=state_dir, port=port)
        assert h_info["mode"] == "intranet"
        assert "..." in h_info["token_preview"]  # Never leaks raw token in status
        tok = json.loads((state_dir / "hosting.json").read_text(encoding="utf-8"))["bearer_token"]

        st_unauth, _ = _req(f"{base}/api/v1/overview", headers={"X-Forwarded-For": "192.168.1.44"})
        assert st_unauth == 401

        st_auth, ov = _req(
            f"{base}/api/v1/overview",
            headers={"X-Forwarded-For": "192.168.1.44", "Authorization": f"Bearer {tok}"},
        )
        assert st_auth == 200
        assert ov["identity"]["name"] == "Studio Test"

        st_mut, _ = _req(
            f"{base}/api/v1/identity",
            method="POST",
            body={"name": "Remote Hijack"},
            headers={"X-Forwarded-For": "192.168.1.44", "Authorization": f"Bearer {tok}"},
        )
        assert st_mut == 403

        # Loopback mutation works cleanly
        st_ok, res = _req(f"{base}/api/v1/people", method="POST", body={"person_id": "test-user", "name": "Test User"})
        assert st_ok == 200
        assert res["person"]["name"] == "Test User"
    finally:
        srv.shutdown()
        srv.server_close()


def test_qr_and_process_identity_helpers() -> None:
    mat = build_qr_matrix("https://roshi.emissary.local/#pair=test")
    assert len(mat) >= 21
    svg = render_qr_svg("https://roshi.emissary.local/#pair=test")
    assert svg.startswith("<svg")
    ver_blob = build_vs_version_info_bytes(
        file_description="Roshi's Emissary MCP",
        product_name="Roshi's Emissary MCP",
    )
    assert b"V\x00S\x00_\x00V\x00E\x00R\x00S\x00I\x00O\x00N\x00_\x00I\x00N\x00F\x00O" in ver_blob
    assert "toggleTheater" in DASHBOARD_HTML
    assert "toggleFullscreen" in DASHBOARD_HTML
