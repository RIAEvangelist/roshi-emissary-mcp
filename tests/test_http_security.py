"""HTTP/HTTPS security regression tests for Roshi's Emissary MCP."""

from __future__ import annotations

import http.client
import json
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from emissary_mcp import dashboard as dash_mod
from emissary_mcp import hosting as host_mod
from emissary_mcp.cadence import CadenceEngine
from emissary_mcp.dashboard import _EmissaryHandler, create_dashboard_server
from emissary_mcp.heartbeat import HeartbeatManager
from emissary_mcp.hosting import enable_intranet, load_hosting_config
from emissary_mcp.identity import IdentityStore
from emissary_mcp.lan_share import (
    evaluate_http_security,
    is_allowed_host_header,
    is_allowed_request_origin,
)
from emissary_mcp.vault import EmissaryVault


def _raw_http(
    port: int,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5.0)
    try:
        conn.request(method, path, body=body, headers=dict(headers or {}))
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, {k.lower(): v for k, v in resp.getheaders()}, raw
    finally:
        conn.close()


def test_http_security_unit_helpers() -> None:
    assert is_allowed_host_header("127.0.0.1:8825", local_hostname="roshi.emissary.local") is True
    assert is_allowed_host_header("roshi.emissary.local", local_hostname="roshi.emissary.local") is True
    assert is_allowed_host_header("roshi.emissary.localhost", local_hostname="roshi.emissary.local") is True
    assert is_allowed_host_header("evil.example:9999", local_hostname="roshi.emissary.local") is False

    assert is_allowed_request_origin("https://ai.precrisis.ai", path="/api/v1/health", local_hostname="roshi.emissary.local") is True
    assert is_allowed_request_origin("https://app.bosslibraries.com", path="/api/v1/health", local_hostname="roshi.emissary.local") is True
    assert is_allowed_request_origin("https://sub.thewizardnexus.com", path="/api/v1/health", local_hostname="roshi.emissary.local") is True
    assert is_allowed_request_origin("https://ai.precrisis.ai", path="/api/v1/hosting", local_hostname="roshi.emissary.local") is False
    assert is_allowed_request_origin("https://evil.example", path="/api/v1/health", local_hostname="roshi.emissary.local") is False

    sec = evaluate_http_security("GET", "/api/v1/health", {"Host": "evil.example:9999"}, local_hostname="roshi.emissary.local")
    assert sec["allowed"] is False and sec["status"] == 421


def test_emissary_http_security_live_wrapped_and_native(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ROSHI_SERVER_MANAGER_AUTO_REGISTER", "0")
    monkeypatch.setattr(dash_mod, "register_with_server_manager", lambda **_kw: {"registered": False})
    monkeypatch.setattr(host_mod, "register_with_server_manager", lambda **_kw: {"registered": False})
    state_dir = tmp_path / "state"
    vault_dir = tmp_path / "vault"
    v = EmissaryVault(vault_dir=vault_dir, config_dir=state_dir)
    ident = IdentityStore(state_dir=state_dir)
    ident.upsert(emancipated_agent=True, name="Sec Test")

    srv, port = create_dashboard_server(port=0, vault=v, start_watcher=False)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        # 1. Host DNS-rebinding protection -> 421 + nosniff
        st, hdrs, _ = _raw_http(port, "GET", "/api/v1/health", headers={"Host": "evil.example:9999", "Connection": "close"})
        assert st == 421
        assert hdrs.get("x-content-type-options") == "nosniff"

        st_lh, hdr_lh, _ = _raw_http(port, "GET", "/api/v1/health", headers={"Host": "roshi.emissary.local", "Connection": "close"})
        assert st_lh == 200
        assert hdr_lh.get("x-content-type-options") == "nosniff"

        # 2. Cross-origin / Referer / Sec-Fetch-Site mutating POST -> 403 and NO state mutation
        payload = json.dumps({"person_id": "csrf-evil", "name": "Evil Person"}).encode("utf-8")
        for bad_hdrs in (
            {"Origin": "https://evil.example"},
            {"Referer": "https://evil.example/evil.html"},
            {"Sec-Fetch-Site": "cross-site"},
        ):
            st_c, hdr_c, _ = _raw_http(
                port,
                "POST",
                "/api/v1/people",
                headers={
                    "Host": f"127.0.0.1:{port}",
                    "Content-Type": "application/json",
                    "Connection": "close",
                    **bad_hdrs,
                },
                body=payload,
            )
            assert st_c == 403
            assert hdr_c.get("x-content-type-options") == "nosniff"
            assert v.get_person("csrf-evil") is None

        # 3. Chrome PNA OPTIONS preflight rejection
        st_pna, hdr_pna, _ = _raw_http(
            port,
            "OPTIONS",
            "/api/v1/health",
            headers={
                "Host": f"127.0.0.1:{port}",
                "Origin": "https://evil.example",
                "Access-Control-Request-Private-Network": "true",
                "Connection": "close",
            },
        )
        assert st_pna == 403
        assert "access-control-allow-origin" not in hdr_pna
        assert "access-control-allow-private-network" not in hdr_pna
        assert hdr_pna.get("x-content-type-options") == "nosniff"

        st_pna_ok, hdr_pna_ok, _ = _raw_http(
            port,
            "OPTIONS",
            "/api/v1/health",
            headers={
                "Host": f"127.0.0.1:{port}",
                "Origin": "https://ai.precrisis.ai",
                "Access-Control-Request-Private-Network": "true",
                "Connection": "close",
            },
        )
        assert st_pna_ok == 204
        assert hdr_pna_ok.get("access-control-allow-origin") == "https://ai.precrisis.ai"
        assert hdr_pna_ok.get("access-control-allow-private-network") == "true"
        assert hdr_pna_ok.get("x-content-type-options") == "nosniff"

        # 4. Valid loopback GET / POST succeeds with nosniff
        st_root, hdr_root, _ = _raw_http(port, "GET", "/", headers={"Host": f"127.0.0.1:{port}", "Connection": "close"})
        assert st_root == 200
        assert hdr_root.get("x-content-type-options") == "nosniff"

        st_ok, hdr_ok, _ = _raw_http(
            port,
            "POST",
            "/api/v1/people",
            headers={"Host": f"127.0.0.1:{port}", "Content-Type": "application/json", "Connection": "close"},
            body=json.dumps({"person_id": "good-person", "name": "Good Person"}).encode("utf-8"),
        )
        assert st_ok == 200
        assert hdr_ok.get("x-content-type-options") == "nosniff"
        assert v.get_person("good-person") is not None

        # 5. LAN Bearer auth continues working in intranet mode
        enable_intranet(state_dir=state_dir, port=port)
        tok = load_hosting_config(state_dir, port=port)["bearer_token"]
        assert _raw_http(port, "GET", "/api/v1/overview", headers={"Host": f"127.0.0.1:{port}", "X-Forwarded-For": "192.168.1.44", "Connection": "close"})[0] == 401
        st_lan, hdr_lan, _ = _raw_http(
            port,
            "GET",
            "/api/v1/overview",
            headers={
                "Host": f"127.0.0.1:{port}",
                "X-Forwarded-For": "192.168.1.44",
                "Authorization": f"Bearer {tok}",
                "Connection": "close",
            },
        )
        assert st_lan == 200
        assert hdr_lan.get("x-content-type-options") == "nosniff"

        # 6. Native unwrapped _EmissaryHandler directly enforces 421 / 403 / PNA / nosniff
        monkeypatch.setattr(dash_mod, "wrap_handler_with_lan_share", lambda cls, **kw: cls)
        native_srv, native_port = create_dashboard_server(port=0, vault=v, start_watcher=False)
        threading.Thread(target=native_srv.serve_forever, daemon=True).start()
        try:
            assert _raw_http(native_port, "GET", "/api/v1/health", headers={"Host": "evil.example:9999", "Connection": "close"})[0] == 421
            assert (
                _raw_http(
                    native_port,
                    "OPTIONS",
                    "/api/v1/health",
                    headers={
                        "Host": f"127.0.0.1:{native_port}",
                        "Origin": "https://evil.example",
                        "Access-Control-Request-Private-Network": "true",
                        "Connection": "close",
                    },
                )[0]
                == 403
            )
            st_n, hdr_n, _ = _raw_http(
                native_port, "GET", "/api/v1/health", headers={"Host": f"127.0.0.1:{native_port}", "Connection": "close"}
            )
            assert st_n == 200
            assert hdr_n.get("x-content-type-options") == "nosniff"
        finally:
            native_srv.shutdown()
            native_srv.server_close()
    finally:
        srv.shutdown()
        srv.server_close()
