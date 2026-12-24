"""Zero-PII tests for POST /api/v1/cadence/channel and probe_timeout_seconds."""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request
from pathlib import Path

from emissary_mcp.dashboard import create_dashboard_server
from emissary_mcp.identity import IdentityStore
from emissary_mcp.vault import EmissaryVault


def _post_json(url: str, payload: dict) -> tuple[int, dict]:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=5.0) as resp:
            return int(resp.status), json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return int(exc.code), json.loads(exc.read().decode("utf-8"))


def test_cadence_channel_endpoint_configures_and_reports_emancipation(tmp_path: Path) -> None:
    state_dir = tmp_path / "state"
    vault_dir = tmp_path / "vault"
    vault = EmissaryVault(vault_dir=vault_dir, config_dir=state_dir)
    ident = IdentityStore(state_dir=state_dir)
    ident.upsert(emancipated_agent=False, name="Non-Emancipated Test")

    server, port = create_dashboard_server(port=0, vault=vault, start_watcher=False)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{port}/api/v1/cadence/channel"
        # Missing channel rejected cleanly
        code_bad, body_bad = _post_json(url, {"label": "Empty"})
        assert code_bad == 400
        assert body_bad["status"] == "error"

        # Configuring while non-emancipated persists definition safely without enabling polling
        code, body = _post_json(
            url,
            {
                "channel": "chat_team",
                "label": "Team Google Chat",
                "account": "example_user",
                "burst_offsets": [60, 120, 300],
                "baseline_seconds": 1800,
                "min_delay_seconds": 10,
                "probe_command": ["python", "-m", "gchat_mcp.cli", "watch", "probe"],
                "probe_timeout_seconds": 45,
            },
        )
        assert code == 200
        assert body["status"] == "configured"
        assert body["emancipated_agent"] is False
        assert body["polling_allowed"] is False
        assert body["channel"]["channel"] == "chat_team"
        assert body["channel"]["burst_offsets"] == [60, 120, 300]
        assert body["channel"]["baseline_seconds"] == 1800
        assert body["channel"]["min_delay_seconds"] == 10
        assert body["channel"]["probe_timeout_seconds"] == 45
        assert body["channel"]["probe_command"] == ["python", "-m", "gchat_mcp.cli", "watch", "probe"]

        # Enabling emancipated_agent reflects polling_allowed=True on subsequent update
        ident.upsert(emancipated_agent=True, name="Emancipated Test")
        code2, body2 = _post_json(
            url,
            {"channel": "chat_team", "probe_timeout_seconds": 5},  # clamped to >= 15s
        )
        assert code2 == 200
        assert body2["emancipated_agent"] is True
        assert body2["polling_allowed"] is True
        assert body2["channel"]["probe_timeout_seconds"] == 15
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3.0)
