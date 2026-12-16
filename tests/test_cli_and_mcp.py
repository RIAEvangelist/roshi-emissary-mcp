"""End-to-end tests for FastMCP tool entrypoints and standalone `roshi-emissary-cli`."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from emissary_mcp import cli, server


@pytest.fixture()
def isolated_home(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("TWIN_ROSHI_HOME", str(tmp_path / "twin_home"))
    monkeypatch.delenv("ANTIGRAVITY_CONVERSATION_ID", raising=False)
    monkeypatch.delenv("ANTIGRAVITY_LS_ADDRESS", raising=False)
    from emissary_mcp import cadence as cadence_mod
    from emissary_mcp import heartbeat as hb_mod

    monkeypatch.setattr(cadence_mod, "post_agent_board_message", lambda **_kw: {"posted": False})
    monkeypatch.setattr(cadence_mod, "trigger_agent_board_restart_recovery", lambda **_kw: {"notified": False})
    monkeypatch.setattr(hb_mod, "post_agent_board_resource", lambda **_kw: {"posted": False})
    monkeypatch.setattr(hb_mod, "post_agent_board_message", lambda **_kw: {"posted": False})
    monkeypatch.setattr(hb_mod, "notify_speech", lambda *_a, **_kw: {"sent": False})
    return tmp_path


def test_mcp_tools_end_to_end(isolated_home: Path) -> None:
    doc = json.loads(server.emissary_doctor())
    assert doc["service_id"] == "roshi-emissary-mcp"
    assert doc["identity"]["emancipated_agent"] is False

    # Gated before opt-in
    gated_cad = json.loads(server.manage_cadence(action="record_event", channel="chat", kind="sent"))
    assert gated_cad["status"] == "not_emancipated"

    # Opt in via manage_identity
    init_res = json.loads(
        server.manage_identity(
            action="init",
            name="Agent Tool Test",
            email="tooltest@example.com",
            accounts={"chat": "tooltest_chat"},
        )
    )
    assert init_res["identity"]["emancipated_agent"] is True

    # Cadence + pause/resume
    burst = json.loads(server.manage_cadence(action="record_event", channel="chat", kind="sent", message_id="m-1"))
    assert burst["mode"] == "burst"
    paused = json.loads(server.manage_cadence(action="pause_for_upgrade", reason="Tool test upgrade"))
    assert paused["status"] == "paused_for_upgrade"
    resumed = json.loads(server.manage_cadence(action="resume", trigger="tool_test"))
    assert resumed["status"] == "resumed"
    assert resumed["catchup_immediately"] is True

    # Heartbeat emit & check
    hb_em = json.loads(server.manage_heartbeat(action="emit", sync_to_board=False))
    assert hb_em["status"] == "emitted"
    hb_chk = json.loads(server.manage_heartbeat(action="check_staleness", dispatch_alerts=False))
    assert hb_chk["count"] >= 1

    # Memory & commitments
    mem = json.loads(
        server.manage_memory(
            action="upsert",
            person_id="sam-lee",
            name="Sam Lee",
            communication_style="Friendly and concise",
        )
    )
    assert mem["status"] == "saved"
    assert json.loads(server.manage_memory(action="search", query="concise"))["count"] == 1

    cmt = json.loads(server.manage_commitments(action="upsert", title="Weekly Review", schedule_kind="weekly"))
    assert cmt["status"] == "saved"
    assert json.loads(server.manage_commitments(action="complete", commitment_id=cmt["commitment"]["commitment_id"]))["status"] == "completed"


def test_cli_commands_smoke(isolated_home: Path, capsys) -> None:
    assert cli.main(["doctor"]) == 0
    assert json.loads(capsys.readouterr().out)["service_id"] == "roshi-emissary-mcp"

    # Non-emancipated CLI wait/cadence exits cleanly with code 2
    assert cli.main(["cadence", "record-event", "--channel", "chat", "--kind", "sent"]) == 2
    assert json.loads(capsys.readouterr().out)["status"] == "not_emancipated"

    assert cli.main(["identity", "init", "--name", "CLI Emissary", "--emancipated"]) == 0
    capsys.readouterr()

    assert cli.main(["heartbeat", "emit", "--no-board"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "emitted"

    assert cli.main(["clients"]) == 0
    clients = json.loads(capsys.readouterr().out)
    assert "hermes_openclaw" in clients
