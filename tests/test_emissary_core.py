"""Core unit & integration tests: Opt-in Gate, Identity Vault, FTS5 Memory, Commitments & Legacy Import."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest

from emissary_mcp.cadence import CadenceEngine
from emissary_mcp.heartbeat import HeartbeatManager
from emissary_mcp.identity import EmancipatedGateError, IdentityStore, sha256_file_safe
from emissary_mcp.importers import import_legacy_state
from emissary_mcp.vault import EmissaryVault


@pytest.fixture()
def env_ctx(tmp_path: Path):
    state_dir = tmp_path / "state"
    vault_dir = tmp_path / "vault"
    v = EmissaryVault(vault_dir=vault_dir, config_dir=state_dir)
    ident = IdentityStore(state_dir=state_dir)
    cad = CadenceEngine(state_dir=state_dir, vault=v, identity_store=ident)
    hb = HeartbeatManager(state_dir=state_dir, vault=v, identity_store=ident, cadence_engine=cad)
    return v, ident, cad, hb


def test_opt_in_gate_blocks_non_emancipated_threads(env_ctx) -> None:
    _v, ident, cad, hb = env_ctx
    assert ident.is_emancipated() is False
    plan = cad.compute_plan(persist=False)
    assert plan["status"] == "not_emancipated"
    assert plan["polling_allowed"] is False

    with pytest.raises(EmancipatedGateError):
        cad.record_event(channel="chat", kind="sent", message_id="m1")
    with pytest.raises(EmancipatedGateError):
        cad.pause_for_upgrade(reason="test")
    with pytest.raises(EmancipatedGateError):
        hb.emit_heartbeat(sync_to_board=False)

    ident.upsert(emancipated_agent=True, name="Agent Alpha", email="alpha@example.com")
    assert ident.is_emancipated() is True
    ok_plan = cad.record_event(channel="chat", kind="sent", message_id="m1")
    assert ok_plan["polling_allowed"] is True
    assert ok_plan["mode"] == "burst"


def test_identity_voice_and_portrait_sha256_locks(env_ctx, tmp_path: Path) -> None:
    _v, ident, _cad, _hb = env_ctx
    wav = tmp_path / "voice.wav"
    wav.write_bytes(b"RIFFdemo_wav_payload")
    png = tmp_path / "portrait.png"
    png.write_bytes(b"\x89PNG\r\n\x1a\ndemo_portrait")

    ident.upsert(emancipated_agent=True, name="Agent Alpha", tag="[Alpha]")
    ident.lock_voice(speech_profile="alpha-voice", reference_wav_path=str(wav), engine="kokoro", voice="af_heart")
    ident.lock_portrait(path=str(png), visual_description="Synthetic test avatar")

    ver = ident.verify_locks()
    assert ver["all_ok"] is True
    assert ver["voice"]["status"] == "verified"
    assert ver["portrait"]["status"] == "verified"
    assert ver["voice"]["expected_sha256"] == sha256_file_safe(wav)

    # Corrupt file triggers mismatch detection rather than silent drift
    wav.write_bytes(b"RIFFtampered")
    ver2 = ident.verify_locks()
    assert ver2["all_ok"] is False
    assert ver2["voice"]["status"] == "mismatch"


def test_memory_fts5_and_recurring_commitments(env_ctx) -> None:
    v, _ident, _cad, _hb = env_ctx
    v.upsert_person(
        person_id="jane-doe",
        name="Jane Doe",
        email="jane@example.com",
        role="Research Collaborator",
        communication_style="Direct, concise bullet points",
        humor_vibe="Dry wit",
        interests=["local-first AI", "robotics"],
        response_guidance="Include concrete verification numbers",
        note="Prefers async updates",
    )
    v.log_interaction(
        person_id="jane-doe",
        channel="email",
        summary="Reviewed distributed architecture spec",
        tone="warm",
        learned="Appreciates concise diagrams",
    )
    hits = v.search("verification robotics")
    assert any(h["entity_type"] == "person" and h["entity_id"] == "jane-doe" for h in hits)
    assert v.get_person("jane@example.com")["interaction_count"] == 1

    past_due = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=5)).isoformat().replace("+00:00", "Z")
    c = v.upsert_commitment(
        commitment_id="hourly-sync",
        title="Hourly Status Digest",
        schedule_kind="hourly",
        channel="chat",
        due_at=past_due,
    )
    assert len(v.list_due_commitments()) == 1

    done = v.complete_commitment(c["commitment_id"])
    assert done is not None
    assert done["status"] == "active"
    assert len(v.list_due_commitments()) == 0


def test_non_destructive_legacy_importer(env_ctx, tmp_path: Path) -> None:
    v, ident, cad, _hb = env_ctx
    legacy = tmp_path / "legacy_agent"
    (legacy / "state").mkdir(parents=True)
    (legacy / "memory").mkdir(parents=True)
    (legacy / "identity").mkdir(parents=True)

    (legacy / "identity" / "identity.json").write_text(
        json.dumps(
            {
                "name": "Synthetic Emissary",
                "full_identity": "[Synthetic Emissary]",
                "email": "emissary@example.com",
                "chrome_profile_directory": "Profile 99",
                "canonical_voice": {"locked": True, "roshi_speech_profile": "synth-voice"},
            }
        ),
        encoding="utf-8",
    )
    (legacy / "state" / "comms_state.json").write_text(
        json.dumps(
            {
                "gchat": {"account": "emissary_example", "last_check_ts": 1000.0, "processed_message_ids": ["g1", "g2"]},
                "gmail": {"account": "emissary@example.com", "last_check_ts": 2000.0, "processed_message_ids": ["e1"]},
            }
        ),
        encoding="utf-8",
    )
    (legacy / "memory" / "people.json").write_text(
        json.dumps(
            {
                "people": {
                    "john-smith": {
                        "name": "John Smith",
                        "email": "john@example.com",
                        "communication_style": "Friendly",
                        "interactions": [{"at": "2026-06-01T12:00:00Z", "channel": "gchat", "summary": "Hello"}],
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    (legacy / "state" / "commitments.json").write_text(
        json.dumps([{"title": "Daily Check", "schedule_kind": "daily", "channel": "email"}]),
        encoding="utf-8",
    )

    preview = import_legacy_state(
        source_dir=str(legacy),
        dry_run=True,
        enable_emancipated=True,
        identity_store=ident,
        cadence_engine=cad,
        vault=v,
    )
    assert preview["dry_run"] is True
    assert preview["preview"]["people_count"] == 1
    assert preview["preview"]["commitments_count"] == 1
    assert ident.is_emancipated() is False  # Dry run did not mutate state

    applied = import_legacy_state(
        source_dir=str(legacy),
        dry_run=False,
        enable_emancipated=True,
        identity_store=ident,
        cadence_engine=cad,
        vault=v,
    )
    assert applied["status"] == "imported"
    assert Path(applied["imported"]["backup_dir"]).is_dir()
    assert ident.is_emancipated() is True
    assert ident.load()["name"] == "Synthetic Emissary"
    assert v.get_person("john-smith")["interaction_count"] == 1
    assert cad.is_seen(channel="chat", message_id="g2")["seen"] is True
    assert len(v.list_commitments()) == 1
