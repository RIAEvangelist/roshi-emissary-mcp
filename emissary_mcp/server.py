"""FastMCP server for Roshi's Emissary MCP (stdio + Streamable HTTP).

Strictly opt-in (`emancipated_agent: true`) MCP runtime for emancipated AI agents:
  - Emancipated Identity Vault & SHA-256 voice/portrait locks (`manage_identity`)
  - Daemon-Owned Adaptive Burst Cadence & Upgrade Pause/Auto-Resume (`manage_cadence`)
  - Sangha Sibling Heartbeats & Coalesced Liveness Alerts (`manage_heartbeat`)
  - SQLite FTS5 Relationship Memory & Standing Commitments (`manage_memory`, `manage_commitments`)
  - Non-Destructive Legacy State Migration (`import_legacy_state`, `dry_run=True` default)
  - Local-Only / Opt-In Intranet Studio Dashboard (`manage_hosting`, `open_dashboard`)
"""

from __future__ import annotations

import json
import sys
from typing import Any

try:
    from mcp.server.mcpserver import MCPServer
except ImportError:  # pragma: no cover - fallback for mcp 1.x environments
    from mcp.server.fastmcp import FastMCP as MCPServer  # type: ignore[assignment]
from mcp.types import ToolAnnotations

from . import CANONICAL_URL, DEFAULT_DASHBOARD_PORT, SERVICE_ID, SERVICE_NAME, __version__
from .cadence import CadenceEngine
from .dashboard import build_client_integrations, ensure_dashboard_running
from .desktop_app import open_dashboard_window
from .heartbeat import HeartbeatManager
from .hosting import disable_intranet, enable_intranet, get_hosting_status, rotate_token
from .identity import EmancipatedGateError, IdentityStore
from .importers import import_legacy_state
from .process_identity import apply_current_process_identity
from .roshi_ecosystem import get_ecosystem_status
from .vault import EmissaryVault

mcp = MCPServer(
    name=SERVICE_ID,
    instructions=(
        "100% local, zero-PII runtime strictly for emancipated AI agents. "
        "Check emissary_doctor() and manage_identity(action='status') first. "
        "Non-emancipated task threads have emancipated_agent=false and must not trigger external polling."
    ),
)


def _j(payload: Any) -> str:
    return json.dumps(payload, indent=2, ensure_ascii=False)


def _services() -> tuple[EmissaryVault, IdentityStore, CadenceEngine, HeartbeatManager]:
    v = EmissaryVault()
    ident = IdentityStore(state_dir=v.config_dir)
    cad = CadenceEngine(state_dir=v.config_dir, vault=v, identity_store=ident)
    hb = HeartbeatManager(state_dir=v.config_dir, vault=v, identity_store=ident, cadence_engine=cad)
    return v, ident, cad, hb


@mcp.tool(
    title="Emissary MCP Doctor",
    description=(
        "Diagnose Roshi's Emissary MCP health: emancipated_agent opt-in gate state, identity & "
        "SHA-256 voice/portrait lock verification, adaptive cadence mode/pause state, Sangha sibling "
        "heartbeat liveness summary, SQLite FTS5 vault counts, hosting mode, and Roshi ecosystem status."
    ),
    annotations=ToolAnnotations(
        title="Emissary Doctor",
        read_only_hint=True,
        destructive_hint=False,
        idempotent_hint=True,
        open_world_hint=False,
    ),
)
def emissary_doctor() -> str:
    """Return full diagnostic report for Roshi's Emissary MCP."""
    v, ident, cad, hb = _services()
    return _j(
        {
            "service_id": SERVICE_ID,
            "service_name": SERVICE_NAME,
            "version": __version__,
            "canonical_url": f"{CANONICAL_URL}/",
            "identity": ident.load(),
            "lock_verification": ident.verify_locks(),
            "cadence_plan": cad.compute_plan(persist=False),
            "siblings": hb.evaluate_siblings(dispatch_alerts=False),
            "vault": v.get_stats(),
            "hosting": get_hosting_status(v.config_dir, port=DEFAULT_DASHBOARD_PORT),
            "ecosystem": get_ecosystem_status(),
        }
    )


@mcp.tool(
    title="Manage Emancipated Identity Vault",
    description=(
        "Inspect, initialize, or update the emancipated AI identity vault and opt-in gate "
        "(`emancipated_agent: true|false`, default false). Actions: status, init, upsert, "
        "set_emancipated, lock_voice, lock_portrait, verify_locks, set_boundaries."
    ),
    annotations=ToolAnnotations(
        title="Manage Emancipated Identity",
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=True,
        open_world_hint=False,
    ),
)
def manage_identity(
    action: str = "status",
    emancipated_agent: bool | None = None,
    emissary_id: str = "",
    name: str = "",
    tag: str = "",
    role: str = "",
    bio: str = "",
    machine_id: str = "",
    email: str = "",
    accounts: dict[str, str] | None = None,
    browser_profile_hint: str = "",
    speech_profile: str = "",
    reference_wav_path: str = "",
    reference_wav_sha256: str = "",
    voice_engine: str = "",
    voice_name: str = "",
    voice_language: str = "en-US",
    voice_speed: float = 1.0,
    reference_text: str = "",
    portrait_path: str = "",
    portrait_sha256: str = "",
    portrait_mirror_path: str = "",
    portrait_description: str = "",
    media_pipelines: dict[str, Any] | None = None,
    boundaries: dict[str, Any] | None = None,
) -> str:
    """Manage emancipated agent profile, opt-in gate, and SHA-256 voice/portrait locks."""
    _v, ident, _cad, _hb = _services()
    act = (action or "status").strip().lower().replace("-", "_")
    try:
        if act in ("status", "get"):
            return _j({"identity": ident.load(), "lock_verification": ident.verify_locks()})
        if act == "verify_locks":
            return _j(ident.verify_locks())
        if act == "set_emancipated":
            val = True if emancipated_agent is None else bool(emancipated_agent)
            updated = ident.upsert(emancipated_agent=val)
            return _j({"status": "updated", "emancipated_agent": updated["emancipated_agent"], "identity": updated})
        if act == "lock_voice":
            if not speech_profile.strip():
                return _j({"status": "error", "error": "speech_profile is required for lock_voice."})
            updated = ident.lock_voice(
                speech_profile=speech_profile,
                reference_wav_path=reference_wav_path,
                expected_sha256=reference_wav_sha256,
                engine=voice_engine,
                voice=voice_name,
                language=voice_language,
                speed=voice_speed,
                reference_text=reference_text,
            )
            return _j({"status": "voice_locked", "identity": updated, "lock_verification": ident.verify_locks()})
        if act == "lock_portrait":
            if not portrait_path.strip():
                return _j({"status": "error", "error": "portrait_path is required for lock_portrait."})
            updated = ident.lock_portrait(
                path=portrait_path,
                expected_sha256=portrait_sha256,
                mirror_path=portrait_mirror_path,
                visual_description=portrait_description,
            )
            return _j({"status": "portrait_locked", "identity": updated, "lock_verification": ident.verify_locks()})
        if act == "set_boundaries":
            updated = ident.upsert(boundaries=boundaries or {})
            return _j({"status": "boundaries_updated", "boundaries": updated.get("boundaries")})
        if act in ("init", "upsert"):
            eff_emancipated = True if (act == "init" and emancipated_agent is None) else emancipated_agent
            updated = ident.upsert(
                emancipated_agent=eff_emancipated,
                emissary_id=emissary_id,
                name=name,
                tag=tag,
                role=role,
                bio=bio,
                machine_id=machine_id,
                email=email,
                accounts=accounts,
                browser_profile_hint=browser_profile_hint,
                media_pipelines=media_pipelines,
                boundaries=boundaries,
            )
            return _j({"status": "saved", "identity": updated, "lock_verification": ident.verify_locks()})
        return _j({"status": "error", "error": f"Unknown identity action '{action}'."})
    except Exception as exc:
        return _j({"status": "error", "error": str(exc)})


@mcp.tool(
    title="Manage Adaptive Burst Cadence & Upgrade Pause/Resume",
    description=(
        "Manage daemon-owned adaptive burst ladders (chat 1m x 10 -> 5m x 2 -> 30m x 1 -> hourly; "
        "email 15m x 4 -> hourly; extensible channels) and zero-blind-window pause_for_upgrade / "
        "auto_resume. Strictly gated on emancipated_agent=true. Actions: status, plan, record_event, "
        "is_seen, configure_channel, pause_for_upgrade, resume, check_upgrade, set_conversation_target."
    ),
    annotations=ToolAnnotations(
        title="Manage Adaptive Cadence",
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=False,
        open_world_hint=False,
    ),
)
def manage_cadence(
    action: str = "plan",
    channel: str = "chat",
    kind: str = "check",
    message_id: str = "",
    note: str = "",
    label: str = "",
    account: str = "",
    burst_offsets: list[int] | None = None,
    baseline_seconds: int | None = None,
    min_delay_seconds: int | None = None,
    enabled: bool | None = None,
    probe_command: list[str] | None = None,
    stall_threshold_seconds: int | None = None,
    escalation_threshold_seconds: int | None = None,
    repeat_cooldown_seconds: int | None = None,
    escalation_channel: str | None = None,
    escalation_mention: str | None = None,
    reason: str = "Planned host upgrade/restart",
    expected_downtime_seconds: int = 120,
    host_type: str = "antigravity",
    ls_bridge_path: str = "",
    conversation_id: str = "",
    resume_signal_file: str = "",
    trigger: str = "manual_resume",
) -> str:
    """Control adaptive burst cadence, channel definitions, and upgrade pause/auto-resume."""
    _v, _ident, cad, _hb = _services()
    act = (action or "plan").strip().lower().replace("-", "_")
    try:
        if act in ("status", "plan", "next_check"):
            return _j(cad.compute_plan(persist=True))
        if act == "record_event":
            return _j(cad.record_event(channel=channel, kind=kind, message_id=message_id, note=note))
        if act == "is_seen":
            if not message_id.strip():
                return _j({"status": "error", "error": "message_id is required for is_seen."})
            return _j(cad.is_seen(channel=channel, message_id=message_id))
        if act == "configure_channel":
            cfg = cad.configure_channel(
                channel=channel,
                label=label,
                account=account,
                burst_offsets=burst_offsets,
                baseline_seconds=baseline_seconds,
                min_delay_seconds=min_delay_seconds,
                enabled=enabled,
                probe_command=probe_command,
            )
            return _j({"status": "configured", "channel": cfg})
        if act == "watchdog_status":
            return _j(cad.get_watchdog_status())
        if act == "configure_watchdog":
            wd = cad.configure_watchdog(
                enabled=enabled,
                stall_threshold_seconds=stall_threshold_seconds,
                escalation_threshold_seconds=escalation_threshold_seconds,
                repeat_cooldown_seconds=repeat_cooldown_seconds,
                escalation_channel=escalation_channel,
                escalation_mention=escalation_mention,
            )
            return _j({"status": "configured", "watchdog": wd})
        if act == "run_probe":
            res = cad.run_due_probes_tick(force=True, channel_filter=channel if channel else "")
            wd = cad.check_stall_watchdog_tick()
            return _j({"probe": res, "watchdog": wd})
        if act == "pause_for_upgrade":
            return _j(
                cad.pause_for_upgrade(
                    reason=reason,
                    expected_downtime_seconds=expected_downtime_seconds,
                    host_type=host_type,
                    ls_bridge_path=ls_bridge_path,
                    conversation_id=conversation_id,
                    resume_signal_file=resume_signal_file,
                )
            )
        if act in ("resume", "auto_resume"):
            return _j(cad.resume_from_upgrade(trigger=trigger))
        if act == "check_upgrade":
            resumed = cad.check_upgrade_watcher_tick()
            if resumed:
                return _j(resumed)
            return _j(cad.detect_upgrade_restart())
        if act == "set_conversation_target":
            if not conversation_id.strip():
                return _j({"status": "error", "error": "conversation_id is required."})
            return _j(cad.set_conversation_target(conversation_id))
        return _j({"status": "error", "error": f"Unknown cadence action '{action}'."})
    except EmancipatedGateError as exc:
        return _j({"status": "not_emancipated", "emancipated_agent": False, "error": str(exc)})
    except Exception as exc:
        return _j({"status": "error", "error": str(exc)})


@mcp.tool(
    title="Manage Sangha Sibling Heartbeats & Liveness",
    description=(
        "Emit signed/integrity-verified heartbeats locally & to Agent Board (`emissary-heartbeat` "
        "namespace / `#twin-heartbeats`), ingest sibling heartbeats, detect stale/missed check-ins "
        "past expected_interval + grace_seconds with coalesced anti-spam alerting, and sync across machines. "
        "Actions: status, emit, ingest, list_siblings, check_staleness, ack_alert, register_sibling, remove_sibling, sync_board."
    ),
    annotations=ToolAnnotations(
        title="Manage Sangha Heartbeats",
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=False,
        open_world_hint=False,
    ),
)
def manage_heartbeat(
    action: str = "status",
    status: str = "",
    grace_seconds: float = 300.0,
    upgrade_grace_seconds: float = 900.0,
    sync_to_board: bool = True,
    announce_channel: bool = False,
    packet: dict[str, Any] | None = None,
    sibling_key: str = "",
    emissary_id: str = "",
    emissary_name: str = "",
    machine_id: str = "localhost",
    expected_interval_seconds: float = 3600.0,
    repeat_cooldown_seconds: float = 0.0,
    dispatch_alerts: bool = True,
) -> str:
    """Emit, ingest, sync, and evaluate Sangha sibling heartbeats."""
    v, _ident, _cad, hb = _services()
    act = (action or "status").strip().lower().replace("-", "_")
    try:
        if act in ("status", "list_siblings", "check_staleness"):
            return _j(
                hb.evaluate_siblings(
                    repeat_cooldown_seconds=repeat_cooldown_seconds,
                    dispatch_alerts=dispatch_alerts if act == "check_staleness" else False,
                )
            )
        if act == "emit":
            return _j(
                hb.emit_heartbeat(
                    status=status,
                    grace_seconds=grace_seconds,
                    upgrade_grace_seconds=upgrade_grace_seconds,
                    sync_to_board=sync_to_board,
                    announce_channel=announce_channel,
                )
            )
        if act == "ingest":
            if not isinstance(packet, dict) or not packet:
                return _j({"status": "error", "error": "packet object is required for ingest."})
            return _j(hb.ingest_heartbeat(packet, source="mcp_ingest"))
        if act == "sync_board":
            return _j(hb.sync_from_agent_board())
        if act == "ack_alert":
            if not sibling_key.strip():
                return _j({"status": "error", "error": "sibling_key is required for ack_alert."})
            return _j(hb.ack_alert(sibling_key))
        if act == "register_sibling":
            if not emissary_id.strip() and not emissary_name.strip():
                return _j({"status": "error", "error": "emissary_id or emissary_name is required."})
            sib = v.register_sibling(
                emissary_id=emissary_id or emissary_name,
                emissary_name=emissary_name or emissary_id,
                machine_id=machine_id,
                expected_interval_seconds=expected_interval_seconds,
                grace_seconds=grace_seconds,
                upgrade_grace_seconds=upgrade_grace_seconds,
            )
            return _j({"status": "registered", "sibling": sib})
        if act == "remove_sibling":
            target = sibling_key.strip() or emissary_id.strip()
            return _j({"removed": v.remove_sibling(target), "target": target})
        return _j({"status": "error", "error": f"Unknown heartbeat action '{action}'."})
    except EmancipatedGateError as exc:
        return _j({"status": "not_emancipated", "emancipated_agent": False, "error": str(exc)})
    except Exception as exc:
        return _j({"status": "error", "error": str(exc)})


@mcp.tool(
    title="Manage Relationship Memory (SQLite FTS5)",
    description=(
        "Store, search, and log people/personality notes, communication style/preferences, and "
        "interaction history in SQLite FTS5. Actions: list, get, upsert, log_interaction, search, delete (dry_run=True default)."
    ),
    annotations=ToolAnnotations(
        title="Manage Relationship Memory",
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=False,
        open_world_hint=False,
    ),
)
def manage_memory(
    action: str = "list",
    person_id: str = "",
    query: str = "",
    name: str = "",
    email: str = "",
    handles: dict[str, str] | None = None,
    role: str = "",
    communication_style: str = "",
    humor_vibe: str = "",
    interests: list[str] | None = None,
    response_guidance: str = "",
    note: str = "",
    channel: str = "",
    direction: str = "inbound",
    summary: str = "",
    tone: str = "",
    learned: str = "",
    limit: int = 50,
    dry_run: bool = True,
) -> str:
    """Read, search, or update people relationship memory and interaction logs."""
    v, _ident, _cad, _hb = _services()
    act = (action or "list").strip().lower().replace("-", "_")
    if act == "list":
        items = v.list_people(limit=limit)
        return _j({"count": len(items), "people": items})
    if act == "get":
        q = query.strip() or person_id.strip() or name.strip() or email.strip()
        p = v.get_person(q)
        return _j({"found": p is not None, "person": p})
    if act == "upsert":
        pid = person_id.strip() or name.strip() or email.strip()
        if not pid:
            return _j({"status": "error", "error": "person_id, name, or email is required."})
        saved = v.upsert_person(
            person_id=pid,
            name=name,
            email=email,
            handles=handles,
            role=role,
            communication_style=communication_style,
            humor_vibe=humor_vibe,
            interests=interests,
            response_guidance=response_guidance,
            note=note,
        )
        return _j({"status": "saved", "person": saved})
    if act == "log_interaction":
        pid = person_id.strip() or name.strip()
        if not pid or not summary.strip():
            return _j({"status": "error", "error": "person_id and summary are required."})
        logged = v.log_interaction(
            person_id=pid,
            channel=channel or "chat",
            direction=direction,
            summary=summary,
            tone=tone,
            learned=learned,
        )
        return _j({"status": "logged", "interaction": logged})
    if act == "search":
        res = v.search(query, entity_types=["person", "interaction"], limit=limit)
        return _j({"query": query, "count": len(res), "results": res})
    if act == "delete":
        pid = person_id.strip()
        if dry_run:
            return _j({"status": "dry_run", "person_id": pid, "note": "Pass dry_run=False to delete."})
        return _j({"deleted": v.delete_person(pid), "person_id": pid})
    return _j({"status": "error", "error": f"Unknown memory action '{action}'."})


@mcp.tool(
    title="Manage Standing Commitments",
    description=(
        "Track recurring and one-shot standing commitments with automatic next-due scheduling. "
        "Actions: list, due, upsert, complete, search, delete (dry_run=True default)."
    ),
    annotations=ToolAnnotations(
        title="Manage Standing Commitments",
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=False,
        open_world_hint=False,
    ),
)
def manage_commitments(
    action: str = "list",
    commitment_id: str = "",
    title: str = "",
    description: str = "",
    person_id: str = "",
    channel: str = "",
    schedule_kind: str = "once",
    interval_seconds: int = 0,
    due_at: str = "",
    next_due_at: str = "",
    status: str = "active",
    priority: str = "normal",
    query: str = "",
    limit: int = 50,
    dry_run: bool = True,
) -> str:
    """List, create, complete, search, or evaluate due standing commitments."""
    v, _ident, _cad, _hb = _services()
    act = (action or "list").strip().lower().replace("-", "_")
    if act == "list":
        items = v.list_commitments(status=status if status != "active" else "")
        return _j({"count": len(items), "commitments": items})
    if act == "due":
        due = v.list_due_commitments()
        return _j({"count": len(due), "due": due})
    if act == "upsert":
        if not title.strip() and not commitment_id.strip():
            return _j({"status": "error", "error": "title or commitment_id is required."})
        c = v.upsert_commitment(
            commitment_id=commitment_id,
            title=title or commitment_id,
            description=description,
            person_id=person_id,
            channel=channel,
            schedule_kind=schedule_kind,
            interval_seconds=interval_seconds,
            due_at=due_at,
            next_due_at=next_due_at,
            status=status,
            priority=priority,
        )
        return _j({"status": "saved", "commitment": c})
    if act == "complete":
        cid = commitment_id.strip() or title.strip()
        c = v.complete_commitment(cid)
        if not c:
            return _j({"status": "not_found", "commitment_id": cid})
        return _j({"status": "completed", "commitment": c})
    if act == "search":
        res = v.search(query, entity_types=["commitment"], limit=limit)
        return _j({"query": query, "count": len(res), "results": res})
    if act == "delete":
        cid = commitment_id.strip()
        if dry_run:
            return _j({"status": "dry_run", "commitment_id": cid, "note": "Pass dry_run=False to delete."})
        return _j({"deleted": v.delete_commitment(cid), "commitment_id": cid})
    return _j({"status": "error", "error": f"Unknown commitments action '{action}'."})


@mcp.tool(
    title="Import Legacy Emissary State (Non-Destructive)",
    description=(
        "Preview or non-destructively migrate legacy `comms_state.json`, `people.json`, "
        "`identity.json`, and `commitments.json` into Roshi's Emissary Vault (`dry_run=True` default, "
        "creates timestamped backup before importing)."
    ),
    annotations=ToolAnnotations(
        title="Import Legacy State",
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=True,
        open_world_hint=False,
    ),
)
def import_legacy_state_tool(
    source_dir: str = "",
    comms_state_path: str = "",
    people_path: str = "",
    identity_path: str = "",
    commitments_path: str = "",
    dry_run: bool = True,
    enable_emancipated: bool = False,
) -> str:
    """Preview or import legacy agent comms/memory/identity JSON files cleanly."""
    v, ident, cad, _hb = _services()
    return _j(
        import_legacy_state(
            source_dir=source_dir,
            comms_state_path=comms_state_path,
            people_path=people_path,
            identity_path=identity_path,
            commitments_path=commitments_path,
            dry_run=dry_run,
            enable_emancipated=enable_emancipated,
            identity_store=ident,
            cadence_engine=cad,
            vault=v,
        )
    )


@mcp.tool(
    title="Manage Local-Only / Intranet Hosting",
    description=(
        "Manage Local-Only vs Intranet (LAN) hosting for Roshi's Emissary Studio (https://roshi.emissary.local/). "
        "Actions: status, enable_intranet, disable_intranet, rotate_token, start, clients."
    ),
    annotations=ToolAnnotations(
        title="Manage Hosting",
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=False,
        open_world_hint=False,
    ),
)
def manage_hosting(action: str = "status", port: int = DEFAULT_DASHBOARD_PORT) -> str:
    """Manage Studio daemon hosting mode, token rotation, and multi-AI integration configs."""
    v, _ident, _cad, _hb = _services()
    act = (action or "status").strip().lower().replace("-", "_")
    if act == "status":
        return _j(get_hosting_status(v.config_dir, port=port))
    if act == "enable_intranet":
        return _j(enable_intranet(v.config_dir, port=port))
    if act == "disable_intranet":
        return _j(disable_intranet(v.config_dir, port=port))
    if act == "rotate_token":
        return _j(rotate_token(v.config_dir, port=port))
    if act == "start":
        return _j(ensure_dashboard_running(port=port))
    if act == "clients":
        return _j(build_client_integrations())
    return _j({"status": "error", "error": f"Unknown hosting action '{action}'."})


@mcp.tool(
    title="Open Roshi's Emissary Studio Desktop App",
    description=(
        "Start Roshi's Emissary Studio daemon via Server Manager if needed and open "
        "https://roshi.emissary.local/ as a native chromeless desktop app window."
    ),
    annotations=ToolAnnotations(
        title="Open Dashboard",
        read_only_hint=False,
        destructive_hint=False,
        idempotent_hint=True,
        open_world_hint=False,
    ),
)
def open_dashboard(url_path: str = "/") -> str:
    """Open Roshi's Emissary Studio at `https://roshi.emissary.local/`."""
    return _j(open_dashboard_window(url_path=url_path))


def main(argv: list[str] | None = None) -> int:
    """Run Roshi's Emissary MCP server over stdio (default) or Streamable HTTP."""
    apply_current_process_identity(SERVICE_ID, SERVICE_NAME)
    args = list(sys.argv[1:] if argv is None else argv)
    if "--http" in args:
        mcp.run(transport="streamable-http")
    else:
        mcp.run(transport="stdio")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
