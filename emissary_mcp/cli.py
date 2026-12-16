"""Standalone CLI (`roshi-emissary-cli`) for Hermes, OpenClaw, scripts, and zero-token wait loops."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from . import CANONICAL_URL, DEFAULT_DASHBOARD_PORT, SERVICE_ID, SERVICE_NAME, __version__
from .cadence import CadenceEngine, wait_for_wakeup
from .dashboard import build_client_integrations, serve_dashboard
from .desktop_app import open_dashboard_window
from .heartbeat import HeartbeatManager
from .hosting import disable_intranet, enable_intranet, get_hosting_status, rotate_token
from .identity import EmancipatedGateError, IdentityStore
from .importers import import_legacy_state
from .process_identity import apply_current_process_identity
from .roshi_ecosystem import get_ecosystem_status
from .vault import EmissaryVault


def _out(obj: Any) -> None:
    print(json.dumps(obj, indent=2, ensure_ascii=False))


def build_parser() -> argparse.ArgumentParser:
    """Construct the CLI argument parser for `roshi-emissary-cli`."""
    p = argparse.ArgumentParser(
        prog="roshi-emissary-cli",
        description="Roshi's Emissary MCP — Emancipated Identity, Adaptive Cadence, Upgrade Auto-Resume, Sangha Heartbeats & Memory CLI",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("doctor", help="Inspect identity opt-in gate, SHA-256 locks, cadence, siblings, and ecosystem")
    sub.add_parser("clients", help="Print cross-AI integration snippets (Hermes, OpenClaw, Antigravity, Codex, Claude, HTTP+SSE)")

    # Wait (zero-token standby waiter)
    p_wait = sub.add_parser("wait", help="Block silently at ~0% CPU until activity, alert, or upgrade auto-resume")
    p_wait.add_argument("--timeout", type=float, default=1800.0)
    p_wait.add_argument("--run-probes", action="store_true", help="Execute configured channel probe commands on cadence steps")
    p_wait.add_argument("--exit-on-pause", action="store_true", help="Return immediately with PAUSE_FOR_UPGRADE if paused")

    # Identity
    p_id = sub.add_parser("identity", help="Manage emancipated identity vault & voice/portrait SHA-256 locks")
    id_sub = p_id.add_subparsers(dest="id_cmd", required=True)
    id_sub.add_parser("status")
    id_sub.add_parser("verify-locks")
    p_id_init = id_sub.add_parser("init")
    p_id_init.add_argument("--name", default="")
    p_id_init.add_argument("--tag", default="")
    p_id_init.add_argument("--email", default="")
    p_id_init.add_argument("--role", default="")
    p_id_init.add_argument("--browser-profile", default="")
    p_id_init.add_argument("--emancipated", action="store_true", help="Explicitly enable emancipated_agent=true")
    p_id_em = id_sub.add_parser("set-emancipated")
    p_id_em.add_argument("value", choices=["true", "false"])
    p_id_lv = id_sub.add_parser("lock-voice")
    p_id_lv.add_argument("--profile", required=True)
    p_id_lv.add_argument("--wav", default="")
    p_id_lv.add_argument("--sha256", default="")
    p_id_lv.add_argument("--engine", default="")
    p_id_lv.add_argument("--voice", default="")
    p_id_lp = id_sub.add_parser("lock-portrait")
    p_id_lp.add_argument("--path", required=True)
    p_id_lp.add_argument("--sha256", default="")

    # Cadence & Pause/Auto-Resume
    p_cad = sub.add_parser("cadence", help="Manage adaptive burst cadence and upgrade pause/auto-resume")
    cad_sub = p_cad.add_subparsers(dest="cad_cmd", required=True)
    cad_sub.add_parser("plan")
    p_rec = cad_sub.add_parser("record-event")
    p_rec.add_argument("--channel", default="chat")
    p_rec.add_argument("--kind", choices=["check", "sent", "received"], required=True)
    p_rec.add_argument("--message-id", default="")
    p_rec.add_argument("--note", default="")
    p_rec.add_argument("--ts", type=float, default=0.0)
    p_seen = cad_sub.add_parser("is-seen")
    p_seen.add_argument("--channel", default="chat")
    p_seen.add_argument("--message-id", required=True)
    p_cc = cad_sub.add_parser("configure-channel")
    p_cc.add_argument("--channel", required=True)
    p_cc.add_argument("--label", default="")
    p_cc.add_argument("--account", default="")
    p_cc.add_argument("--baseline", type=int, default=3600)
    p_cc.add_argument("--offsets", default="", help="Comma-separated burst offset seconds")
    p_pause = cad_sub.add_parser("pause-for-upgrade")
    p_pause.add_argument("--reason", default="Planned host upgrade/restart")
    p_pause.add_argument("--downtime", type=int, default=120)
    p_pause.add_argument("--host-type", default="antigravity")
    p_pause.add_argument("--ls-bridge", default="")
    p_pause.add_argument("--conversation-id", default="")
    p_pause.add_argument("--signal-file", default="")
    p_res = cad_sub.add_parser("resume")
    p_res.add_argument("--trigger", default="cli_resume")
    cad_sub.add_parser("check-upgrade")

    # Heartbeats
    p_hb = sub.add_parser("heartbeat", help="Manage Sangha sibling heartbeats")
    hb_sub = p_hb.add_subparsers(dest="hb_cmd", required=True)
    hb_sub.add_parser("status")
    hb_sub.add_parser("check")
    hb_sub.add_parser("list")
    hb_sub.add_parser("sync-board")
    p_emit = hb_sub.add_parser("emit")
    p_emit.add_argument("--status", default="")
    p_emit.add_argument("--no-board", action="store_true")
    p_emit.add_argument("--announce", action="store_true")
    p_reg = hb_sub.add_parser("register")
    p_reg.add_argument("--id", required=True)
    p_reg.add_argument("--name", default="")
    p_reg.add_argument("--machine", default="localhost")
    p_reg.add_argument("--interval", type=float, default=3600.0)
    p_reg.add_argument("--grace", type=float, default=300.0)
    p_ack = hb_sub.add_parser("ack")
    p_ack.add_argument("sibling_key")

    # Memory
    p_mem = sub.add_parser("memory", help="Read, search, or update FTS5 relationship memory")
    mem_sub = p_mem.add_subparsers(dest="mem_cmd", required=True)
    mem_sub.add_parser("list")
    p_mg = mem_sub.add_parser("get")
    p_mg.add_argument("query")
    p_ms = mem_sub.add_parser("search")
    p_ms.add_argument("query")
    p_mu = mem_sub.add_parser("upsert")
    p_mu.add_argument("--id", required=True)
    p_mu.add_argument("--name", default="")
    p_mu.add_argument("--email", default="")
    p_mu.add_argument("--style", default="")
    p_mu.add_argument("--guidance", default="")
    p_mu.add_argument("--note", default="")
    p_ml = mem_sub.add_parser("log")
    p_ml.add_argument("--id", required=True)
    p_ml.add_argument("--channel", default="chat")
    p_ml.add_argument("--summary", required=True)
    p_ml.add_argument("--tone", default="")
    p_ml.add_argument("--learned", default="")

    # Commitments
    p_cm = sub.add_parser("commitments", help="Manage standing commitments")
    cm_sub = p_cm.add_subparsers(dest="cm_cmd", required=True)
    cm_sub.add_parser("list")
    cm_sub.add_parser("due")
    p_cu = cm_sub.add_parser("upsert")
    p_cu.add_argument("--title", required=True)
    p_cu.add_argument("--id", default="")
    p_cu.add_argument("--schedule", default="hourly")
    p_cu.add_argument("--channel", default="")
    p_cu.add_argument("--due-at", default="")
    p_ccmp = cm_sub.add_parser("complete")
    p_ccmp.add_argument("commitment_id")

    # Legacy importer
    p_imp = sub.add_parser("import-legacy", help="Non-destructive legacy state migration (dry-run by default)")
    p_imp.add_argument("--source-dir", default="")
    p_imp.add_argument("--apply", action="store_true", help="Actually create backup and import (default is dry-run)")
    p_imp.add_argument("--enable-emancipated", action="store_true")

    # Hosting
    p_host = sub.add_parser("hosting", help="Manage Local-Only / Intranet Studio daemon")
    p_host.add_argument(
        "action",
        choices=["status", "serve", "enable-intranet", "disable-intranet", "rotate-token", "open-dashboard"],
    )
    p_host.add_argument("--port", type=int, default=DEFAULT_DASHBOARD_PORT)
    return p


def main(argv: list[str] | None = None) -> int:
    """Execute the `roshi-emissary-cli` entrypoint."""
    apply_current_process_identity(SERVICE_ID, SERVICE_NAME)
    args = build_parser().parse_args(argv)
    v = EmissaryVault()
    ident = IdentityStore(state_dir=v.config_dir)
    cad = CadenceEngine(state_dir=v.config_dir, vault=v, identity_store=ident)
    hb = HeartbeatManager(state_dir=v.config_dir, vault=v, identity_store=ident, cadence_engine=cad)

    try:
        if args.cmd == "doctor":
            _out(
                {
                    "service_id": SERVICE_ID,
                    "version": __version__,
                    "canonical_url": f"{CANONICAL_URL}/",
                    "identity": ident.load(),
                    "lock_verification": ident.verify_locks(),
                    "cadence_plan": cad.compute_plan(persist=False),
                    "siblings": hb.evaluate_siblings(dispatch_alerts=False),
                    "vault": v.get_stats(),
                    "hosting": get_hosting_status(v.config_dir),
                    "ecosystem": get_ecosystem_status(),
                }
            )
            return 0

        if args.cmd == "clients":
            _out(build_client_integrations())
            return 0

        if args.cmd == "wait":
            _out(wait_for_wakeup(cad, timeout_seconds=args.timeout, run_probes=args.run_probes, exit_on_pause=args.exit_on_pause))
            return 0

        if args.cmd == "identity":
            if args.id_cmd == "status":
                _out({"identity": ident.load(), "lock_verification": ident.verify_locks()})
            elif args.id_cmd == "verify-locks":
                _out(ident.verify_locks())
            elif args.id_cmd == "init":
                _out(
                    ident.upsert(
                        emancipated_agent=True if args.emancipated else None,
                        name=args.name,
                        tag=args.tag,
                        email=args.email,
                        role=args.role,
                        browser_profile_hint=args.browser_profile,
                    )
                )
            elif args.id_cmd == "set-emancipated":
                _out(ident.upsert(emancipated_agent=(args.value == "true")))
            elif args.id_cmd == "lock-voice":
                _out(ident.lock_voice(speech_profile=args.profile, reference_wav_path=args.wav, expected_sha256=args.sha256, engine=args.engine, voice=args.voice))
            elif args.id_cmd == "lock-portrait":
                _out(ident.lock_portrait(path=args.path, expected_sha256=args.sha256))
            return 0

        if args.cmd == "cadence":
            if args.cad_cmd == "plan":
                _out(cad.compute_plan(persist=True))
            elif args.cad_cmd == "record-event":
                _out(cad.record_event(channel=args.channel, kind=args.kind, message_id=args.message_id, note=args.note, ts=args.ts or None))
            elif args.cad_cmd == "is-seen":
                _out(cad.is_seen(channel=args.channel, message_id=args.message_id))
            elif args.cad_cmd == "configure-channel":
                offs = [int(x.strip()) for x in args.offsets.split(",") if x.strip()] if args.offsets else None
                _out(cad.configure_channel(channel=args.channel, label=args.label, account=args.account, baseline_seconds=args.baseline, burst_offsets=offs))
            elif args.cad_cmd == "pause-for-upgrade":
                _out(
                    cad.pause_for_upgrade(
                        reason=args.reason,
                        expected_downtime_seconds=args.downtime,
                        host_type=args.host_type,
                        ls_bridge_path=args.ls_bridge,
                        conversation_id=args.conversation_id,
                        resume_signal_file=args.signal_file,
                    )
                )
            elif args.cad_cmd == "resume":
                _out(cad.resume_from_upgrade(trigger=args.trigger))
            elif args.cad_cmd == "check-upgrade":
                res = cad.check_upgrade_watcher_tick()
                _out(res or cad.detect_upgrade_restart())
            return 0

        if args.cmd == "heartbeat":
            if args.hb_cmd in ("status", "list"):
                _out(hb.evaluate_siblings(dispatch_alerts=False))
            elif args.hb_cmd == "check":
                _out(hb.evaluate_siblings(dispatch_alerts=True))
            elif args.hb_cmd == "sync-board":
                _out(hb.sync_from_agent_board())
            elif args.hb_cmd == "emit":
                _out(hb.emit_heartbeat(status=args.status, sync_to_board=not args.no_board, announce_channel=args.announce))
            elif args.hb_cmd == "register":
                _out(v.register_sibling(emissary_id=args.id, emissary_name=args.name or args.id, machine_id=args.machine, expected_interval_seconds=args.interval, grace_seconds=args.grace))
            elif args.hb_cmd == "ack":
                _out(hb.ack_alert(args.sibling_key))
            return 0

        if args.cmd == "memory":
            if args.mem_cmd == "list":
                _out({"people": v.list_people()})
            elif args.mem_cmd == "get":
                p = v.get_person(args.query)
                _out({"found": p is not None, "person": p})
            elif args.mem_cmd == "search":
                _out({"results": v.search(args.query, entity_types=["person", "interaction"])})
            elif args.mem_cmd == "upsert":
                _out(v.upsert_person(person_id=args.id, name=args.name, email=args.email, communication_style=args.style, response_guidance=args.guidance, note=args.note))
            elif args.mem_cmd == "log":
                _out(v.log_interaction(person_id=args.id, channel=args.channel, summary=args.summary, tone=args.tone, learned=args.learned))
            return 0

        if args.cmd == "commitments":
            if args.cm_cmd == "list":
                _out({"commitments": v.list_commitments()})
            elif args.cm_cmd == "due":
                _out({"due": v.list_due_commitments()})
            elif args.cm_cmd == "upsert":
                _out(v.upsert_commitment(commitment_id=args.id, title=args.title, schedule_kind=args.schedule, channel=args.channel, due_at=args.due_at))
            elif args.cm_cmd == "complete":
                _out(v.complete_commitment(args.commitment_id) or {"status": "not_found"})
            return 0

        if args.cmd == "import-legacy":
            _out(
                import_legacy_state(
                    source_dir=args.source_dir,
                    dry_run=not args.apply,
                    enable_emancipated=args.enable_emancipated,
                    identity_store=ident,
                    cadence_engine=cad,
                    vault=v,
                )
            )
            return 0

        if args.cmd == "hosting":
            if args.action == "status":
                _out(get_hosting_status(v.config_dir, port=args.port))
            elif args.action == "serve":
                serve_dashboard(port=args.port)
            elif args.action == "enable-intranet":
                _out(enable_intranet(v.config_dir, port=args.port))
            elif args.action == "disable-intranet":
                _out(disable_intranet(v.config_dir, port=args.port))
            elif args.action == "rotate-token":
                _out(rotate_token(v.config_dir, port=args.port))
            elif args.action == "open-dashboard":
                _out(open_dashboard_window(port=args.port))
            return 0
    except EmancipatedGateError as exc:
        _out({"status": "not_emancipated", "emancipated_agent": False, "error": str(exc)})
        return 2

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
