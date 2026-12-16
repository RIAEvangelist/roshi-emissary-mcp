"""Non-destructive Legacy State Importer (`dry_run=True` default) for Roshi's Emissary MCP.

Safely imports existing per-agent legacy files (e.g., `comms_state.json`, `people.json`,
`identity.json`, `commitments.json`) from a user-supplied directory or file list into
`<TWiN/Roshi-MCP>/emissary/`:
  - Never reads any hardcoded personal path automatically; caller supplies `source_dir` or paths.
  - `dry_run=True` (default): previews exact counts of people, interactions, seen IDs,
    channels, commitments, and identity locks without mutating local state.
  - `dry_run=False`: writes a timestamped snapshot backup under `<state_dir>/backups/legacy_import_<ts>/`
    before idempotently merging into `emissary.db`, `cadence_state.json`, and `identity.json`.
"""

from __future__ import annotations

import datetime as dt
import json
import shutil
from pathlib import Path
from typing import Any

from .cadence import CadenceEngine
from .config import ensure_private_dir
from .identity import IdentityStore, slugify_emissary_id
from .vault import EmissaryVault

_CHANNEL_MAP: dict[str, str] = {
    "gchat": "chat",
    "gmail": "email",
}


def _read_json_safe(path: Path) -> dict[str, Any] | list[Any] | None:
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def _discover_legacy_files(source_dir: Path) -> dict[str, Path]:
    found: dict[str, Path] = {}
    candidates = {
        "comms_state": [source_dir / "state" / "comms_state.json", source_dir / "comms_state.json"],
        "people": [source_dir / "memory" / "people.json", source_dir / "people.json"],
        "identity": [source_dir / "identity" / "identity.json", source_dir / "identity.json"],
        "commitments": [source_dir / "state" / "commitments.json", source_dir / "memory" / "commitments.json", source_dir / "commitments.json"],
    }
    for key, paths in candidates.items():
        for p in paths:
            if p.is_file():
                found[key] = p
                break
    return found


def import_legacy_state(
    *,
    source_dir: str = "",
    comms_state_path: str = "",
    people_path: str = "",
    identity_path: str = "",
    commitments_path: str = "",
    dry_run: bool = True,
    enable_emancipated: bool = False,
    identity_store: IdentityStore | None = None,
    cadence_engine: CadenceEngine | None = None,
    vault: EmissaryVault | None = None,
) -> dict[str, Any]:
    """Preview (`dry_run=True`) or apply (`dry_run=False`) a non-destructive migration from legacy JSON state."""
    ident = identity_store or IdentityStore()
    vlt = vault or EmissaryVault(config_dir=ident.state_dir)
    cad = cadence_engine or CadenceEngine(state_dir=ident.state_dir, vault=vlt, identity_store=ident)

    files: dict[str, Path] = {}
    if source_dir.strip():
        sdir = Path(source_dir.strip()).expanduser().resolve()
        if not sdir.is_dir():
            return {"status": "error", "error": f"Legacy source directory not found: {source_dir}"}
        files.update(_discover_legacy_files(sdir))

    explicit = {
        "comms_state": comms_state_path,
        "people": people_path,
        "identity": identity_path,
        "commitments": commitments_path,
    }
    for k, raw in explicit.items():
        if raw and raw.strip():
            p = Path(raw.strip()).expanduser().resolve()
            if p.is_file():
                files[k] = p

    if not files:
        return {
            "status": "nothing_found",
            "dry_run": bool(dry_run),
            "message": "No legacy comms_state.json, people.json, identity.json, or commitments.json files found.",
        }

    # Parse preview counts cleanly
    comms_data = _read_json_safe(files["comms_state"]) if "comms_state" in files else None
    people_data = _read_json_safe(files["people"]) if "people" in files else None
    ident_data = _read_json_safe(files["identity"]) if "identity" in files else None
    commit_data = _read_json_safe(files["commitments"]) if "commitments" in files else None

    people_map: dict[str, Any] = {}
    if isinstance(people_data, dict):
        people_map = people_data.get("people") if isinstance(people_data.get("people"), dict) else people_data
    interaction_count = sum(len((p or {}).get("interactions") or []) for p in people_map.values() if isinstance(p, dict))

    channels_summary: dict[str, int] = {}
    if isinstance(comms_data, dict):
        for ch_key, ch_val in comms_data.items():
            if isinstance(ch_val, dict) and ("last_check_ts" in ch_val or "processed_message_ids" in ch_val):
                mapped = _CHANNEL_MAP.get(ch_key, ch_key)
                channels_summary[mapped] = len(ch_val.get("processed_message_ids") or [])

    commit_items: list[dict[str, Any]] = []
    if isinstance(commit_data, list):
        commit_items = [c for c in commit_data if isinstance(c, dict)]
    elif isinstance(commit_data, dict):
        raw_list = commit_data.get("commitments")
        if isinstance(raw_list, list):
            commit_items = [c for c in raw_list if isinstance(c, dict)]

    preview = {
        "discovered_files": {k: str(v) for k, v in files.items()},
        "identity_name": str((ident_data or {}).get("name") or "") if isinstance(ident_data, dict) else "",
        "people_count": len(people_map),
        "interactions_count": interaction_count,
        "channels_seen_ids": channels_summary,
        "commitments_count": len(commit_items),
        "enable_emancipated": bool(enable_emancipated),
    }

    if dry_run:
        return {
            "status": "dry_run_preview",
            "dry_run": True,
            "preview": preview,
            "note": "No files modified. Re-run with dry_run=False to create a backup and import non-destructively.",
        }

    # Backup both source legacy files and any current state before mutating
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup_dir = ensure_private_dir(ident.state_dir / "backups" / f"legacy_import_{stamp}")
    for key, src_file in files.items():
        shutil.copy2(src_file, backup_dir / f"source_{key}_{src_file.name}")
    for cur_file in (ident.path, cad.state_path):
        if cur_file.is_file():
            shutil.copy2(cur_file, backup_dir / f"pre_{cur_file.name}")

    imported_summary: dict[str, Any] = {
        "backup_dir": str(backup_dir),
        "identity_imported": False,
        "people_imported": 0,
        "interactions_imported": 0,
        "channels_imported": [],
        "commitments_imported": 0,
    }

    # 1. Identity migration
    if isinstance(ident_data, dict):
        accounts: dict[str, str] = {}
        for k, v in ident_data.items():
            if k.endswith("_account") and isinstance(v, str) and v.strip():
                accounts[k] = v.strip()
        if isinstance(ident_data.get("accounts"), dict):
            for k, v in ident_data["accounts"].items():
                if v:
                    accounts[str(k)] = str(v)

        cv_raw = ident_data.get("canonical_voice") if isinstance(ident_data.get("canonical_voice"), dict) else {}
        cp_raw = ident_data.get("canonical_portrait") if isinstance(ident_data.get("canonical_portrait"), dict) else {}
        boundaries_patch: dict[str, Any] = {}
        if isinstance(ident_data.get("known_gchat_spaces"), dict):
            boundaries_patch["trusted_spaces"] = [
                {"channel": "chat", "space_id": k, "label": str(v)}
                for k, v in ident_data["known_gchat_spaces"].items()
            ]
        ident.upsert(
            emancipated_agent=True if enable_emancipated else None,
            name=str(ident_data.get("name") or ""),
            tag=str(ident_data.get("full_identity") or ident_data.get("tag") or ""),
            email=str(ident_data.get("email") or ""),
            accounts=accounts or None,
            browser_profile_hint=str(ident_data.get("chrome_profile_directory") or ident_data.get("browser_profile_hint") or ""),
            canonical_voice={
                "locked": bool(cv_raw.get("locked", False)),
                "speech_profile": str(cv_raw.get("roshi_speech_profile") or cv_raw.get("speech_profile") or ""),
                "engine": str(cv_raw.get("engine") or ""),
                "voice": str(cv_raw.get("voice") or ""),
                "language": str(cv_raw.get("language") or "en-US"),
                "speed": float(cv_raw.get("speed") or 1.0),
                "reference_wav_path": str(cv_raw.get("reference_wav") or cv_raw.get("reference_wav_path") or ""),
                "reference_wav_sha256": str(cv_raw.get("reference_wav_sha256") or ""),
                "reference_text": str(cv_raw.get("reference_text") or ""),
            }
            if cv_raw
            else None,
            canonical_portrait={
                "locked": bool(cp_raw.get("locked", False)),
                "path": str(cp_raw.get("path") or ""),
                "sha256": str(cp_raw.get("sha256") or ""),
                "mirror_path": str(cp_raw.get("mirror_path") or ""),
                "visual_description": str(cp_raw.get("visual_description") or ""),
            }
            if cp_raw
            else None,
            media_pipelines=ident_data.get("local_media_pipelines") if isinstance(ident_data.get("local_media_pipelines"), dict) else None,
            boundaries=boundaries_patch or None,
        )
        imported_summary["identity_imported"] = True

    # 2. Cadence state migration
    if isinstance(comms_data, dict):
        cur_cad = cad.load_state()
        for raw_ch, ch_val in comms_data.items():
            if not isinstance(ch_val, dict) or ("last_check_ts" not in ch_val and "processed_message_ids" not in ch_val):
                continue
            target_ch = _CHANNEL_MAP.get(raw_ch, raw_ch)
            dst = cur_cad["channels"].get(target_ch)
            if not dst:
                cad.configure_channel(channel=target_ch)
                cur_cad = cad.load_state()
                dst = cur_cad["channels"][target_ch]
            if ch_val.get("account"):
                dst["account"] = str(ch_val["account"])
            for ts_field in ("last_check_ts", "last_sent_ts", "last_received_ts", "burst_anchor_ts"):
                dst[ts_field] = max(float(dst.get(ts_field) or 0.0), float(ch_val.get(ts_field) or 0.0))
            if ch_val.get("burst_active"):
                dst["burst_active"] = True
            seen_set = list(dst.get("processed_message_ids") or [])
            for mid in ch_val.get("processed_message_ids") or []:
                m_str = str(mid).strip()
                if m_str and m_str not in seen_set:
                    seen_set.append(m_str)
            dst["processed_message_ids"] = seen_set[-2000:]
            imported_summary["channels_imported"].append(target_ch)
        cad.save_state(cur_cad)

    # 3. People + interactions migration
    for raw_pid, p_obj in people_map.items():
        if not isinstance(p_obj, dict):
            continue
        pid = slugify_emissary_id(str(raw_pid))
        handles: dict[str, str] = {}
        if p_obj.get("gchat_handle"):
            handles["chat"] = str(p_obj["gchat_handle"])
        if isinstance(p_obj.get("handles"), dict):
            for hk, hv in p_obj["handles"].items():
                if hv:
                    handles[str(hk)] = str(hv)
        raw_notes = p_obj.get("notes") if isinstance(p_obj.get("notes"), list) else []
        vlt.upsert_person(
            person_id=pid,
            name=str(p_obj.get("name") or pid),
            email=str(p_obj.get("email") or ""),
            handles=handles,
            role=str(p_obj.get("role") or ""),
            communication_style=str(p_obj.get("communication_style") or ""),
            humor_vibe=str(p_obj.get("humor_vibe") or ""),
            interests=[str(x) for x in (p_obj.get("interests") or []) if x],
            response_guidance=str(p_obj.get("response_guidance") or ""),
            notes=raw_notes,
        )
        imported_summary["people_imported"] += 1
        for idx, inter in enumerate(p_obj.get("interactions") or []):
            if not isinstance(inter, dict):
                continue
            occ = str(inter.get("at") or inter.get("occurred_at") or "")
            raw_ch = str(inter.get("channel") or "chat")
            iid = f"imp_{pid}_{idx}_{abs(hash(occ + str(inter.get('summary') or ''))) % 100000}"
            vlt.log_interaction(
                person_id=pid,
                channel=_CHANNEL_MAP.get(raw_ch, raw_ch),
                summary=str(inter.get("summary") or ""),
                tone=str(inter.get("tone") or ""),
                learned=str(inter.get("learned") or ""),
                occurred_at=occ,
                interaction_id=iid,
            )
            imported_summary["interactions_imported"] += 1

    # 4. Commitments migration
    for c_obj in commit_items:
        title = str(c_obj.get("title") or c_obj.get("name") or "").strip()
        if not title:
            continue
        vlt.upsert_commitment(
            commitment_id=str(c_obj.get("commitment_id") or c_obj.get("id") or ""),
            title=title,
            description=str(c_obj.get("description") or ""),
            person_id=str(c_obj.get("person_id") or ""),
            channel=str(c_obj.get("channel") or ""),
            schedule_kind=str(c_obj.get("schedule_kind") or "once"),
            interval_seconds=int(c_obj.get("interval_seconds") or 0),
            due_at=str(c_obj.get("due_at") or ""),
            next_due_at=str(c_obj.get("next_due_at") or ""),
            status=str(c_obj.get("status") or "active"),
            priority=str(c_obj.get("priority") or "normal"),
        )
        imported_summary["commitments_imported"] += 1

    return {
        "status": "imported",
        "dry_run": False,
        "preview": preview,
        "imported": imported_summary,
    }
