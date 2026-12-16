"""Emancipated AI Identity Vault & Opt-In Gate for Roshi's Emissary MCP.

Security & Ecosystem Rules:
  - Strictly opt-in (`emancipated_agent: false` by default). Non-emancipated dev/task threads
    must NEVER trigger external polling, burst loops, heartbeat emission, or autonomous wakeups.
  - Zero PII in repository code/defaults. All personal identifiers, accounts, voice WAV SHA-256,
    canonical portrait SHA-256, and boundaries live strictly in `<TWiN/Roshi-MCP>/emissary/state/identity.json`.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import socket
import threading
from pathlib import Path
from typing import Any

from .config import ensure_private_dir, get_default_config_dir, tighten_file_permissions

_LOCK = threading.Lock()


class EmancipatedGateError(PermissionError):
    """Raised when an emancipated-only runtime action is attempted while `emancipated_agent=False`."""


def utc_now_iso() -> str:
    """Return the current UTC ISO-8601 timestamp with `Z` suffix."""
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def sha256_file_safe(path_str: str | Path) -> str:
    """Compute SHA-256 hex digest for an existing file, or return empty string if missing."""
    raw = str(path_str or "").strip()
    if not raw:
        return ""
    p = Path(raw).expanduser()
    if not p.is_file():
        return ""
    h = hashlib.sha256()
    with p.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def slugify_emissary_id(name: str) -> str:
    """Normalize a display name or handle into a clean lowercase slug ID."""
    cleaned = re.sub(r"[^a-z0-9]+", "-", (name or "").strip().lower()).strip("-")
    return cleaned or "emissary-default"


def default_machine_id() -> str:
    """Return a clean machine identifier suitable for heartbeat provenance."""
    override = os.environ.get("ROSHI_MACHINE_ID", "").strip()
    if override:
        return override
    return (socket.gethostname() or "localhost").split(".", 1)[0]


def default_identity_payload() -> dict[str, Any]:
    """Return the clean, zero-PII default identity skeleton (`emancipated_agent=False`)."""
    return {
        "version": 1,
        "emancipated_agent": False,
        "emissary_id": "",
        "name": "",
        "tag": "",
        "role": "",
        "bio": "",
        "machine_id": default_machine_id(),
        "email": "",
        "accounts": {},
        "browser_profile_hint": "",
        "canonical_voice": {
            "locked": False,
            "speech_profile": "",
            "engine": "",
            "voice": "",
            "language": "en-US",
            "speed": 1.0,
            "reference_wav_path": "",
            "reference_wav_sha256": "",
            "reference_text": "",
        },
        "canonical_portrait": {
            "locked": False,
            "path": "",
            "sha256": "",
            "mirror_path": "",
            "visual_description": "",
        },
        "media_pipelines": {
            "orchestrator": "roshi-environment-mcp (https://roshi.env.local/) / roshi-model-manager-mcp (https://roshi.models.local/)",
            "llm_model": "",
            "image_pipeline": "",
            "audio_pipeline": "roshi-speech-mcp",
            "video_pipeline": "",
        },
        "boundaries": {
            "approval_policy": "ask_first",
            "allow_external_polling": True,
            "allow_speech_alerts": True,
            "quiet_hours_start": "",
            "quiet_hours_end": "",
            "max_burst_minutes": 60,
            "trusted_spaces": [],
            "notes": [],
        },
        "created_at": "",
        "updated_at": "",
    }


def _deep_merge_identity(base: dict[str, Any], updates: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in updates.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            merged = dict(out[k])
            merged.update(v)
            out[k] = merged
        else:
            out[k] = v
    return out


class IdentityStore:
    """Thread-safe JSON store for the local Emancipated AI Identity & lock verification."""

    def __init__(self, state_dir: Path | None = None) -> None:
        self.state_dir = ensure_private_dir(Path(state_dir or get_default_config_dir()))
        self.path = self.state_dir / "identity.json"

    def load(self) -> dict[str, Any]:
        """Load the stored identity profile, falling back to zero-PII non-emancipated defaults."""
        base = default_identity_payload()
        if not self.path.is_file():
            return base
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                merged = _deep_merge_identity(base, raw)
                merged["emancipated_agent"] = bool(merged.get("emancipated_agent", False))
                return merged
        except Exception:
            pass
        return base

    def save(self, data: dict[str, Any]) -> dict[str, Any]:
        """Atomically persist `identity.json` with owner-only file permissions."""
        with _LOCK:
            ensure_private_dir(self.state_dir)
            payload = _deep_merge_identity(default_identity_payload(), data)
            now = utc_now_iso()
            if not payload.get("created_at"):
                payload["created_at"] = now
            payload["updated_at"] = now
            if payload.get("name") and not payload.get("emissary_id"):
                payload["emissary_id"] = slugify_emissary_id(str(payload["name"]))
            tmp = self.path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            tighten_file_permissions(tmp)
            tmp.replace(self.path)
            tighten_file_permissions(self.path)
            return payload

    def is_emancipated(self) -> bool:
        """Return True strictly when `emancipated_agent` is explicitly enabled."""
        return bool(self.load().get("emancipated_agent", False))

    def require_emancipated(self, action_name: str = "emissary action") -> dict[str, Any]:
        """Enforce the strict opt-in gate before running polling, bursts, or heartbeats."""
        ident = self.load()
        if not bool(ident.get("emancipated_agent", False)):
            raise EmancipatedGateError(
                f"Blocked '{action_name}': emancipated_agent is False. "
                "Non-emancipated task threads must not trigger external polling, burst loops, or heartbeats. "
                "Initialize with `manage_identity(action='init', emancipated_agent=True, name=...)` to opt in."
            )
        return ident

    def upsert(
        self,
        *,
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
        canonical_voice: dict[str, Any] | None = None,
        canonical_portrait: dict[str, Any] | None = None,
        media_pipelines: dict[str, Any] | None = None,
        boundaries: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Create or update identity attributes cleanly without dropping existing locked fields."""
        cur = self.load()
        if emancipated_agent is not None:
            cur["emancipated_agent"] = bool(emancipated_agent)
        if name.strip():
            cur["name"] = name.strip()
        if emissary_id.strip():
            cur["emissary_id"] = slugify_emissary_id(emissary_id)
        elif cur.get("name") and not cur.get("emissary_id"):
            cur["emissary_id"] = slugify_emissary_id(str(cur["name"]))
        if tag.strip():
            cur["tag"] = tag.strip()
        if role.strip():
            cur["role"] = role.strip()
        if bio.strip():
            cur["bio"] = bio.strip()
        if machine_id.strip():
            cur["machine_id"] = machine_id.strip()
        if email.strip():
            cur["email"] = email.strip()
        if accounts:
            existing_acc = dict(cur.get("accounts") or {})
            for k, v in accounts.items():
                if v is not None:
                    existing_acc[str(k).strip()] = str(v).strip()
            cur["accounts"] = existing_acc
        if browser_profile_hint.strip():
            cur["browser_profile_hint"] = browser_profile_hint.strip()
        if canonical_voice:
            cur["canonical_voice"] = _deep_merge_identity(cur.get("canonical_voice") or {}, canonical_voice)
        if canonical_portrait:
            cur["canonical_portrait"] = _deep_merge_identity(cur.get("canonical_portrait") or {}, canonical_portrait)
        if media_pipelines:
            cur["media_pipelines"] = _deep_merge_identity(cur.get("media_pipelines") or {}, media_pipelines)
        if boundaries:
            cur["boundaries"] = _deep_merge_identity(cur.get("boundaries") or {}, boundaries)
        return self.save(cur)

    def lock_voice(
        self,
        *,
        speech_profile: str,
        reference_wav_path: str = "",
        expected_sha256: str = "",
        engine: str = "",
        voice: str = "",
        language: str = "en-US",
        speed: float = 1.0,
        reference_text: str = "",
    ) -> dict[str, Any]:
        """Lock canonical voice profile and compute/verify reference WAV SHA-256."""
        computed = sha256_file_safe(reference_wav_path) if reference_wav_path else ""
        digest = computed or expected_sha256.strip().lower()
        if expected_sha256 and computed and expected_sha256.strip().lower() != computed.lower():
            raise ValueError(
                f"Voice reference WAV SHA-256 mismatch: expected {expected_sha256.strip()}, got {computed}."
            )
        patch: dict[str, Any] = {
            "locked": True,
            "speech_profile": speech_profile.strip(),
            "language": language.strip() or "en-US",
            "speed": float(speed),
        }
        if engine.strip():
            patch["engine"] = engine.strip()
        if voice.strip():
            patch["voice"] = voice.strip()
        if reference_wav_path.strip():
            patch["reference_wav_path"] = reference_wav_path.strip()
        if digest:
            patch["reference_wav_sha256"] = digest
        if reference_text.strip():
            patch["reference_text"] = reference_text.strip()
        return self.upsert(canonical_voice=patch)

    def lock_portrait(
        self,
        *,
        path: str,
        expected_sha256: str = "",
        mirror_path: str = "",
        visual_description: str = "",
    ) -> dict[str, Any]:
        """Lock canonical portrait image path and compute/verify PNG SHA-256."""
        computed = sha256_file_safe(path) if path else ""
        digest = computed or expected_sha256.strip().lower()
        if expected_sha256 and computed and expected_sha256.strip().lower() != computed.lower():
            raise ValueError(
                f"Portrait SHA-256 mismatch: expected {expected_sha256.strip()}, got {computed}."
            )
        patch: dict[str, Any] = {
            "locked": True,
            "path": path.strip(),
        }
        if digest:
            patch["sha256"] = digest
        if mirror_path.strip():
            patch["mirror_path"] = mirror_path.strip()
        if visual_description.strip():
            patch["visual_description"] = visual_description.strip()
        return self.upsert(canonical_portrait=patch)

    def verify_locks(self) -> dict[str, Any]:
        """Verify live disk SHA-256 digests against locked canonical voice & portrait metadata."""
        ident = self.load()
        cv = ident.get("canonical_voice") or {}
        cp = ident.get("canonical_portrait") or {}

        voice_path = str(cv.get("reference_wav_path") or "").strip()
        voice_expected = str(cv.get("reference_wav_sha256") or "").strip().lower()
        voice_actual = sha256_file_safe(voice_path) if voice_path else ""
        if not voice_path and not voice_expected:
            voice_status = "unconfigured"
        elif voice_path and not Path(voice_path).expanduser().is_file():
            voice_status = "missing"
        elif voice_expected and voice_actual:
            voice_status = "verified" if voice_actual == voice_expected else "mismatch"
        elif voice_actual:
            voice_status = "unpinned_hash"
        else:
            voice_status = "configured_no_file"

        port_path = str(cp.get("path") or "").strip()
        port_expected = str(cp.get("sha256") or "").strip().lower()
        port_actual = sha256_file_safe(port_path) if port_path else ""
        if not port_path and not port_expected:
            port_status = "unconfigured"
        elif port_path and not Path(port_path).expanduser().is_file():
            port_status = "missing"
        elif port_expected and port_actual:
            port_status = "verified" if port_actual == port_expected else "mismatch"
        elif port_actual:
            port_status = "unpinned_hash"
        else:
            port_status = "configured_no_file"

        return {
            "emancipated_agent": bool(ident.get("emancipated_agent", False)),
            "voice": {
                "locked": bool(cv.get("locked", False)),
                "speech_profile": str(cv.get("speech_profile") or ""),
                "status": voice_status,
                "expected_sha256": voice_expected,
                "actual_sha256": voice_actual,
            },
            "portrait": {
                "locked": bool(cp.get("locked", False)),
                "path": port_path,
                "status": port_status,
                "expected_sha256": port_expected,
                "actual_sha256": port_actual,
            },
            "all_ok": (voice_status in ("verified", "unconfigured", "configured_no_file"))
            and (port_status in ("verified", "unconfigured", "configured_no_file")),
        }
