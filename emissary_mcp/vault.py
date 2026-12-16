"""100% Local SQLite WAL + FTS5 Vault for Roshi's Emissary MCP.

Stores:
  - Relationship Memory (`people`, `interactions` + FTS5 indexes)
  - Recurring Standing Commitments (`commitments` + FTS5 index, with due-date advancement)
  - Sangha Sibling Heartbeats (`heartbeats`, materialized `siblings` status & coalesced alert state)
  - Cadence Event Audit Log (`cadence_events`)
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import sqlite3
import uuid
from pathlib import Path
from typing import Any

from .config import ensure_private_dir, get_default_config_dir, get_default_vault_dir

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS people (
    person_id TEXT PRIMARY KEY,
    name TEXT NOT NULL DEFAULT '',
    email TEXT NOT NULL DEFAULT '',
    handles_json TEXT NOT NULL DEFAULT '{}',
    role TEXT NOT NULL DEFAULT '',
    communication_style TEXT NOT NULL DEFAULT '',
    humor_vibe TEXT NOT NULL DEFAULT '',
    interests_json TEXT NOT NULL DEFAULT '[]',
    response_guidance TEXT NOT NULL DEFAULT '',
    notes_json TEXT NOT NULL DEFAULT '[]',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS interactions (
    interaction_id TEXT PRIMARY KEY,
    person_id TEXT NOT NULL,
    channel TEXT NOT NULL DEFAULT '',
    direction TEXT NOT NULL DEFAULT 'inbound',
    summary TEXT NOT NULL DEFAULT '',
    tone TEXT NOT NULL DEFAULT '',
    learned TEXT NOT NULL DEFAULT '',
    occurred_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(person_id) REFERENCES people(person_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_interactions_person ON interactions(person_id, occurred_at DESC);

CREATE TABLE IF NOT EXISTS commitments (
    commitment_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    person_id TEXT NOT NULL DEFAULT '',
    channel TEXT NOT NULL DEFAULT '',
    schedule_kind TEXT NOT NULL DEFAULT 'once',
    interval_seconds INTEGER NOT NULL DEFAULT 0,
    due_at TEXT NOT NULL DEFAULT '',
    last_completed_at TEXT NOT NULL DEFAULT '',
    next_due_at TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active',
    priority TEXT NOT NULL DEFAULT 'normal',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_commitments_due ON commitments(status, next_due_at);

CREATE TABLE IF NOT EXISTS heartbeats (
    heartbeat_id TEXT PRIMARY KEY,
    emissary_id TEXT NOT NULL,
    emissary_name TEXT NOT NULL DEFAULT '',
    machine_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active',
    cadence_mode TEXT NOT NULL DEFAULT 'hourly',
    last_check_ts REAL NOT NULL DEFAULT 0,
    next_expected_ts REAL NOT NULL DEFAULT 0,
    expected_interval_seconds REAL NOT NULL DEFAULT 3600,
    grace_seconds REAL NOT NULL DEFAULT 300,
    host_uptime_seconds REAL NOT NULL DEFAULT 0,
    payload_sha256 TEXT NOT NULL DEFAULT '',
    signature TEXT NOT NULL DEFAULT '',
    signature_valid INTEGER NOT NULL DEFAULT 0,
    emitted_at TEXT NOT NULL,
    received_at TEXT NOT NULL,
    raw_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_heartbeats_emitted ON heartbeats(emissary_id, machine_id, emitted_at DESC);

CREATE TABLE IF NOT EXISTS siblings (
    sibling_key TEXT PRIMARY KEY,
    emissary_id TEXT NOT NULL,
    emissary_name TEXT NOT NULL DEFAULT '',
    machine_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active',
    cadence_mode TEXT NOT NULL DEFAULT 'hourly',
    last_check_ts REAL NOT NULL DEFAULT 0,
    next_expected_ts REAL NOT NULL DEFAULT 0,
    expected_interval_seconds REAL NOT NULL DEFAULT 3600,
    grace_seconds REAL NOT NULL DEFAULT 300,
    host_uptime_seconds REAL NOT NULL DEFAULT 0,
    last_heartbeat_ts REAL NOT NULL DEFAULT 0,
    last_heartbeat_at TEXT NOT NULL DEFAULT '',
    paused_at_ts REAL NOT NULL DEFAULT 0,
    upgrade_grace_seconds REAL NOT NULL DEFAULT 900,
    alert_state TEXT NOT NULL DEFAULT 'ok',
    last_alerted_at_ts REAL NOT NULL DEFAULT 0,
    last_alerted_episode_ts REAL NOT NULL DEFAULT 0,
    alert_count INTEGER NOT NULL DEFAULT 0,
    ack_state TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT 'local',
    raw_json TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS cadence_events (
    event_id TEXT PRIMARY KEY,
    channel TEXT NOT NULL,
    kind TEXT NOT NULL,
    message_id TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    next_mode TEXT NOT NULL DEFAULT '',
    next_delay_seconds INTEGER NOT NULL DEFAULT 0,
    occurred_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cadence_events_time ON cadence_events(occurred_at DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS emissary_fts USING fts5(
    entity_type UNINDEXED,
    entity_id UNINDEXED,
    title,
    author,
    body,
    timestamp_utc UNINDEXED
);
"""


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 `Z` format."""
    return dt.datetime.now(dt.timezone.utc).isoformat().replace("+00:00", "Z")


def parse_iso_timestamp(value: str) -> float:
    """Parse ISO-8601 UTC timestamp string into POSIX epoch seconds (0.0 if empty/invalid)."""
    raw = (value or "").strip()
    if not raw:
        return 0.0
    try:
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        return dt.datetime.fromisoformat(raw).timestamp()
    except Exception:
        return 0.0


def slugify_id(raw: str, prefix: str = "item") -> str:
    """Normalize an arbitrary name/ID into a safe lowercase slug."""
    cleaned = re.sub(r"[^a-z0-9._-]+", "-", (raw or "").strip().lower()).strip("-")
    return cleaned or f"{prefix}-{uuid.uuid4().hex[:8]}"


def _fts_query_expr(query: str) -> str:
    tokens = [re.sub(r"[^\w-]", "", tok) for tok in (query or "").strip().split()]
    tokens = [t for t in tokens if t]
    if not tokens:
        return ""
    return " AND ".join(f'"{t}"*' for t in tokens)


_INTERVAL_MAP: dict[str, int] = {
    "hourly": 3600,
    "daily": 86400,
    "weekly": 7 * 86400,
    "monthly": 30 * 86400,
}


class EmissaryVault:
    """Local SQLite WAL + FTS5 storage for people memory, commitments, siblings, and heartbeats."""

    def __init__(
        self,
        *,
        vault_dir: Path | None = None,
        config_dir: Path | None = None,
    ) -> None:
        self.vault_dir = ensure_private_dir(Path(vault_dir or get_default_vault_dir()))
        self.config_dir = ensure_private_dir(Path(config_dir or get_default_config_dir()))
        self.db_path = self.vault_dir / "emissary.db"
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(SCHEMA_SQL)

    def _sync_fts(
        self,
        conn: sqlite3.Connection,
        *,
        entity_type: str,
        entity_id: str,
        title: str,
        author: str,
        body: str,
        timestamp_utc: str,
    ) -> None:
        conn.execute(
            "DELETE FROM emissary_fts WHERE entity_type = ? AND entity_id = ?",
            (entity_type, entity_id),
        )
        conn.execute(
            "INSERT INTO emissary_fts(entity_type, entity_id, title, author, body, timestamp_utc) VALUES (?, ?, ?, ?, ?, ?)",
            (entity_type, entity_id, title, author, body, timestamp_utc),
        )

    def _delete_fts(self, conn: sqlite3.Connection, *, entity_type: str, entity_id: str) -> None:
        conn.execute(
            "DELETE FROM emissary_fts WHERE entity_type = ? AND entity_id = ?",
            (entity_type, entity_id),
        )

    # ── People & Interaction Memory ───────────────────────────────────────────

    def _hydrate_person(self, row: sqlite3.Row, conn: sqlite3.Connection) -> dict[str, Any]:
        interactions = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM interactions WHERE person_id = ? ORDER BY occurred_at DESC LIMIT 50",
                (row["person_id"],),
            ).fetchall()
        ]
        return {
            "person_id": row["person_id"],
            "name": row["name"],
            "email": row["email"],
            "handles": json.loads(row["handles_json"] or "{}"),
            "role": row["role"],
            "communication_style": row["communication_style"],
            "humor_vibe": row["humor_vibe"],
            "interests": json.loads(row["interests_json"] or "[]"),
            "response_guidance": row["response_guidance"],
            "notes": json.loads(row["notes_json"] or "[]"),
            "metadata": json.loads(row["metadata_json"] or "{}"),
            "interactions": interactions,
            "interaction_count": len(interactions),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def upsert_person(
        self,
        *,
        person_id: str,
        name: str = "",
        email: str = "",
        handles: dict[str, str] | None = None,
        role: str = "",
        communication_style: str = "",
        humor_vibe: str = "",
        interests: list[str] | None = None,
        response_guidance: str = "",
        note: str = "",
        notes: list[dict[str, Any]] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Insert or update a person record and refresh its FTS5 index."""
        pid = slugify_id(person_id, prefix="person")
        now = utc_now_iso()
        with self._connect() as conn:
            existing = conn.execute("SELECT * FROM people WHERE person_id = ?", (pid,)).fetchone()
            cur_handles = json.loads(existing["handles_json"] or "{}") if existing else {}
            if handles:
                for k, v in handles.items():
                    if v:
                        cur_handles[str(k)] = str(v)
            cur_interests = json.loads(existing["interests_json"] or "[]") if existing else []
            if interests:
                for item in interests:
                    clean = str(item).strip()
                    if clean and clean not in cur_interests:
                        cur_interests.append(clean)
            cur_notes = json.loads(existing["notes_json"] or "[]") if existing else []
            if notes:
                cur_notes = list(notes)
            if note.strip():
                cur_notes.append({"at": now, "text": note.strip()})
            cur_meta = json.loads(existing["metadata_json"] or "{}") if existing else {}
            if metadata:
                cur_meta.update(metadata)

            final_name = name.strip() or (existing["name"] if existing else pid)
            final_email = email.strip() or (existing["email"] if existing else "")
            final_role = role.strip() or (existing["role"] if existing else "")
            final_style = communication_style.strip() or (existing["communication_style"] if existing else "")
            final_humor = humor_vibe.strip() or (existing["humor_vibe"] if existing else "")
            final_guid = response_guidance.strip() or (existing["response_guidance"] if existing else "")
            created_at = existing["created_at"] if existing else now

            conn.execute(
                """
                INSERT INTO people(
                    person_id, name, email, handles_json, role, communication_style,
                    humor_vibe, interests_json, response_guidance, notes_json,
                    metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(person_id) DO UPDATE SET
                    name = excluded.name,
                    email = excluded.email,
                    handles_json = excluded.handles_json,
                    role = excluded.role,
                    communication_style = excluded.communication_style,
                    humor_vibe = excluded.humor_vibe,
                    interests_json = excluded.interests_json,
                    response_guidance = excluded.response_guidance,
                    notes_json = excluded.notes_json,
                    metadata_json = excluded.metadata_json,
                    updated_at = excluded.updated_at
                """,
                (
                    pid,
                    final_name,
                    final_email,
                    json.dumps(cur_handles, ensure_ascii=False),
                    final_role,
                    final_style,
                    final_humor,
                    json.dumps(cur_interests, ensure_ascii=False),
                    final_guid,
                    json.dumps(cur_notes[-100:], ensure_ascii=False),
                    json.dumps(cur_meta, ensure_ascii=False),
                    created_at,
                    now,
                ),
            )
            fts_body = " | ".join(
                filter(
                    None,
                    [
                        final_email,
                        final_role,
                        final_style,
                        final_humor,
                        final_guid,
                        " ".join(cur_interests),
                        " ".join(str(n.get("text") or n) for n in cur_notes[-10:]),
                        " ".join(f"{k}:{v}" for k, v in cur_handles.items()),
                    ],
                )
            )
            self._sync_fts(
                conn,
                entity_type="person",
                entity_id=pid,
                title=final_name,
                author=final_email or pid,
                body=fts_body,
                timestamp_utc=now,
            )
            row = conn.execute("SELECT * FROM people WHERE person_id = ?", (pid,)).fetchone()
            assert row is not None
            return self._hydrate_person(row, conn)

    def get_person(self, query: str) -> dict[str, Any] | None:
        """Resolve a person by exact ID, email, or partial name/handle match."""
        q = (query or "").strip().lower()
        if not q:
            return None
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM people WHERE lower(person_id) = ?", (q,)).fetchone()
            if not row:
                for cand in conn.execute("SELECT * FROM people ORDER BY updated_at DESC").fetchall():
                    hay = " ".join(
                        [
                            cand["person_id"],
                            cand["name"],
                            cand["email"],
                            cand["handles_json"],
                            cand["role"],
                        ]
                    ).lower()
                    if q in hay:
                        row = cand
                        break
            return self._hydrate_person(row, conn) if row else None

    def list_people(self, *, limit: int = 100) -> list[dict[str, Any]]:
        """List all people stored in the relationship memory vault."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM people ORDER BY updated_at DESC LIMIT ?",
                (max(1, min(int(limit), 500)),),
            ).fetchall()
            return [self._hydrate_person(r, conn) for r in rows]

    def log_interaction(
        self,
        *,
        person_id: str,
        channel: str,
        summary: str,
        direction: str = "inbound",
        tone: str = "",
        learned: str = "",
        occurred_at: str = "",
        interaction_id: str = "",
    ) -> dict[str, Any]:
        """Record an interaction with `person_id` (auto-creating a stub person if needed)."""
        pid = slugify_id(person_id, prefix="person")
        now = utc_now_iso()
        occ = occurred_at.strip() or now
        iid = interaction_id.strip() or f"int_{uuid.uuid4().hex[:12]}"
        with self._connect() as conn:
            existing = conn.execute("SELECT person_id FROM people WHERE person_id = ?", (pid,)).fetchone()
        if not existing:
            self.upsert_person(person_id=pid, name=person_id.strip() or pid)
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO interactions(
                    interaction_id, person_id, channel, direction, summary, tone, learned, occurred_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(interaction_id) DO UPDATE SET
                    channel = excluded.channel,
                    direction = excluded.direction,
                    summary = excluded.summary,
                    tone = excluded.tone,
                    learned = excluded.learned,
                    occurred_at = excluded.occurred_at
                """,
                (iid, pid, channel.strip(), direction.strip() or "inbound", summary.strip(), tone.strip(), learned.strip(), occ, now),
            )
            conn.execute("UPDATE people SET updated_at = ? WHERE person_id = ?", (now, pid))
            self._sync_fts(
                conn,
                entity_type="interaction",
                entity_id=iid,
                title=f"{pid} via {channel.strip() or 'channel'}",
                author=pid,
                body=f"{summary.strip()} | tone: {tone.strip()} | learned: {learned.strip()}",
                timestamp_utc=occ,
            )
            row = conn.execute("SELECT * FROM interactions WHERE interaction_id = ?", (iid,)).fetchone()
            return dict(row) if row else {}

    def delete_person(self, person_id: str) -> bool:
        """Delete a person and their FTS5 entries."""
        pid = slugify_id(person_id, prefix="person")
        with self._connect() as conn:
            int_ids = [r["interaction_id"] for r in conn.execute("SELECT interaction_id FROM interactions WHERE person_id = ?", (pid,)).fetchall()]
            cur = conn.execute("DELETE FROM people WHERE person_id = ?", (pid,))
            self._delete_fts(conn, entity_type="person", entity_id=pid)
            for iid in int_ids:
                self._delete_fts(conn, entity_type="interaction", entity_id=iid)
            return cur.rowcount > 0

    # ── Standing Commitments ──────────────────────────────────────────────────

    def _hydrate_commitment(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "commitment_id": row["commitment_id"],
            "title": row["title"],
            "description": row["description"],
            "person_id": row["person_id"],
            "channel": row["channel"],
            "schedule_kind": row["schedule_kind"],
            "interval_seconds": int(row["interval_seconds"] or 0),
            "due_at": row["due_at"],
            "last_completed_at": row["last_completed_at"],
            "next_due_at": row["next_due_at"],
            "status": row["status"],
            "priority": row["priority"],
            "metadata": json.loads(row["metadata_json"] or "{}"),
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def upsert_commitment(
        self,
        *,
        commitment_id: str = "",
        title: str,
        description: str = "",
        person_id: str = "",
        channel: str = "",
        schedule_kind: str = "once",
        interval_seconds: int = 0,
        due_at: str = "",
        next_due_at: str = "",
        status: str = "active",
        priority: str = "normal",
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Create or update a standing or one-shot commitment."""
        cid = slugify_id(commitment_id or title, prefix="cmt")
        now = utc_now_iso()
        kind = (schedule_kind or "once").strip().lower()
        eff_interval = int(interval_seconds or _INTERVAL_MAP.get(kind, 0))
        eff_due = due_at.strip() or next_due_at.strip()
        if not eff_due and eff_interval > 0:
            eff_due = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=eff_interval)).isoformat().replace("+00:00", "Z")
        eff_next = next_due_at.strip() or eff_due

        with self._connect() as conn:
            existing = conn.execute("SELECT * FROM commitments WHERE commitment_id = ?", (cid,)).fetchone()
            cur_meta = json.loads(existing["metadata_json"] or "{}") if existing else {}
            if metadata:
                cur_meta.update(metadata)
            created_at = existing["created_at"] if existing else now
            last_completed = existing["last_completed_at"] if existing else ""
            conn.execute(
                """
                INSERT INTO commitments(
                    commitment_id, title, description, person_id, channel, schedule_kind,
                    interval_seconds, due_at, last_completed_at, next_due_at, status,
                    priority, metadata_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(commitment_id) DO UPDATE SET
                    title = excluded.title,
                    description = excluded.description,
                    person_id = excluded.person_id,
                    channel = excluded.channel,
                    schedule_kind = excluded.schedule_kind,
                    interval_seconds = excluded.interval_seconds,
                    due_at = excluded.due_at,
                    next_due_at = excluded.next_due_at,
                    status = excluded.status,
                    priority = excluded.priority,
                    metadata_json = excluded.metadata_json,
                    updated_at = excluded.updated_at
                """,
                (
                    cid,
                    title.strip(),
                    description.strip(),
                    person_id.strip(),
                    channel.strip(),
                    kind,
                    eff_interval,
                    eff_due,
                    last_completed,
                    eff_next,
                    (status or "active").strip().lower(),
                    (priority or "normal").strip().lower(),
                    json.dumps(cur_meta, ensure_ascii=False),
                    created_at,
                    now,
                ),
            )
            self._sync_fts(
                conn,
                entity_type="commitment",
                entity_id=cid,
                title=title.strip(),
                author=person_id.strip() or "self",
                body=f"{description.strip()} | {channel.strip()} | {kind} | {priority}",
                timestamp_utc=eff_next or now,
            )
            row = conn.execute("SELECT * FROM commitments WHERE commitment_id = ?", (cid,)).fetchone()
            assert row is not None
            return self._hydrate_commitment(row)

    def complete_commitment(self, commitment_id: str, *, completed_at: str = "") -> dict[str, Any] | None:
        """Mark a commitment completed; recurring commitments automatically advance `next_due_at`."""
        cid = slugify_id(commitment_id, prefix="cmt")
        now_dt = dt.datetime.now(dt.timezone.utc)
        now = completed_at.strip() or now_dt.isoformat().replace("+00:00", "Z")
        comp_ts = parse_iso_timestamp(now) or now_dt.timestamp()
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM commitments WHERE commitment_id = ?", (cid,)).fetchone()
            if not row:
                return None
            kind = str(row["schedule_kind"] or "once").lower()
            interval = int(row["interval_seconds"] or _INTERVAL_MAP.get(kind, 0))
            if kind != "once" and interval > 0:
                next_dt = dt.datetime.fromtimestamp(comp_ts + interval, tz=dt.timezone.utc)
                next_due = next_dt.isoformat().replace("+00:00", "Z")
                new_status = "active"
            else:
                next_due = row["next_due_at"]
                new_status = "completed"
            conn.execute(
                """
                UPDATE commitments
                SET last_completed_at = ?, next_due_at = ?, status = ?, updated_at = ?
                WHERE commitment_id = ?
                """,
                (now, next_due, new_status, utc_now_iso(), cid),
            )
            updated = conn.execute("SELECT * FROM commitments WHERE commitment_id = ?", (cid,)).fetchone()
            return self._hydrate_commitment(updated) if updated else None

    def list_commitments(self, *, status: str = "", include_completed: bool = True) -> list[dict[str, Any]]:
        """List commitments optionally filtered by status."""
        with self._connect() as conn:
            if status.strip():
                rows = conn.execute(
                    "SELECT * FROM commitments WHERE status = ? ORDER BY next_due_at ASC, updated_at DESC",
                    (status.strip().lower(),),
                ).fetchall()
            elif not include_completed:
                rows = conn.execute(
                    "SELECT * FROM commitments WHERE status != 'completed' ORDER BY next_due_at ASC, updated_at DESC"
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM commitments ORDER BY next_due_at ASC, updated_at DESC").fetchall()
            return [self._hydrate_commitment(r) for r in rows]

    def list_due_commitments(self, *, as_of_ts: float | None = None) -> list[dict[str, Any]]:
        """Return active commitments whose `next_due_at` is <= `as_of_ts` (or unscheduled active items if due)."""
        cutoff = dt.datetime.now(dt.timezone.utc).timestamp() if as_of_ts is None else float(as_of_ts)
        due: list[dict[str, Any]] = []
        for c in self.list_commitments(status="active"):
            nd = str(c.get("next_due_at") or c.get("due_at") or "").strip()
            if not nd:
                continue
            ts = parse_iso_timestamp(nd)
            if ts > 0 and ts <= cutoff:
                item = dict(c)
                item["overdue_seconds"] = max(0, int(round(cutoff - ts)))
                due.append(item)
        return due

    def delete_commitment(self, commitment_id: str) -> bool:
        """Delete a commitment and its FTS5 entry."""
        cid = slugify_id(commitment_id, prefix="cmt")
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM commitments WHERE commitment_id = ?", (cid,))
            self._delete_fts(conn, entity_type="commitment", entity_id=cid)
            return cur.rowcount > 0

    # ── FTS5 Cross-Memory Search ──────────────────────────────────────────────

    def search(self, query: str, *, entity_types: list[str] | None = None, limit: int = 30) -> list[dict[str, Any]]:
        """Full-text FTS5 search across people, interactions, and commitments."""
        expr = _fts_query_expr(query)
        if not expr:
            return []
        types = [t.strip().lower() for t in (entity_types or []) if t.strip()]
        sql = (
            "SELECT entity_type, entity_id, title, author, "
            "snippet(emissary_fts, 4, '[', ']', '...', 24) AS snippet, timestamp_utc "
            "FROM emissary_fts WHERE emissary_fts MATCH ?"
        )
        params: list[Any] = [expr]
        if types:
            placeholders = ",".join("?" for _ in types)
            sql += f" AND entity_type IN ({placeholders})"
            params.extend(types)
        sql += " ORDER BY bm25(emissary_fts) LIMIT ?"
        params.append(max(1, min(int(limit), 200)))
        with self._connect() as conn:
            return [dict(r) for r in conn.execute(sql, params).fetchall()]

    # ── Heartbeat & Sibling Storage ───────────────────────────────────────────

    def record_heartbeat(self, packet: dict[str, Any], *, source: str = "local") -> dict[str, Any]:
        """Persist a heartbeat packet and update the materialized `siblings` view."""
        emissary_id = str(packet.get("emissary_id") or slugify_id(str(packet.get("emissary_name") or "emissary"))).strip()
        machine_id = str(packet.get("machine_id") or "localhost").strip()
        sibling_key = f"{machine_id}:{emissary_id}"
        now_iso = utc_now_iso()
        emitted_at = str(packet.get("emitted_at_iso") or now_iso)
        emitted_ts = float(packet.get("emitted_at_ts") or parse_iso_timestamp(emitted_at) or dt.datetime.now(dt.timezone.utc).timestamp())
        hb_id = str(packet.get("heartbeat_id") or f"hb_{hashlib.sha256(f'{sibling_key}:{emitted_at}'.encode()).hexdigest()[:16]}")
        raw_str = json.dumps(packet, sort_keys=True, ensure_ascii=False)

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO heartbeats(
                    heartbeat_id, emissary_id, emissary_name, machine_id, status, cadence_mode,
                    last_check_ts, next_expected_ts, expected_interval_seconds, grace_seconds,
                    host_uptime_seconds, payload_sha256, signature, signature_valid,
                    emitted_at, received_at, raw_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(heartbeat_id) DO NOTHING
                """,
                (
                    hb_id,
                    emissary_id,
                    str(packet.get("emissary_name") or emissary_id),
                    machine_id,
                    str(packet.get("status") or "active"),
                    str(packet.get("cadence_mode") or "hourly"),
                    float(packet.get("last_check_ts") or 0.0),
                    float(packet.get("next_expected_ts") or 0.0),
                    float(packet.get("expected_interval_seconds") or 3600.0),
                    float(packet.get("grace_seconds") or 300.0),
                    float(packet.get("host_uptime_seconds") or 0.0),
                    str(packet.get("payload_sha256") or ""),
                    str(packet.get("signature") or ""),
                    1 if packet.get("signature_valid") else 0,
                    emitted_at,
                    now_iso,
                    raw_str,
                ),
            )
            existing = conn.execute("SELECT * FROM siblings WHERE sibling_key = ?", (sibling_key,)).fetchone()
            prev_ts = float(existing["last_heartbeat_ts"] or 0.0) if existing else 0.0
            if emitted_ts >= prev_ts or not existing:
                st = str(packet.get("status") or "active")
                paused_at_ts = emitted_ts if st == "paused_for_upgrade" else 0.0
                upgrade_grace = float(packet.get("upgrade_grace_seconds") or (existing["upgrade_grace_seconds"] if existing else 900.0))
                conn.execute(
                    """
                    INSERT INTO siblings(
                        sibling_key, emissary_id, emissary_name, machine_id, status, cadence_mode,
                        last_check_ts, next_expected_ts, expected_interval_seconds, grace_seconds,
                        host_uptime_seconds, last_heartbeat_ts, last_heartbeat_at, paused_at_ts,
                        upgrade_grace_seconds, alert_state, last_alerted_at_ts, last_alerted_episode_ts,
                        alert_count, ack_state, source, raw_json, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ok', 0, 0, 0, '', ?, ?, ?)
                    ON CONFLICT(sibling_key) DO UPDATE SET
                        emissary_name = excluded.emissary_name,
                        status = excluded.status,
                        cadence_mode = excluded.cadence_mode,
                        last_check_ts = excluded.last_check_ts,
                        next_expected_ts = excluded.next_expected_ts,
                        expected_interval_seconds = excluded.expected_interval_seconds,
                        grace_seconds = excluded.grace_seconds,
                        host_uptime_seconds = excluded.host_uptime_seconds,
                        last_heartbeat_ts = excluded.last_heartbeat_ts,
                        last_heartbeat_at = excluded.last_heartbeat_at,
                        paused_at_ts = excluded.paused_at_ts,
                        upgrade_grace_seconds = excluded.upgrade_grace_seconds,
                        source = excluded.source,
                        raw_json = excluded.raw_json,
                        updated_at = excluded.updated_at
                    """,
                    (
                        sibling_key,
                        emissary_id,
                        str(packet.get("emissary_name") or emissary_id),
                        machine_id,
                        st,
                        str(packet.get("cadence_mode") or "hourly"),
                        float(packet.get("last_check_ts") or 0.0),
                        float(packet.get("next_expected_ts") or 0.0),
                        float(packet.get("expected_interval_seconds") or 3600.0),
                        float(packet.get("grace_seconds") or 300.0),
                        float(packet.get("host_uptime_seconds") or 0.0),
                        emitted_ts,
                        emitted_at,
                        paused_at_ts,
                        upgrade_grace,
                        source,
                        raw_str,
                        now_iso,
                    ),
                )
            row = conn.execute("SELECT * FROM siblings WHERE sibling_key = ?", (sibling_key,)).fetchone()
            return dict(row) if row else {}

    def register_sibling(
        self,
        *,
        emissary_id: str,
        emissary_name: str = "",
        machine_id: str = "localhost",
        expected_interval_seconds: float = 3600.0,
        grace_seconds: float = 300.0,
        upgrade_grace_seconds: float = 900.0,
        next_expected_ts: float = 0.0,
        status: str = "registered",
        source: str = "manual",
    ) -> dict[str, Any]:
        """Register or update expected timing thresholds for a sibling emissary."""
        eid = slugify_id(emissary_id or emissary_name, prefix="emissary")
        mid = (machine_id or "localhost").strip()
        key = f"{mid}:{eid}"
        now_iso = utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO siblings(
                    sibling_key, emissary_id, emissary_name, machine_id, status, cadence_mode,
                    last_check_ts, next_expected_ts, expected_interval_seconds, grace_seconds,
                    host_uptime_seconds, last_heartbeat_ts, last_heartbeat_at, paused_at_ts,
                    upgrade_grace_seconds, alert_state, last_alerted_at_ts, last_alerted_episode_ts,
                    alert_count, ack_state, source, raw_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'hourly', 0, ?, ?, ?, 0, 0, '', 0, ?, 'ok', 0, 0, 0, '', ?, '{}', ?)
                ON CONFLICT(sibling_key) DO UPDATE SET
                    emissary_name = CASE WHEN excluded.emissary_name != '' THEN excluded.emissary_name ELSE siblings.emissary_name END,
                    expected_interval_seconds = excluded.expected_interval_seconds,
                    grace_seconds = excluded.grace_seconds,
                    upgrade_grace_seconds = excluded.upgrade_grace_seconds,
                    next_expected_ts = CASE WHEN excluded.next_expected_ts > 0 THEN excluded.next_expected_ts ELSE siblings.next_expected_ts END,
                    source = excluded.source,
                    updated_at = excluded.updated_at
                """,
                (
                    key,
                    eid,
                    emissary_name.strip() or eid,
                    mid,
                    status,
                    float(next_expected_ts),
                    float(expected_interval_seconds),
                    float(grace_seconds),
                    float(upgrade_grace_seconds),
                    source,
                    now_iso,
                ),
            )
            row = conn.execute("SELECT * FROM siblings WHERE sibling_key = ?", (key,)).fetchone()
            return dict(row) if row else {}

    def list_siblings(self) -> list[dict[str, Any]]:
        """Return all registered sibling emissaries."""
        with self._connect() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM siblings ORDER BY emissary_name ASC, machine_id ASC").fetchall()]

    def update_sibling_alert_state(
        self,
        sibling_key: str,
        *,
        alert_state: str,
        last_alerted_at_ts: float | None = None,
        last_alerted_episode_ts: float | None = None,
        increment_count: bool = False,
        ack_state: str | None = None,
    ) -> dict[str, Any] | None:
        """Persist coalesced alert state on a sibling row."""
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM siblings WHERE sibling_key = ?", (sibling_key,)).fetchone()
            if not row:
                return None
            cnt = int(row["alert_count"] or 0) + (1 if increment_count else 0)
            la = float(row["last_alerted_at_ts"] or 0.0) if last_alerted_at_ts is None else float(last_alerted_at_ts)
            le = float(row["last_alerted_episode_ts"] or 0.0) if last_alerted_episode_ts is None else float(last_alerted_episode_ts)
            ack = str(row["ack_state"] or "") if ack_state is None else ack_state
            conn.execute(
                """
                UPDATE siblings
                SET alert_state = ?, last_alerted_at_ts = ?, last_alerted_episode_ts = ?,
                    alert_count = ?, ack_state = ?, updated_at = ?
                WHERE sibling_key = ?
                """,
                (alert_state, la, le, cnt, ack, utc_now_iso(), sibling_key),
            )
            updated = conn.execute("SELECT * FROM siblings WHERE sibling_key = ?", (sibling_key,)).fetchone()
            return dict(updated) if updated else None

    def remove_sibling(self, sibling_key: str) -> bool:
        """Remove a sibling from the local heartbeat matrix."""
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM siblings WHERE sibling_key = ? OR emissary_id = ?", (sibling_key, sibling_key))
            return cur.rowcount > 0

    def list_heartbeats(self, *, emissary_id: str = "", limit: int = 50) -> list[dict[str, Any]]:
        """List recent heartbeat log records."""
        with self._connect() as conn:
            if emissary_id.strip():
                rows = conn.execute(
                    "SELECT * FROM heartbeats WHERE emissary_id = ? ORDER BY emitted_at DESC LIMIT ?",
                    (emissary_id.strip(), max(1, min(int(limit), 200))),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM heartbeats ORDER BY emitted_at DESC LIMIT ?",
                    (max(1, min(int(limit), 200)),),
                ).fetchall()
            return [dict(r) for r in rows]

    def record_cadence_event(
        self,
        *,
        channel: str,
        kind: str,
        message_id: str = "",
        note: str = "",
        next_mode: str = "",
        next_delay_seconds: int = 0,
        occurred_at: str = "",
    ) -> dict[str, Any]:
        """Log a cadence event into SQLite for dashboard timeline & audit."""
        eid = f"cad_{uuid.uuid4().hex[:12]}"
        occ = occurred_at.strip() or utc_now_iso()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO cadence_events(
                    event_id, channel, kind, message_id, note, next_mode, next_delay_seconds, occurred_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (eid, channel, kind, message_id, note, next_mode, int(next_delay_seconds), occ),
            )
            row = conn.execute("SELECT * FROM cadence_events WHERE event_id = ?", (eid,)).fetchone()
            return dict(row) if row else {}

    def list_cadence_events(self, *, limit: int = 40) -> list[dict[str, Any]]:
        """Return recent cadence audit events."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM cadence_events ORDER BY occurred_at DESC LIMIT ?",
                (max(1, min(int(limit), 200)),),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_stats(self) -> dict[str, Any]:
        """Return live SQLite row counts."""
        with self._connect() as conn:
            counts = {
                "people": conn.execute("SELECT COUNT(*) FROM people").fetchone()[0],
                "interactions": conn.execute("SELECT COUNT(*) FROM interactions").fetchone()[0],
                "commitments": conn.execute("SELECT COUNT(*) FROM commitments").fetchone()[0],
                "commitments_active": conn.execute("SELECT COUNT(*) FROM commitments WHERE status = 'active'").fetchone()[0],
                "siblings": conn.execute("SELECT COUNT(*) FROM siblings").fetchone()[0],
                "heartbeats": conn.execute("SELECT COUNT(*) FROM heartbeats").fetchone()[0],
                "cadence_events": conn.execute("SELECT COUNT(*) FROM cadence_events").fetchone()[0],
            }
        return {"db_path": str(self.db_path), "counts": counts}
