from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Iterator

from leo_telecmd_fsm.constellation_wal_db.contracts import (
    EphemerisPolicyRecord,
    OptimisticLockError,
    PassSessionCheckpoint,
    PassSessionStatus,
    QuarantineRecord,
    SatelliteWatermark,
    UplinkQueueEntry,
    VersionConflictError,
    compute_policy_digest,
)

DEFAULT_READ_ONLY_OPCODES = ("TELEM_PING", "ORBIT_EPHEM_READ", "THERMAL_POLL", "POWER_STATUS")
DEFAULT_ROUTINE_OPCODES = ("TRANSPONDER_TUNE", "BEACON_RATE_SET", "PAYLOAD_WINDOW_CFG")
DEFAULT_CRITICAL_OPCODES = ("ORBIT_BURN", "ATTITUDE_SLEW", "THRUSTER_ARM", "SAFE_MODE_RESET")

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ephemeris_meta (
    singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    active_version_id TEXT NOT NULL,
    catalog_revision INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ephemeris_versions (
    version_id TEXT PRIMARY KEY, policy_hash TEXT NOT NULL,
    allowed_opcodes_json TEXT NOT NULL, read_only_opcodes_json TEXT NOT NULL,
    critical_opcodes_json TEXT NOT NULL, max_delta_v_mps REAL NOT NULL,
    max_slew_deg REAL NOT NULL, max_burn_sec REAL NOT NULL, created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS satellite_watermarks (
    sat_id TEXT PRIMARY KEY, highest_committed_seq INTEGER NOT NULL,
    ephemeris_version TEXT NOT NULL, lock_revision INTEGER NOT NULL, updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS pass_sessions (
    session_id TEXT PRIMARY KEY, sat_id TEXT NOT NULL, ground_station TEXT NOT NULL,
    bound_ephemeris_version TEXT NOT NULL, status TEXT NOT NULL, buffer_high_water INTEGER NOT NULL,
    committed_count INTEGER NOT NULL, quarantined_count INTEGER NOT NULL, updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS uplink_queue (
    queue_id INTEGER PRIMARY KEY AUTOINCREMENT, idempotency_key TEXT NOT NULL UNIQUE,
    session_id TEXT NOT NULL, sat_id TEXT NOT NULL, seq INTEGER NOT NULL,
    ephemeris_version TEXT NOT NULL, opcode TEXT NOT NULL, risk_tier TEXT NOT NULL,
    disposition TEXT NOT NULL, payload_json TEXT NOT NULL, crc32_hex TEXT NOT NULL,
    source_span_start INTEGER NOT NULL, source_span_end INTEGER NOT NULL, committed_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_uplink_sat_seq ON uplink_queue (sat_id, seq);
CREATE TABLE IF NOT EXISTS quarantined_frames (
    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, sat_id TEXT NOT NULL,
    seq_opt INTEGER, ephemeris_version TEXT NOT NULL, reason_code TEXT NOT NULL, detail TEXT NOT NULL,
    raw_excerpt TEXT NOT NULL, byte_offset INTEGER NOT NULL, char_offset INTEGER NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_quarantine_sat ON quarantined_frames (sat_id, quarantine_id);
"""


class ConstellationWalStore:
    def __init__(
        self,
        data_dir: str | Path,
        default_version: str = "ephem-2026.12-r1",
        max_delta_v_mps: float = 12.5,
        max_slew_deg: float = 45.0,
        max_burn_sec: float = 180.0,
    ) -> None:
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self._data_dir / "constellation_wal.db"
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        for pragma in ("journal_mode=WAL", "synchronous=NORMAL", "foreign_keys=ON", "busy_timeout=5000"):
            self._conn.execute(f"PRAGMA {pragma};")
        with self._lock:
            self._conn.executescript(_SCHEMA_SQL)
        self._active_policy_cache: EphemerisPolicyRecord | None = None
        self._seed_default_policy(default_version, max_delta_v_mps, max_slew_deg, max_burn_sec)

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def _seed_default_policy(self, version_id: str, dv: float, slew: float, burn: float) -> None:
        with self._write_tx() as conn:
            if conn.execute("SELECT 1 FROM ephemeris_meta WHERE singleton_id = 1").fetchone() is not None:
                return
            allowed = DEFAULT_READ_ONLY_OPCODES + DEFAULT_ROUTINE_OPCODES + DEFAULT_CRITICAL_OPCODES
            digest = compute_policy_digest(version_id, allowed, DEFAULT_READ_ONLY_OPCODES, DEFAULT_CRITICAL_OPCODES, dv, slew, burn)
            conn.execute(
                "INSERT INTO ephemeris_versions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (version_id, digest, json.dumps(list(allowed)), json.dumps(list(DEFAULT_READ_ONLY_OPCODES)),
                 json.dumps(list(DEFAULT_CRITICAL_OPCODES)), float(dv), float(slew), float(burn), time.time()),
            )
            conn.execute("INSERT INTO ephemeris_meta VALUES (1, ?, 1)", (version_id,))

    def _row_to_policy(self, r: sqlite3.Row, active_id: str, cat_rev: int) -> EphemerisPolicyRecord:
        return EphemerisPolicyRecord(
            r["version_id"], cat_rev, r["policy_hash"], tuple(json.loads(r["allowed_opcodes_json"])),
            tuple(json.loads(r["read_only_opcodes_json"])), tuple(json.loads(r["critical_opcodes_json"])),
            float(r["max_delta_v_mps"]), float(r["max_slew_deg"]), float(r["max_burn_sec"]),
            r["version_id"] == active_id, float(r["created_at"]),
        )

    def _row_to_wm(self, r: sqlite3.Row) -> SatelliteWatermark:
        return SatelliteWatermark(r["sat_id"], int(r["highest_committed_seq"]), r["ephemeris_version"], int(r["lock_revision"]), float(r["updated_at"]))

    def _row_to_session(self, r: sqlite3.Row) -> PassSessionCheckpoint:
        return PassSessionCheckpoint(
            r["session_id"], r["sat_id"], r["ground_station"], r["bound_ephemeris_version"],
            PassSessionStatus(r["status"]), int(r["buffer_high_water"]), int(r["committed_count"]),
            int(r["quarantined_count"]), float(r["updated_at"]),
        )

    def _row_to_uplink(self, r: sqlite3.Row) -> UplinkQueueEntry:
        return UplinkQueueEntry(
            int(r["queue_id"]), r["idempotency_key"], r["session_id"], r["sat_id"], int(r["seq"]),
            r["ephemeris_version"], r["opcode"], r["risk_tier"], r["disposition"], r["payload_json"],
            r["crc32_hex"], int(r["source_span_start"]), int(r["source_span_end"]), float(r["committed_at"]),
        )

    def _row_to_quarantine(self, r: sqlite3.Row) -> QuarantineRecord:
        return QuarantineRecord(
            int(r["quarantine_id"]), r["session_id"], r["sat_id"],
            int(r["seq_opt"]) if r["seq_opt"] is not None else None, r["ephemeris_version"],
            r["reason_code"], r["detail"], r["raw_excerpt"], int(r["byte_offset"]), int(r["char_offset"]),
            float(r["created_at"]),
        )

    def get_active_policy(self) -> EphemerisPolicyRecord:
        with self._lock:
            if self._active_policy_cache is not None:
                return self._active_policy_cache
            meta = self._conn.execute("SELECT active_version_id, catalog_revision FROM ephemeris_meta WHERE singleton_id = 1").fetchone()
            row = self._conn.execute("SELECT * FROM ephemeris_versions WHERE version_id = ?", (meta["active_version_id"],)).fetchone()
            policy = self._row_to_policy(row, meta["active_version_id"], int(meta["catalog_revision"]))
            self._active_policy_cache = policy
            return policy

    def list_policies(self) -> list[EphemerisPolicyRecord]:
        with self._lock:
            meta = self._conn.execute("SELECT active_version_id, catalog_revision FROM ephemeris_meta WHERE singleton_id = 1").fetchone()
            rows = self._conn.execute("SELECT * FROM ephemeris_versions ORDER BY created_at ASC").fetchall()
            return [self._row_to_policy(r, meta["active_version_id"], int(meta["catalog_revision"])) for r in rows]

    def publish_policy(
        self,
        version_id: str,
        expected_catalog_revision: int,
        allowed_opcodes: tuple[str, ...] | None = None,
        read_only_opcodes: tuple[str, ...] | None = None,
        critical_opcodes: tuple[str, ...] | None = None,
        max_delta_v_mps: float | None = None,
        max_slew_deg: float | None = None,
        max_burn_sec: float | None = None,
        activate: bool = True,
    ) -> EphemerisPolicyRecord:
        with self._write_tx() as conn:
            meta = conn.execute("SELECT active_version_id, catalog_revision FROM ephemeris_meta WHERE singleton_id = 1").fetchone()
            actual_rev = int(meta["catalog_revision"])
            if actual_rev != expected_catalog_revision:
                raise OptimisticLockError("ephemeris_catalog", expected_catalog_revision, actual_rev)
            cur = conn.execute("SELECT * FROM ephemeris_versions WHERE version_id = ?", (meta["active_version_id"],)).fetchone()
            ro = tuple(read_only_opcodes) if read_only_opcodes is not None else tuple(json.loads(cur["read_only_opcodes_json"]))
            crit = tuple(critical_opcodes) if critical_opcodes is not None else tuple(json.loads(cur["critical_opcodes_json"]))
            all_ops = tuple(allowed_opcodes) if allowed_opcodes is not None else tuple(json.loads(cur["allowed_opcodes_json"]))
            dv = float(cur["max_delta_v_mps"] if max_delta_v_mps is None else max_delta_v_mps)
            slew = float(cur["max_slew_deg"] if max_slew_deg is None else max_slew_deg)
            burn = float(cur["max_burn_sec"] if max_burn_sec is None else max_burn_sec)
            digest = compute_policy_digest(version_id, all_ops, ro, crit, dv, slew, burn)
            now = time.time()
            conn.execute(
                "INSERT OR REPLACE INTO ephemeris_versions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (version_id, digest, json.dumps(list(all_ops)), json.dumps(list(ro)), json.dumps(list(crit)), dv, slew, burn, now),
            )
            new_rev, new_active = actual_rev + 1, (version_id if activate else meta["active_version_id"])
            conn.execute("UPDATE ephemeris_meta SET active_version_id = ?, catalog_revision = ? WHERE singleton_id = 1", (new_active, new_rev))
            if activate:
                conn.execute(
                    "UPDATE pass_sessions SET status = ?, updated_at = ? WHERE status = ? AND bound_ephemeris_version != ?",
                    (PassSessionStatus.STALE_VERSION.value, now, PassSessionStatus.OPEN.value, new_active),
                )
            row = conn.execute("SELECT * FROM ephemeris_versions WHERE version_id = ?", (version_id,)).fetchone()
            record = self._row_to_policy(row, new_active, new_rev)
        self._active_policy_cache = None
        return record

    def switch_active_policy(self, version_id: str, expected_catalog_revision: int) -> EphemerisPolicyRecord:
        with self._write_tx() as conn:
            meta = conn.execute("SELECT active_version_id, catalog_revision FROM ephemeris_meta WHERE singleton_id = 1").fetchone()
            actual_rev = int(meta["catalog_revision"])
            if actual_rev != expected_catalog_revision:
                raise OptimisticLockError("ephemeris_catalog", expected_catalog_revision, actual_rev)
            row = conn.execute("SELECT * FROM ephemeris_versions WHERE version_id = ?", (version_id,)).fetchone()
            if row is None:
                raise KeyError(f"unknown ephemeris version: {version_id}")
            new_rev, now = actual_rev + 1, time.time()
            conn.execute("UPDATE ephemeris_meta SET active_version_id = ?, catalog_revision = ? WHERE singleton_id = 1", (version_id, new_rev))
            conn.execute(
                "UPDATE pass_sessions SET status = ?, updated_at = ? WHERE status = ? AND bound_ephemeris_version != ?",
                (PassSessionStatus.STALE_VERSION.value, now, PassSessionStatus.OPEN.value, version_id),
            )
            record = self._row_to_policy(row, version_id, new_rev)
        self._active_policy_cache = None
        return record

    def upsert_pass_session(self, session_id: str, sat_id: str, ground_station: str, bound_ephemeris_version: str) -> PassSessionCheckpoint:
        now = time.time()
        with self._write_tx() as conn:
            conn.execute(
                "INSERT INTO pass_sessions VALUES (?, ?, ?, ?, ?, 0, 0, 0, ?) ON CONFLICT(session_id) DO UPDATE SET updated_at = excluded.updated_at",
                (session_id, sat_id, ground_station, bound_ephemeris_version, PassSessionStatus.OPEN.value, now),
            )
        return self.get_pass_session(session_id)  # type: ignore[return-value]

    def get_pass_session(self, session_id: str) -> PassSessionCheckpoint | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM pass_sessions WHERE session_id = ?", (session_id,)).fetchone()
            return self._row_to_session(row) if row is not None else None

    def update_pass_session(
        self,
        session_id: str,
        status: PassSessionStatus | None = None,
        buffer_high_water: int | None = None,
    ) -> PassSessionCheckpoint | None:
        with self._write_tx() as conn:
            row = conn.execute("SELECT * FROM pass_sessions WHERE session_id = ?", (session_id,)).fetchone()
            if row is None:
                return None
            next_status = status.value if status is not None else row["status"]
            next_hw = max(int(row["buffer_high_water"]), int(buffer_high_water or 0))
            conn.execute(
                "UPDATE pass_sessions SET status = ?, buffer_high_water = ?, updated_at = ? WHERE session_id = ?",
                (next_status, next_hw, time.time(), session_id),
            )
        return self.get_pass_session(session_id)

    def get_satellite_watermark(self, sat_id: str) -> SatelliteWatermark:
        with self._lock:
            row = self._conn.execute("SELECT * FROM satellite_watermarks WHERE sat_id = ?", (sat_id,)).fetchone()
            if row is None:
                return SatelliteWatermark(sat_id, 0, self.get_active_policy().version_id, 0, 0.0)
            return self._row_to_wm(row)

    def commit_uplink_atomic(
        self,
        idempotency_key: str,
        session_id: str,
        sat_id: str,
        seq: int,
        ephemeris_version: str,
        opcode: str,
        risk_tier: str,
        disposition: str,
        payload_json: str,
        crc32_hex: str,
        source_span_start: int,
        source_span_end: int,
        expected_lock_revision: int | None = None,
    ) -> tuple[UplinkQueueEntry, SatelliteWatermark, bool]:
        now = time.time()
        with self._write_tx() as conn:
            existing = conn.execute("SELECT * FROM uplink_queue WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
            if existing is not None:
                wm_row = conn.execute("SELECT * FROM satellite_watermarks WHERE sat_id = ?", (sat_id,)).fetchone()
                wm = self._row_to_wm(wm_row) if wm_row is not None else SatelliteWatermark(sat_id, int(existing["seq"]), existing["ephemeris_version"], 1, now)
                return self._row_to_uplink(existing), wm, True

            active_ver = conn.execute("SELECT active_version_id FROM ephemeris_meta WHERE singleton_id = 1").fetchone()["active_version_id"]
            if ephemeris_version != active_ver:
                raise VersionConflictError(ephemeris_version, active_ver)

            wm_row = conn.execute("SELECT * FROM satellite_watermarks WHERE sat_id = ?", (sat_id,)).fetchone()
            cur_seq = int(wm_row["highest_committed_seq"]) if wm_row is not None else 0
            cur_rev = int(wm_row["lock_revision"]) if wm_row is not None else 0
            if expected_lock_revision is not None and expected_lock_revision != cur_rev:
                raise OptimisticLockError(f"satellite_watermark:{sat_id}", expected_lock_revision, cur_rev)
            if seq <= cur_seq:
                raise OptimisticLockError(f"satellite_seq:{sat_id}", seq, cur_seq)

            next_rev = cur_rev + 1
            if wm_row is None:
                conn.execute("INSERT INTO satellite_watermarks VALUES (?, ?, ?, ?, ?)", (sat_id, seq, ephemeris_version, next_rev, now))
            else:
                cur = conn.execute(
                    "UPDATE satellite_watermarks SET highest_committed_seq = ?, ephemeris_version = ?, lock_revision = ?, updated_at = ? WHERE sat_id = ? AND lock_revision = ?",
                    (seq, ephemeris_version, next_rev, now, sat_id, cur_rev),
                )
                if cur.rowcount != 1:
                    raise OptimisticLockError(f"satellite_watermark:{sat_id}", cur_rev, cur_rev + 1)

            cursor = conn.execute(
                "INSERT INTO uplink_queue (idempotency_key, session_id, sat_id, seq, ephemeris_version, opcode, risk_tier, disposition, payload_json, crc32_hex, source_span_start, source_span_end, committed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (idempotency_key, session_id, sat_id, seq, ephemeris_version, opcode, risk_tier, disposition, payload_json, crc32_hex, source_span_start, source_span_end, now),
            )
            conn.execute("UPDATE pass_sessions SET committed_count = committed_count + 1, updated_at = ? WHERE session_id = ?", (now, session_id))
            entry = UplinkQueueEntry(
                int(cursor.lastrowid), idempotency_key, session_id, sat_id, seq, ephemeris_version,
                opcode, risk_tier, disposition, payload_json, crc32_hex, source_span_start, source_span_end, now,
            )
            return entry, SatelliteWatermark(sat_id, seq, ephemeris_version, next_rev, now), False

    def record_quarantine(
        self,
        session_id: str,
        sat_id: str,
        seq_opt: int | None,
        ephemeris_version: str,
        reason_code: str,
        detail: str,
        raw_excerpt: str,
        byte_offset: int,
        char_offset: int,
    ) -> QuarantineRecord:
        now = time.time()
        with self._write_tx() as conn:
            cur = conn.execute(
                "INSERT INTO quarantined_frames (session_id, sat_id, seq_opt, ephemeris_version, reason_code, detail, raw_excerpt, byte_offset, char_offset, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (session_id, sat_id, seq_opt, ephemeris_version, reason_code, detail, raw_excerpt, byte_offset, char_offset, now),
            )
            conn.execute("UPDATE pass_sessions SET quarantined_count = quarantined_count + 1, updated_at = ? WHERE session_id = ?", (now, session_id))
            return QuarantineRecord(int(cur.lastrowid), session_id, sat_id, seq_opt, ephemeris_version, reason_code, detail, raw_excerpt, byte_offset, char_offset, now)

    def get_uplink_by_idempotency_key(self, idempotency_key: str) -> UplinkQueueEntry | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM uplink_queue WHERE idempotency_key = ?", (idempotency_key,)).fetchone()
            return self._row_to_uplink(row) if row is not None else None

    def list_uplink_queue(self, sat_id: str | None = None, limit: int = 100) -> list[UplinkQueueEntry]:
        with self._lock:
            sql = "SELECT * FROM uplink_queue WHERE sat_id = ? ORDER BY seq ASC, queue_id ASC LIMIT ?" if sat_id is not None else "SELECT * FROM uplink_queue ORDER BY queue_id ASC LIMIT ?"
            params = (sat_id, limit) if sat_id is not None else (limit,)
            return [self._row_to_uplink(r) for r in self._conn.execute(sql, params).fetchall()]

    def list_quarantined(self, sat_id: str | None = None, session_id: str | None = None, limit: int = 100) -> list[QuarantineRecord]:
        with self._lock:
            clauses, params = [], []
            if sat_id is not None:
                clauses.append("sat_id = ?")
                params.append(sat_id)
            if session_id is not None:
                clauses.append("session_id = ?")
                params.append(session_id)
            where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.append(limit)
            rows = self._conn.execute(f"SELECT * FROM quarantined_frames {where} ORDER BY quarantine_id ASC LIMIT ?", tuple(params)).fetchall()
            return [self._row_to_quarantine(r) for r in rows]

    def health_snapshot(self) -> dict[str, Any]:
        with self._lock:
            mode = str(self._conn.execute("PRAGMA journal_mode;").fetchone()[0]).lower()
            policy = self.get_active_policy()
            return {
                "journal_mode": mode,
                "active_ephemeris_version": policy.version_id,
                "catalog_revision": policy.catalog_revision,
                "sessions_count": int(self._conn.execute("SELECT COUNT(*) FROM pass_sessions").fetchone()[0]),
                "uplink_queue_count": int(self._conn.execute("SELECT COUNT(*) FROM uplink_queue").fetchone()[0]),
                "quarantined_count": int(self._conn.execute("SELECT COUNT(*) FROM quarantined_frames").fetchone()[0]),
            }

    def close(self) -> None:
        with self._lock:
            self._conn.close()
