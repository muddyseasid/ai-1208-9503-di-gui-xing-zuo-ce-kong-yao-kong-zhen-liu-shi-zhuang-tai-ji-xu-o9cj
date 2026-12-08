from __future__ import annotations

from dataclasses import dataclass, field
import json
from pathlib import Path
import threading
from typing import Any

from leo_telecmd_fsm.bad_frame_sink.service import BadFrameSink
from leo_telecmd_fsm.constellation_wal_db.contracts import EphemerisPolicyRecord, QuarantineRecord
from leo_telecmd_fsm.constellation_wal_db.service import ConstellationWalStore
from leo_telecmd_fsm.directive_tokenizer.contracts import TokenizerConfig
from leo_telecmd_fsm.directive_tokenizer.service import DirectiveTokenizer
from leo_telecmd_fsm.orbit_cmd_machine.contracts import (
    EarlyTelemetryEvent,
    FrameSealedEvent,
    MachineConfig,
    ProtocolFaultEvent,
    canonical_payload_json,
    compute_payload_crc32,
)
from leo_telecmd_fsm.orbit_cmd_machine.service import OrbitCommandMachine
from leo_telecmd_fsm.pass_window_ingress.contracts import BackpressureError, IngressLimits, PassSessionState
from leo_telecmd_fsm.pass_window_ingress.service import PassWindowIngress
from leo_telecmd_fsm.seq_replay_shield.contracts import ShieldCheckConfig
from leo_telecmd_fsm.seq_replay_shield.service import SequenceReplayShield
from leo_telecmd_fsm.uplink_commit_gate.contracts import GateDecision
from leo_telecmd_fsm.uplink_commit_gate.service import UplinkCommitGate
from leo_telecmd_fsm.wire_text_decoder.contracts import ByteSpanAnomaly
from leo_telecmd_fsm.wire_text_decoder.service import IncrementalWireDecoder


@dataclass(frozen=True)
class CoordinatorConfig:
    max_session_buffer_bytes: int = 65536
    max_global_buffer_bytes: int = 524288
    max_nesting_depth: int = 12
    max_token_chars: int = 16384
    max_header_attrs: int = 16
    max_quarantine_excerpt_chars: int = 240
    default_ephemeris_version: str = "ephem-2026.12-r1"
    default_max_delta_v_mps: float = 12.5
    default_max_slew_deg: float = 45.0
    default_max_burn_sec: float = 180.0
    read_only_opcodes: tuple[str, ...] = ("TELEM_PING", "ORBIT_EPHEM_READ", "THERMAL_POLL", "POWER_STATUS")


def load_default_config() -> CoordinatorConfig:
    cfg_path = Path(__file__).resolve().parents[2] / "config" / "defaults.json"
    if not cfg_path.is_file():
        return CoordinatorConfig()
    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    return CoordinatorConfig(
        max_session_buffer_bytes=int(raw.get("max_session_buffer_bytes", 65536)),
        max_global_buffer_bytes=int(raw.get("max_global_buffer_bytes", 524288)),
        max_nesting_depth=int(raw.get("max_nesting_depth", 12)),
        max_token_chars=int(raw.get("max_token_chars", 16384)),
        max_header_attrs=int(raw.get("max_header_attrs", 16)),
        max_quarantine_excerpt_chars=int(raw.get("max_quarantine_excerpt_chars", 240)),
        default_ephemeris_version=str(raw.get("default_ephemeris_version", "ephem-2026.12-r1")),
        default_max_delta_v_mps=float(raw.get("default_max_delta_v_mps", 12.5)),
        default_max_slew_deg=float(raw.get("default_max_slew_deg", 45.0)),
        default_max_burn_sec=float(raw.get("default_max_burn_sec", 180.0)),
        read_only_opcodes=tuple(raw.get("read_only_opcodes", CoordinatorConfig.read_only_opcodes)),
    )


def build_wire_frame(
    seq: int,
    sat_id: str,
    payload: dict[str, Any],
    ver: str | None = None,
    include_crc: bool = True,
    crc_override: str | None = None,
    idem: str | None = None,
    priority: int | None = None,
) -> bytes:
    attrs = [f"seq={seq}", f"sat={sat_id}"]
    if ver is not None:
        attrs.append(f"ver={ver}")
    if crc_override is not None:
        attrs.append(f"crc={crc_override}")
    elif include_crc:
        attrs.append(f"crc={compute_payload_crc32(payload)}")
    if idem is not None:
        attrs.append(f"idem={idem}")
    if priority is not None:
        attrs.append(f"priority={priority}")
    return f"@CMD[{','.join(attrs)}] {canonical_payload_json(payload)} @END\n".encode("utf-8")


@dataclass
class _PassPipeline:
    session_id: str
    sat_id: str
    bound_ephemeris_version: str
    decoder: IncrementalWireDecoder
    tokenizer: DirectiveTokenizer
    machine: OrbitCommandMachine
    lock: threading.RLock = field(default_factory=threading.RLock)
    anomaly_byte_offsets: set[int] = field(default_factory=set)


@dataclass(frozen=True)
class ChunkProcessReport:
    session_id: str
    sat_id: str
    bound_ephemeris_version: str
    decoded_chars: int
    tokens_produced: int
    anomalies: tuple[ByteSpanAnomaly, ...]
    early_emits: tuple[GateDecision, ...]
    decisions: tuple[GateDecision, ...]
    fault_quarantines: tuple[QuarantineRecord, ...]
    session_status: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "sat_id": self.sat_id,
            "bound_ephemeris_version": self.bound_ephemeris_version,
            "decoded_chars": self.decoded_chars,
            "tokens_produced": self.tokens_produced,
            "anomalies": [a.to_dict() for a in self.anomalies],
            "early_emits": [e.to_dict() for e in self.early_emits],
            "decisions": [d.to_dict() for d in self.decisions],
            "fault_quarantines": [q.to_dict() for q in self.fault_quarantines],
            "session_status": self.session_status,
        }


class TelecommandCoordinator:
    def __init__(
        self,
        data_dir: str | Path,
        config: CoordinatorConfig | None = None,
        ingress_limits: IngressLimits | None = None,
        shield_config: ShieldCheckConfig | None = None,
    ) -> None:
        self.config = config or load_default_config()
        self.store = ConstellationWalStore(
            data_dir, self.config.default_ephemeris_version, self.config.default_max_delta_v_mps,
            self.config.default_max_slew_deg, self.config.default_max_burn_sec,
        )
        limits = ingress_limits or IngressLimits(self.config.max_session_buffer_bytes, self.config.max_global_buffer_bytes)
        self.ingress = PassWindowIngress(self.store, limits=limits)
        self.shield = SequenceReplayShield(self.store, config=shield_config)
        self.bad_sink = BadFrameSink(self.store, max_excerpt_chars=self.config.max_quarantine_excerpt_chars)
        self.commit_gate = UplinkCommitGate(self.store, self.bad_sink)
        self._pipelines: dict[str, _PassPipeline] = {}
        self._lock = threading.RLock()

    def open_pass(self, sat_id: str, ground_station: str = "KS-01", session_id: str | None = None) -> PassSessionState:
        state = self.ingress.open_pass(sat_id=sat_id, ground_station=ground_station, session_id=session_id)
        active = self.store.get_active_policy()
        pipe = _PassPipeline(
            state.session_id, state.sat_id, state.bound_ephemeris_version,
            IncrementalWireDecoder(strip_bom=True),
            DirectiveTokenizer(TokenizerConfig(max_token_chars=self.config.max_token_chars)),
            OrbitCommandMachine(MachineConfig(self.config.max_nesting_depth, self.config.max_header_attrs, active.read_only_opcodes), default_sat_id=state.sat_id),
        )
        with self._lock:
            self._pipelines[state.session_id] = pipe
        return state

    def feed_chunk(self, session_id: str, data: bytes, eof: bool = False) -> ChunkProcessReport:
        with self._lock:
            pipe = self._pipelines.get(session_id)
        if pipe is None:
            raise KeyError(f"unknown pass session: {session_id}")
        with pipe.lock:
            try:
                self.ingress.ingest_chunk(session_id, data, eof=eof, enforce_version=False)
            except BackpressureError as exc:
                qrec = self.bad_sink.quarantine_raw_partial(session_id, pipe.sat_id, pipe.bound_ephemeris_version, "BUFFER_OVERFLOW", str(exc), data)
                return ChunkProcessReport(session_id, pipe.sat_id, pipe.bound_ephemeris_version, 0, 0, (), (), (), (qrec,), self.ingress.get_session(session_id).status.value)

            anomalies: list[ByteSpanAnomaly] = []
            early_emits: list[GateDecision] = []
            decisions: list[GateDecision] = []
            faults: list[QuarantineRecord] = []
            decoded_chars = tokens_produced = 0
            is_cur, bound_ver, active_ver = self.ingress.check_version_binding(session_id)

            for chunk in self.ingress.drain_chunks(session_id):
                dec = pipe.decoder.feed(chunk.payload)
                decoded_chars += dec.char_length
                anomalies.extend(dec.anomalies)
                self._record_decoder_anomalies(pipe, dec.anomalies, faults)
                toks = pipe.tokenizer.feed_decoded(dec)
                tokens_produced += len(toks)
                self._dispatch_tokens(pipe, toks, chunk.byte_offset, is_cur, bound_ver, active_ver, early_emits, decisions, faults)
                if chunk.eof:
                    tail_dec = pipe.decoder.finish()
                    decoded_chars += tail_dec.char_length
                    anomalies.extend(tail_dec.anomalies)
                    self._record_decoder_anomalies(pipe, tail_dec.anomalies, faults)
                    tail_toks = pipe.tokenizer.feed_decoded(tail_dec) + pipe.tokenizer.finish()
                    tokens_produced += len(tail_toks)
                    self._dispatch_tokens(pipe, tail_toks, chunk.byte_offset + len(chunk.payload), is_cur, bound_ver, active_ver, early_emits, decisions, faults)
                    self.ingress.close_pass(session_id)

            return ChunkProcessReport(
                session_id, pipe.sat_id, pipe.bound_ephemeris_version, decoded_chars, tokens_produced,
                tuple(anomalies), tuple(early_emits), tuple(decisions), tuple(faults), self.ingress.get_session(session_id).status.value,
            )

    def _record_decoder_anomalies(
        self,
        pipe: _PassPipeline,
        anomalies: tuple[ByteSpanAnomaly, ...],
        faults: list[QuarantineRecord],
    ) -> None:
        """Persist malformed/truncated UTF-8 bytes with absolute stream offsets.

        The decoder reports split-independent byte offsets; recording them here
        guarantees the query interface can locate the original bad byte no
        matter how the transport sliced the stream. BOM stripping is metadata,
        not a malformed frame, so it is intentionally not quarantined.
        """
        for anomaly in anomalies:
            if anomaly.kind == "BOM_STRIPPED":
                continue
            if anomaly.byte_offset in pipe.anomaly_byte_offsets:
                continue
            pipe.anomaly_byte_offsets.add(anomaly.byte_offset)
            faults.append(self.bad_sink.quarantine_byte_anomaly(
                pipe.session_id, pipe.sat_id, pipe.bound_ephemeris_version,
                anomaly.kind, anomaly.byte_offset, anomaly.char_offset,
                anomaly.raw_hex, anomaly.detail,
            ))

    def _dispatch_tokens(
        self,
        pipe: _PassPipeline,
        tokens: list[Any],
        byte_offset: int,
        is_cur: bool,
        bound_ver: str,
        active_ver: str,
        early_emits: list[GateDecision],
        decisions: list[GateDecision],
        faults: list[QuarantineRecord],
    ) -> None:
        for ev in pipe.machine.feed_tokens(tokens):
            if isinstance(ev, EarlyTelemetryEvent):
                ok, code, detail = self.shield.validate_early_preview(ev.sat_id, ev.seq, pipe.bound_ephemeris_version, ev.ephemeris_version, ev.opcode)
                early_emits.append(self.commit_gate.emit_early_telemetry(
                    pipe.session_id, ev, ev.ephemeris_version or pipe.bound_ephemeris_version,
                    ok and is_cur, code if is_cur else "STALE_EPHEMERIS_VERSION",
                    detail if is_cur else f"stale session {bound_ver} != {active_ver}",
                ))
            elif isinstance(ev, FrameSealedEvent):
                verdict = self.shield.inspect_frame(ev.frame, pipe.bound_ephemeris_version, session_sat_id=pipe.sat_id)
                decisions.append(self.commit_gate.arbitrate_and_commit(pipe.session_id, ev.frame, verdict, byte_offset=ev.frame.frame_byte_start))
            elif isinstance(ev, ProtocolFaultEvent):
                # A replacement-char WARMUP fault duplicates the already recorded
                # malformed-UTF-8 quarantine; skip it to avoid double counting.
                if ev.reason_code == "ILLEGAL_TRANSITION" and ev.byte_start in pipe.anomaly_byte_offsets:
                    continue
                faults.append(self.bad_sink.quarantine_fault(pipe.session_id, pipe.sat_id, pipe.bound_ephemeris_version, ev, byte_offset=byte_offset))
                if ev.reason_code == "PASS_CANCELLED_PARTIAL":
                    self.ingress.cancel_pass(pipe.session_id)
                    faults.extend(self.commit_gate.purge_session_pending(pipe.session_id))

    def cancel_pass(self, session_id: str, reason: str = "operator_cancel") -> dict[str, Any]:
        with self._lock:
            pipe = self._pipelines.get(session_id)
        if pipe is None:
            raise KeyError(f"unknown pass session: {session_id}")
        with pipe.lock:
            state, dropped = self.ingress.cancel_pass(session_id)
            stats = pipe.decoder.stats()
            quarantined: list[QuarantineRecord] = []
            for ev in pipe.machine.cancel(char_offset=stats.chars_emitted, reason=reason, byte_offset=stats.bytes_consumed):
                if isinstance(ev, ProtocolFaultEvent):
                    quarantined.append(self.bad_sink.quarantine_fault(session_id, pipe.sat_id, pipe.bound_ephemeris_version, ev, byte_offset=stats.bytes_consumed))
            if dropped:
                quarantined.append(self.bad_sink.quarantine_raw_partial(session_id, pipe.sat_id, pipe.bound_ephemeris_version, "PASS_CANCELLED_PARTIAL", f"discarded {len(dropped)} unconsumed bytes", dropped, byte_offset=stats.bytes_consumed))
            quarantined.extend(self.commit_gate.purge_session_pending(session_id))
            return {"session": state.to_dict(), "quarantined_partials": [q.to_dict() for q in quarantined]}

    def confirm_critical(self, confirm_token: str, secondary_operator: str) -> GateDecision:
        return self.commit_gate.confirm_pending(confirm_token, secondary_operator)

    def publish_ephemeris_version(
        self,
        version_id: str,
        expected_catalog_revision: int,
        allowed_opcodes: tuple[str, ...] | None = None,
        max_delta_v_mps: float | None = None,
        max_slew_deg: float | None = None,
        max_burn_sec: float | None = None,
        activate: bool = True,
    ) -> EphemerisPolicyRecord:
        record = self.store.publish_policy(
            version_id, expected_catalog_revision, allowed_opcodes=allowed_opcodes,
            max_delta_v_mps=max_delta_v_mps, max_slew_deg=max_slew_deg, max_burn_sec=max_burn_sec, activate=activate,
        )
        if activate:
            self._invalidate_stale_open_sessions(record.version_id)
        return record

    def switch_ephemeris_version(self, version_id: str, expected_catalog_revision: int) -> EphemerisPolicyRecord:
        record = self.store.switch_active_policy(version_id, expected_catalog_revision)
        self._invalidate_stale_open_sessions(record.version_id)
        return record

    def _invalidate_stale_open_sessions(self, active_version: str) -> None:
        with self._lock:
            pipes = list(self._pipelines.values())
        for pipe in pipes:
            if pipe.bound_ephemeris_version != active_version:
                self.ingress.check_version_binding(pipe.session_id)
                self.commit_gate.purge_session_pending(pipe.session_id, reason_code="STALE_EPHEMERIS_VERSION")

    def satellite_status(self, sat_id: str) -> dict[str, Any]:
        wm = self.store.get_satellite_watermark(sat_id)
        queue = self.store.list_uplink_queue(sat_id=sat_id, limit=200)
        quarantined = self.store.list_quarantined(sat_id=sat_id, limit=200)
        return {
            "sat_id": sat_id,
            "watermark": wm.to_dict(),
            "queue_count": len(queue),
            "uplink_queue": [e.to_dict() for e in queue],
            "quarantined_count": len(quarantined),
            "quarantined": [q.to_dict() for q in quarantined],
            "pending_confirmations": [p.to_dict() for p in self.commit_gate.list_pending(sat_id=sat_id)],
            "late_annotations": [a.to_dict() for a in self.shield.late_annotations(sat_id=sat_id)],
        }

    def close(self) -> None:
        self.store.close()
