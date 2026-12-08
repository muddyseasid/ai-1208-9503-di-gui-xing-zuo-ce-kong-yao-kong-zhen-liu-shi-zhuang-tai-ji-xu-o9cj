from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum
import json
from typing import Any, Union
import zlib


class MachineState(str, Enum):
    WARMUP = "WARMUP"
    UPLINK_PARSE = "UPLINK_PARSE"
    VERIFY_WAIT = "VERIFY_WAIT"
    CANCELLED = "CANCELLED"
    RESYNC_SEEK = "RESYNC_SEEK"


def canonical_payload_json(payload: dict[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def compute_payload_crc32(payload: dict[str, Any]) -> str:
    return f"{zlib.crc32(canonical_payload_json(payload).encode('utf-8')) & 0xFFFFFFFF:08x}"


@dataclass(frozen=True)
class MachineConfig:
    max_nesting_depth: int = 12
    max_header_attrs: int = 16
    read_only_opcodes: tuple[str, ...] = ("TELEM_PING", "ORBIT_EPHEM_READ", "THERMAL_POLL", "POWER_STATUS")


@dataclass(frozen=True)
class FrameHeader:
    seq: int
    sat_id: str
    ephemeris_version: str | None
    crc32_hex: str | None
    idempotency_key: str | None
    priority: int
    extra_attrs: tuple[tuple[str, str], ...]

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["extra_attrs"] = dict(self.extra_attrs)
        return d


@dataclass(frozen=True)
class SealedTelecommandFrame:
    header: FrameHeader
    payload: dict[str, Any]
    canonical_json: str
    computed_crc32: str
    early_emitted: bool
    buffered_only: bool
    frame_span_start: int
    frame_span_end: int
    payload_span_start: int
    payload_span_end: int
    frame_byte_start: int = -1
    frame_byte_end: int = -1
    payload_byte_start: int = -1
    payload_byte_end: int = -1

    @property
    def opcode(self) -> str:
        val = self.payload.get("op")
        return str(val) if isinstance(val, str) else ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "header": self.header.to_dict(),
            "payload": self.payload,
            "computed_crc32": self.computed_crc32,
            "early_emitted": self.early_emitted,
            "buffered_only": self.buffered_only,
            "frame_span": [self.frame_span_start, self.frame_span_end],
            "payload_span": [self.payload_span_start, self.payload_span_end],
            "frame_byte_span": [self.frame_byte_start, self.frame_byte_end],
            "payload_byte_span": [self.payload_byte_start, self.payload_byte_end],
        }


@dataclass(frozen=True)
class EarlyTelemetryEvent:
    sat_id: str
    seq: int
    ephemeris_version: str | None
    opcode: str
    frame_span_start: int
    preview_char_offset: int

    def to_dict(self) -> dict[str, Any]:
        return {"event": "EARLY_TELEMETRY", **asdict(self)}


@dataclass(frozen=True)
class FrameSealedEvent:
    frame: SealedTelecommandFrame

    def to_dict(self) -> dict[str, Any]:
        return {"event": "FRAME_SEALED", "frame": self.frame.to_dict()}


@dataclass(frozen=True)
class ProtocolFaultEvent:
    reason_code: str
    detail: str
    sat_id: str | None
    seq_opt: int | None
    char_start: int
    char_end: int
    raw_excerpt: str
    byte_start: int = -1
    byte_end: int = -1

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["seq"] = d.pop("seq_opt")
        return {"event": "PROTOCOL_FAULT", **d}


MachineEvent = Union[EarlyTelemetryEvent, FrameSealedEvent, ProtocolFaultEvent]
