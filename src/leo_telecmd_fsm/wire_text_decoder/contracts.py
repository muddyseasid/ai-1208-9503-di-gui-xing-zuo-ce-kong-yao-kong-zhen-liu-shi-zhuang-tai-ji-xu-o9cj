from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ByteSpanAnomaly:
    kind: str
    byte_offset: int
    char_offset: int
    raw_hex: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "raw_hex": self.raw_hex,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class DecodedChunk:
    text: str
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int
    anomalies: tuple[ByteSpanAnomaly, ...]
    combining_marks_in_chunk: int
    char_byte_starts: tuple[int, ...] = ()

    @property
    def char_length(self) -> int:
        return self.char_end - self.char_start

    def to_dict(self) -> dict[str, Any]:
        return {
            "text": self.text,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "anomalies": [item.to_dict() for item in self.anomalies],
            "combining_marks_in_chunk": self.combining_marks_in_chunk,
            "char_byte_starts": list(self.char_byte_starts),
        }


@dataclass(frozen=True)
class DecoderStats:
    bytes_consumed: int
    chars_emitted: int
    bom_stripped: bool
    invalid_byte_replacements: int
    truncated_utf8_at_eof: int
    combining_marks_seen: int
    multibyte_chars_seen: int
    pending_bytes_len: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "bytes_consumed": self.bytes_consumed,
            "chars_emitted": self.chars_emitted,
            "bom_stripped": self.bom_stripped,
            "invalid_byte_replacements": self.invalid_byte_replacements,
            "truncated_utf8_at_eof": self.truncated_utf8_at_eof,
            "combining_marks_seen": self.combining_marks_seen,
            "multibyte_chars_seen": self.multibyte_chars_seen,
            "pending_bytes_len": self.pending_bytes_len,
        }
