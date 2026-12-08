from __future__ import annotations

import unicodedata

from leo_telecmd_fsm.wire_text_decoder.contracts import (
    ByteSpanAnomaly,
    DecodedChunk,
    DecoderStats,
)

_UTF8_BOM = b"\xef\xbb\xbf"
_REPLACEMENT = "\ufffd"


class IncrementalWireDecoder:
    def __init__(self, strip_bom: bool = True) -> None:
        self._strip_bom = strip_bom
        self._bom_decided = not strip_bom
        self._bom_buf = bytearray()
        self._pending = bytearray()
        self._pending_start_byte = 0
        self._expected_len = 0
        self._second_lo = 0x80
        self._second_hi = 0xBF
        self._byte_offset = 0
        self._char_offset = 0
        self._bom_stripped = False
        self._invalid_replacements = 0
        self._truncated_eof = 0
        self._combining_marks = 0
        self._multibyte_chars = 0

    def stats(self) -> DecoderStats:
        return DecoderStats(
            bytes_consumed=self._byte_offset,
            chars_emitted=self._char_offset,
            bom_stripped=self._bom_stripped,
            invalid_byte_replacements=self._invalid_replacements,
            truncated_utf8_at_eof=self._truncated_eof,
            combining_marks_seen=self._combining_marks,
            multibyte_chars_seen=self._multibyte_chars,
            pending_bytes_len=len(self._pending) + len(self._bom_buf),
        )

    def feed(self, data: bytes) -> DecodedChunk:
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("wire decoder expects bytes-like input")
        raw = bytes(data)
        char_start = self._char_offset
        byte_start = self._byte_offset
        out_parts: list[str] = []
        byte_starts: list[int] = []
        anomalies: list[ByteSpanAnomaly] = []
        combining_before = self._combining_marks

        idx = 0
        total = len(raw)

        if not self._bom_decided:
            while idx < total and not self._bom_decided:
                b = raw[idx]
                idx += 1
                self._bom_buf.append(b)
                if _UTF8_BOM.startswith(bytes(self._bom_buf)):
                    if len(self._bom_buf) == 3:
                        self._bom_decided = True
                        self._bom_stripped = True
                        anomalies.append(
                            ByteSpanAnomaly(
                                kind="BOM_STRIPPED",
                                byte_offset=0,
                                char_offset=0,
                                raw_hex=_UTF8_BOM.hex(),
                                detail="stripped leading UTF-8 BOM",
                            )
                        )
                        self._byte_offset += 3
                        self._bom_buf.clear()
                else:
                    self._bom_decided = True
                    buffered = bytes(self._bom_buf)
                    self._bom_buf.clear()
                    self._decode_bytes(buffered, out_parts, anomalies, byte_starts)

        if idx < total and self._bom_decided:
            self._decode_bytes(raw[idx:], out_parts, anomalies, byte_starts)

        text = "".join(out_parts)
        return DecodedChunk(
            text=text,
            char_start=char_start,
            char_end=self._char_offset,
            byte_start=byte_start,
            byte_end=self._byte_offset,
            anomalies=tuple(anomalies),
            combining_marks_in_chunk=self._combining_marks - combining_before,
            char_byte_starts=tuple(byte_starts),
        )

    def finish(self) -> DecodedChunk:
        char_start = self._char_offset
        byte_start = self._byte_offset
        out_parts: list[str] = []
        byte_starts: list[int] = []
        anomalies: list[ByteSpanAnomaly] = []
        combining_before = self._combining_marks

        if not self._bom_decided:
            self._bom_decided = True
            if self._bom_buf:
                buffered = bytes(self._bom_buf)
                self._bom_buf.clear()
                self._decode_bytes(buffered, out_parts, anomalies, byte_starts)

        if self._pending:
            bad = bytes(self._pending)
            start_off = self._pending_start_byte
            self._pending.clear()
            self._expected_len = 0
            self._invalid_replacements += 1
            self._truncated_eof += 1
            anomalies.append(
                ByteSpanAnomaly(
                    kind="TRUNCATED_UTF8_EOF",
                    byte_offset=start_off,
                    char_offset=self._char_offset,
                    raw_hex=bad.hex(),
                    detail=f"incomplete {len(bad)}-byte UTF-8 sequence at EOF",
                )
            )
            out_parts.append(_REPLACEMENT)
            byte_starts.append(start_off)
            self._char_offset += 1

        return DecodedChunk(
            text="".join(out_parts),
            char_start=char_start,
            char_end=self._char_offset,
            byte_start=byte_start,
            byte_end=self._byte_offset,
            anomalies=tuple(anomalies),
            combining_marks_in_chunk=self._combining_marks - combining_before,
            char_byte_starts=tuple(byte_starts),
        )

    def _decode_bytes(
        self,
        chunk: bytes,
        out_parts: list[str],
        anomalies: list[ByteSpanAnomaly],
        byte_starts: list[int],
    ) -> None:
        i = 0
        n = len(chunk)
        while i < n:
            if not self._pending and chunk[i] < 0x80:
                j = i + 1
                while j < n and chunk[j] < 0x80:
                    j += 1
                run_start = self._byte_offset
                ascii_run = chunk[i:j].decode("ascii")
                out_parts.append(ascii_run)
                run_len = j - i
                byte_starts.extend(range(run_start, run_start + run_len))
                self._byte_offset += run_len
                self._char_offset += run_len
                i = j
                continue

            b = chunk[i]
            if not self._pending:
                if b < 0x80:
                    out_parts.append(chr(b))
                    byte_starts.append(self._byte_offset)
                    self._byte_offset += 1
                    self._char_offset += 1
                    i += 1
                elif 0xC2 <= b <= 0xDF:
                    self._start_multibyte(b, 2, 0x80, 0xBF)
                    i += 1
                elif b == 0xE0:
                    self._start_multibyte(b, 3, 0xA0, 0xBF)
                    i += 1
                elif (0xE1 <= b <= 0xEC) or (0xEE <= b <= 0xEF):
                    self._start_multibyte(b, 3, 0x80, 0xBF)
                    i += 1
                elif b == 0xED:
                    self._start_multibyte(b, 3, 0x80, 0x9F)
                    i += 1
                elif b == 0xF0:
                    self._start_multibyte(b, 4, 0x90, 0xBF)
                    i += 1
                elif 0xF1 <= b <= 0xF3:
                    self._start_multibyte(b, 4, 0x80, 0xBF)
                    i += 1
                elif b == 0xF4:
                    self._start_multibyte(b, 4, 0x80, 0x8F)
                    i += 1
                else:
                    kind = "OVERLONG_UTF8" if b in (0xC0, 0xC1) else "INVALID_UTF8_BYTE"
                    self._emit_replacement(bytes((b,)), self._byte_offset, kind, out_parts, anomalies, byte_starts)
                    self._byte_offset += 1
                    i += 1
            else:
                lo = self._second_lo if len(self._pending) == 1 else 0x80
                hi = self._second_hi if len(self._pending) == 1 else 0xBF
                if lo <= b <= hi:
                    self._pending.append(b)
                    self._byte_offset += 1
                    i += 1
                    if len(self._pending) == self._expected_len:
                        ch = bytes(self._pending).decode("utf-8")
                        start_off = self._pending_start_byte
                        self._pending.clear()
                        self._expected_len = 0
                        out_parts.append(ch)
                        byte_starts.append(start_off)
                        self._char_offset += 1
                        self._multibyte_chars += 1
                        if unicodedata.combining(ch) != 0:
                            self._combining_marks += 1
                else:
                    bad_prefix = bytes(self._pending)
                    start_off = self._pending_start_byte
                    self._pending.clear()
                    self._expected_len = 0
                    kind = "SURROGATE_UTF8" if bad_prefix[0] == 0xED and b >= 0xA0 else "INVALID_UTF8_BYTE"
                    self._emit_replacement(bad_prefix, start_off, kind, out_parts, anomalies, byte_starts)

    def _start_multibyte(self, lead: int, expected: int, second_lo: int, second_hi: int) -> None:
        self._pending_start_byte = self._byte_offset
        self._pending.append(lead)
        self._expected_len = expected
        self._second_lo = second_lo
        self._second_hi = second_hi
        self._byte_offset += 1

    def _emit_replacement(
        self,
        raw_bytes: bytes,
        byte_offset: int,
        kind: str,
        out_parts: list[str],
        anomalies: list[ByteSpanAnomaly],
        byte_starts: list[int],
    ) -> None:
        self._invalid_replacements += 1
        anomalies.append(
            ByteSpanAnomaly(
                kind=kind,
                byte_offset=byte_offset,
                char_offset=self._char_offset,
                raw_hex=raw_bytes.hex(),
                detail=f"replaced invalid byte sequence 0x{raw_bytes.hex()} with U+FFFD",
            )
        )
        out_parts.append(_REPLACEMENT)
        byte_starts.append(byte_offset)
        self._char_offset += 1
