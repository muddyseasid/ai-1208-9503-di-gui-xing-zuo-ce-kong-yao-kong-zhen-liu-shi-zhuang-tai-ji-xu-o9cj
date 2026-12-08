from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from leo_telecmd_fsm.directive_tokenizer.contracts import DirectiveToken, TokenKind
from leo_telecmd_fsm.orbit_cmd_machine.contracts import (
    EarlyTelemetryEvent,
    FrameHeader,
    FrameSealedEvent,
    MachineConfig,
    MachineEvent,
    MachineState,
    ProtocolFaultEvent,
    SealedTelecommandFrame,
    canonical_payload_json,
    compute_payload_crc32,
)

_HDR_KEY_OR_END, _HDR_EQ, _HDR_VAL, _HDR_COMMA_OR_END = 0, 1, 2, 3
_OBJ_KEY_OR_END, _OBJ_COLON, _OBJ_VAL, _OBJ_COMMA_OR_END = 0, 1, 2, 3
_ARR_VAL_OR_END, _ARR_COMMA_OR_END = 0, 1


@dataclass
class _ContainerFrame:
    kind: str
    data: Any
    expect: int
    current_key: str | None = None


def _parse_scalar_token(tok: DirectiveToken) -> tuple[bool, Any]:
    if tok.kind == TokenKind.STRING:
        return True, tok.value
    if tok.kind == TokenKind.NUMBER:
        return True, (float(tok.value) if any(c in tok.value for c in ".eE") else int(tok.value))
    if tok.kind == TokenKind.IDENT and tok.value in ("true", "false", "null"):
        return True, {"true": True, "false": False, "null": None}[tok.value]
    return False, None


class OrbitCommandMachine:
    def __init__(self, config: MachineConfig | None = None, default_sat_id: str | None = None) -> None:
        self._cfg = config or MachineConfig()
        self._read_only = frozenset(self._cfg.read_only_opcodes)
        self._default_sat_id = default_sat_id
        self._state = MachineState.WARMUP
        self._in_header = False
        self._hdr_expect = _HDR_KEY_OR_END
        self._hdr_key: str | None = None
        self._hdr_attrs: dict[str, str] = {}
        self._parsed_header: FrameHeader | None = None
        self._frame_start = 0
        self._frame_byte_start = 0
        self._payload_start = 0
        self._payload_end = 0
        self._payload_byte_start = 0
        self._payload_byte_end = 0
        self._stack: list[_ContainerFrame] = []
        self._completed_payload: dict[str, Any] | None = None
        self._early_emitted = False
        self._excerpt_parts: list[str] = []
        self._sealed_count = 0
        self._fault_count = 0

    @property
    def state(self) -> MachineState:
        return self._state

    @property
    def sealed_count(self) -> int:
        return self._sealed_count

    @property
    def fault_count(self) -> int:
        return self._fault_count

    def has_uncommitted_partial(self) -> bool:
        return self._state in (MachineState.UPLINK_PARSE, MachineState.VERIFY_WAIT)

    def cancel(self, char_offset: int = 0, reason: str = "operator_cancel", byte_offset: int = -1) -> list[MachineEvent]:
        events: list[MachineEvent] = []
        if self._state in (MachineState.UPLINK_PARSE, MachineState.VERIFY_WAIT):
            end_byte = byte_offset if byte_offset >= 0 else self._frame_byte_start
            events.append(self._make_fault(
                "PASS_CANCELLED_PARTIAL", f"pass cancelled ({reason}) in {self._state.value}",
                self._frame_start, max(char_offset, self._frame_start),
                byte_start=self._frame_byte_start, byte_end=max(end_byte, self._frame_byte_start),
            ))
            self._clear_frame_state()
        self._state = MachineState.CANCELLED
        return events

    def feed_tokens(self, tokens: list[DirectiveToken]) -> list[MachineEvent]:
        events: list[MachineEvent] = []
        for tok in tokens:
            self._step_token(tok, events)
        return events

    def _clear_frame_state(self) -> None:
        self._in_header = False
        self._hdr_expect = _HDR_KEY_OR_END
        self._hdr_key = None
        self._hdr_attrs.clear()
        self._parsed_header = None
        self._stack.clear()
        self._completed_payload = None
        self._early_emitted = False
        self._excerpt_parts.clear()
        self._payload_start = self._payload_end = 0
        self._payload_byte_start = self._payload_byte_end = 0
        self._frame_byte_start = 0

    def _current_sat_and_seq(self) -> tuple[str | None, int | None]:
        if self._parsed_header is not None:
            return self._parsed_header.sat_id, self._parsed_header.seq
        sat = self._hdr_attrs.get("sat") or self._default_sat_id
        raw_seq = self._hdr_attrs.get("seq")
        try:
            seq_opt = int(raw_seq) if raw_seq is not None else None
        except ValueError:
            seq_opt = None
        return sat, seq_opt

    def _make_fault(
        self,
        reason_code: str,
        detail: str,
        start: int,
        end: int,
        fallback_raw: str = "",
        byte_start: int = -1,
        byte_end: int = -1,
    ) -> ProtocolFaultEvent:
        self._fault_count += 1
        sat, seq_opt = self._current_sat_and_seq()
        excerpt = " ".join(self._excerpt_parts) if self._excerpt_parts else fallback_raw
        if byte_start < 0:
            byte_start = self._frame_byte_start
        if byte_end < 0:
            byte_end = byte_start
        return ProtocolFaultEvent(reason_code, detail, sat, seq_opt, start, end, excerpt[:240], byte_start, byte_end)

    def _start_new_frame(self, tok: DirectiveToken) -> None:
        self._clear_frame_state()
        self._state = MachineState.UPLINK_PARSE
        self._in_header = True
        self._frame_start = tok.char_start
        self._frame_byte_start = tok.byte_start if tok.byte_start >= 0 else tok.char_start
        self._excerpt_parts.append(tok.raw_lexeme)

    def _fail_and_resync(self, events: list[MachineEvent], code: str, detail: str, tok: DirectiveToken, restart_on_open: bool = False) -> None:
        events.append(self._make_fault(
            code, detail, self._frame_start, tok.char_end, tok.raw_lexeme,
            byte_start=self._frame_byte_start, byte_end=tok.byte_end if tok.byte_end >= 0 else tok.char_end,
        ))
        self._clear_frame_state()
        if restart_on_open and tok.kind == TokenKind.CMD_OPEN:
            self._start_new_frame(tok)
        else:
            self._state = MachineState.RESYNC_SEEK

    def _step_token(self, tok: DirectiveToken, events: list[MachineEvent]) -> None:
        if tok.kind == TokenKind.EOF:
            if self._state in (MachineState.UPLINK_PARSE, MachineState.VERIFY_WAIT):
                events.append(self._make_fault(
                    "TRUNCATED_EOF", f"unexpected EOF in state {self._state.value}",
                    self._frame_start, tok.char_end,
                    byte_start=self._frame_byte_start,
                    byte_end=tok.byte_end if tok.byte_end >= 0 else tok.char_end,
                ))
                self._clear_frame_state()
                self._state = MachineState.WARMUP
            elif self._state == MachineState.RESYNC_SEEK:
                self._state = MachineState.WARMUP
            return

        if self._state == MachineState.CANCELLED:
            events.append(self._make_fault(
                "SESSION_CANCELLED", f"token {tok.kind.value} after cancellation",
                tok.char_start, tok.char_end, tok.raw_lexeme,
                byte_start=tok.byte_start if tok.byte_start >= 0 else tok.char_start,
                byte_end=tok.byte_end if tok.byte_end >= 0 else tok.char_end,
            ))
            return

        if tok.kind == TokenKind.CANCEL_MARKER:
            events.extend(self.cancel(char_offset=tok.char_end, reason="wire_cancel_marker", byte_offset=tok.byte_end))
            return

        if self._state == MachineState.RESYNC_SEEK:
            if tok.kind == TokenKind.CMD_OPEN:
                self._start_new_frame(tok)
            return

        if self._state == MachineState.WARMUP:
            if tok.kind == TokenKind.CMD_OPEN:
                self._start_new_frame(tok)
            else:
                events.append(self._make_fault(
                    "ILLEGAL_TRANSITION", f"unexpected {tok.kind.value} in WARMUP",
                    tok.char_start, tok.char_end, tok.raw_lexeme,
                    byte_start=tok.byte_start if tok.byte_start >= 0 else tok.char_start,
                    byte_end=tok.byte_end if tok.byte_end >= 0 else tok.char_end,
                ))
            return

        if self._state == MachineState.VERIFY_WAIT:
            if tok.kind == TokenKind.END_MARKER:
                hdr, payload = self._parsed_header, self._completed_payload
                assert hdr is not None and payload is not None
                canon, crc = canonical_payload_json(payload), compute_payload_crc32(payload)
                op = payload.get("op")
                frame = SealedTelecommandFrame(
                    hdr, payload, canon, crc, self._early_emitted, not (isinstance(op, str) and op in self._read_only),
                    self._frame_start, tok.char_end, self._payload_start, self._payload_end,
                    frame_byte_start=self._frame_byte_start,
                    frame_byte_end=tok.byte_end if tok.byte_end >= 0 else tok.char_end,
                    payload_byte_start=self._payload_byte_start,
                    payload_byte_end=self._payload_byte_end,
                )
                self._sealed_count += 1
                self._clear_frame_state()
                self._state = MachineState.WARMUP
                events.append(FrameSealedEvent(frame=frame))
                return
            self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected @END in VERIFY_WAIT, got {tok.kind.value}", tok, restart_on_open=True)
            return

        if tok.kind == TokenKind.CMD_OPEN:
            self._fail_and_resync(events, "ILLEGAL_TRANSITION", "nested @CMD[ before closing active frame", tok, restart_on_open=True)
            return
        if tok.kind == TokenKind.ERROR:
            self._fail_and_resync(events, "MALFORMED_TOKEN", f"lexer error inside frame: {tok.value}", tok)
            return
        if len(self._excerpt_parts) < 32:
            self._excerpt_parts.append(tok.raw_lexeme)
        if self._in_header:
            self._step_header(tok, events)
        else:
            self._step_payload(tok, events)

    def _step_header(self, tok: DirectiveToken, events: list[MachineEvent]) -> None:
        if self._hdr_expect == _HDR_KEY_OR_END:
            if tok.kind == TokenKind.RBRACKET and not self._hdr_attrs:
                self._finalize_header(tok, events)
            elif tok.kind == TokenKind.IDENT:
                if len(self._hdr_attrs) >= self._cfg.max_header_attrs:
                    self._fail_and_resync(events, "HEADER_ATTR_LIMIT", "too many header attributes", tok)
                elif tok.value in self._hdr_attrs:
                    self._fail_and_resync(events, "DUPLICATE_HEADER_KEY", f"duplicate header key {tok.value}", tok)
                else:
                    self._hdr_key, self._hdr_expect = tok.value, _HDR_EQ
            else:
                self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected header key, got {tok.kind.value}", tok)
        elif self._hdr_expect == _HDR_EQ:
            if tok.kind == TokenKind.EQUALS:
                self._hdr_expect = _HDR_VAL
            else:
                self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected '=' after {self._hdr_key}", tok)
        elif self._hdr_expect == _HDR_VAL:
            if tok.kind in (TokenKind.IDENT, TokenKind.NUMBER, TokenKind.STRING):
                assert self._hdr_key is not None
                self._hdr_attrs[self._hdr_key] = tok.value
                self._hdr_key, self._hdr_expect = None, _HDR_COMMA_OR_END
            else:
                self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"invalid header value {tok.kind.value}", tok)
        elif self._hdr_expect == _HDR_COMMA_OR_END:
            if tok.kind == TokenKind.COMMA:
                self._hdr_expect = _HDR_KEY_OR_END
            elif tok.kind == TokenKind.RBRACKET:
                self._finalize_header(tok, events)
            else:
                self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected ',' or ']' in header, got {tok.kind.value}", tok)

    def _finalize_header(self, tok: DirectiveToken, events: list[MachineEvent]) -> None:
        raw_seq, sat_id = self._hdr_attrs.get("seq"), self._hdr_attrs.get("sat")
        if raw_seq is None or sat_id is None or not sat_id.strip():
            self._fail_and_resync(events, "MISSING_HEADER_FIELD", "header requires seq and sat", tok)
            return
        try:
            seq_num = int(raw_seq)
        except ValueError:
            self._fail_and_resync(events, "INVALID_SEQ_HEADER", f"non-integer seq {raw_seq!r}", tok)
            return
        if seq_num <= 0:
            self._fail_and_resync(events, "INVALID_SEQ_HEADER", f"seq must be positive, got {seq_num}", tok)
            return
        try:
            priority = int(self._hdr_attrs.get("priority", "5"))
        except ValueError:
            self._fail_and_resync(events, "INVALID_HEADER_FIELD", "invalid priority", tok)
            return
        known = {"seq", "sat", "ver", "crc", "idem", "priority"}
        extra = tuple(sorted((k, v) for k, v in self._hdr_attrs.items() if k not in known))
        crc_raw = self._hdr_attrs.get("crc")
        self._parsed_header = FrameHeader(
            seq_num, sat_id.strip(), self._hdr_attrs.get("ver"), crc_raw.lower() if crc_raw else None,
            self._hdr_attrs.get("idem"), priority, extra,
        )
        self._in_header = False

    def _step_payload(self, tok: DirectiveToken, events: list[MachineEvent]) -> None:
        if not self._stack:
            if tok.kind != TokenKind.LBRACE:
                self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected '{{', got {tok.kind.value}", tok)
                return
            self._payload_start = tok.char_start
            self._payload_byte_start = tok.byte_start if tok.byte_start >= 0 else tok.char_start
            self._stack.append(_ContainerFrame("obj", {}, _OBJ_KEY_OR_END))
            return

        top = self._stack[-1]
        if top.kind == "obj":
            if top.expect == _OBJ_KEY_OR_END:
                if tok.kind == TokenKind.RBRACE and not top.data:
                    self._close_container(tok)
                elif tok.kind == TokenKind.STRING:
                    top.current_key, top.expect = tok.value, _OBJ_COLON
                else:
                    self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected object key, got {tok.kind.value}", tok)
            elif top.expect == _OBJ_COLON:
                if tok.kind == TokenKind.COLON:
                    top.expect = _OBJ_VAL
                else:
                    self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected ':' after {top.current_key!r}", tok)
            elif top.expect == _OBJ_VAL:
                self._attach_value(top, tok, events)
            elif tok.kind == TokenKind.COMMA:
                top.expect = _OBJ_KEY_OR_END
            elif tok.kind == TokenKind.RBRACE:
                self._close_container(tok)
            else:
                self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected ',' or '}}', got {tok.kind.value}", tok)
        else:
            if top.expect == _ARR_VAL_OR_END:
                if tok.kind == TokenKind.RBRACKET and not top.data:
                    self._close_container(tok)
                else:
                    self._attach_value(top, tok, events)
            elif tok.kind == TokenKind.COMMA:
                top.expect = _ARR_VAL_OR_END
            elif tok.kind == TokenKind.RBRACKET:
                self._close_container(tok)
            else:
                self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"expected ',' or ']', got {tok.kind.value}", tok)

    def _attach_value(self, parent: _ContainerFrame, tok: DirectiveToken, events: list[MachineEvent]) -> None:
        if tok.kind in (TokenKind.LBRACE, TokenKind.LBRACKET):
            if len(self._stack) >= self._cfg.max_nesting_depth:
                self._fail_and_resync(events, "NESTING_LIMIT", f"nesting depth exceeded {self._cfg.max_nesting_depth}", tok)
                return
            is_obj = tok.kind == TokenKind.LBRACE
            child_data: Any = {} if is_obj else []
            if parent.kind == "obj":
                assert parent.current_key is not None
                parent.data[parent.current_key] = child_data
                parent.current_key, parent.expect = None, _OBJ_COMMA_OR_END
            else:
                parent.data.append(child_data)
                parent.expect = _ARR_COMMA_OR_END
            self._stack.append(_ContainerFrame("obj" if is_obj else "arr", child_data, _OBJ_KEY_OR_END if is_obj else _ARR_VAL_OR_END))
            return

        ok, scalar = _parse_scalar_token(tok)
        if not ok:
            self._fail_and_resync(events, "ILLEGAL_TRANSITION", f"unexpected value token {tok.kind.value}", tok)
            return
        if parent.kind == "obj":
            key = parent.current_key
            assert key is not None
            parent.data[key] = scalar
            parent.current_key, parent.expect = None, _OBJ_COMMA_OR_END
            if len(self._stack) == 1 and key == "op" and isinstance(scalar, str) and scalar in self._read_only and not self._early_emitted and self._parsed_header is not None:
                self._early_emitted = True
                events.append(EarlyTelemetryEvent(self._parsed_header.sat_id, self._parsed_header.seq, self._parsed_header.ephemeris_version, scalar, self._frame_start, tok.char_end))
        else:
            parent.data.append(scalar)
            parent.expect = _ARR_COMMA_OR_END

    def _close_container(self, tok: DirectiveToken) -> None:
        closed = self._stack.pop()
        if not self._stack:
            self._completed_payload = closed.data
            self._payload_end = tok.char_end
            self._payload_byte_end = tok.byte_end if tok.byte_end >= 0 else tok.char_end
            self._state = MachineState.VERIFY_WAIT
