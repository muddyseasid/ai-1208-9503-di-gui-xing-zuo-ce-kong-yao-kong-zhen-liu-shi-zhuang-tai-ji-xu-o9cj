from __future__ import annotations

import re

from leo_telecmd_fsm.directive_tokenizer.contracts import (
    DirectiveToken,
    TokenKind,
    TokenizerConfig,
    TokenizerStats,
)
from leo_telecmd_fsm.wire_text_decoder.contracts import DecodedChunk

_STRICT_NUM_RE = re.compile(
    r"^-?(?:0|[1-9](?:_?[0-9])*)(?:\.[0-9](?:_?[0-9])*)?(?:[eE][+-]?[0-9](?:_?[0-9])*)?$"
)
_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")
_ESCAPE_MAP = {
    '"': '"',
    "\\": "\\",
    "/": "/",
    "b": "\b",
    "f": "\f",
    "n": "\n",
    "r": "\r",
    "t": "\t",
}
_SINGLE_CHAR_TOKENS = {
    "[": TokenKind.LBRACKET,
    "]": TokenKind.RBRACKET,
    "{": TokenKind.LBRACE,
    "}": TokenKind.RBRACE,
    ":": TokenKind.COLON,
    ",": TokenKind.COMMA,
    "=": TokenKind.EQUALS,
}

_ST_IDLE = 0
_ST_DIRECTIVE = 1
_ST_COMMENT = 2
_ST_SLASH = 3
_ST_STRING = 4
_ST_STRING_ESC = 5
_ST_STRING_UNI = 6
_ST_WORD = 7
_ST_OVERFLOW_WORD = 8
_ST_OVERFLOW_STRING = 9
_ST_MARKER = 10
_ST_OVERFLOW_MARKER = 11

_SYNC_MARKER = "@CMD["

# Cache UTF-8 byte widths per code point so token bookkeeping never has to
# re-encode characters just to compute split-independent byte offsets.
_CHAR_WIDTH_CACHE: dict[str, int] = {}


def _char_width(ch: str) -> int:
    width = _CHAR_WIDTH_CACHE.get(ch)
    if width is None:
        width = len(ch.encode("utf-8"))
        _CHAR_WIDTH_CACHE[ch] = width
    return width


def _is_word_start(ch: str) -> bool:
    return ch.isalnum() or ch in ("_", "-")


def _is_word_cont(ch: str) -> bool:
    return ch.isalnum() or ch in ("_", ".", "-", "+")


class DirectiveTokenizer:
    def __init__(self, config: TokenizerConfig | None = None) -> None:
        self._cfg = config or TokenizerConfig()
        self._state = _ST_IDLE
        self._pos = 0
        self._byte_pos = 0
        self._tok_start = 0
        self._tok_byte_start = 0
        self._tok_byte_end = 0
        self._raw_buf: list[str] = []
        self._val_buf: list[str] = []
        self._uni_hex: list[str] = []
        self._string_err: str | None = None
        self._pending_high_surrogate: int | None = None
        self._tokens_emitted = 0
        self._comments_skipped = 0
        self._lex_errors = 0
        self._brace_depth = 0
        self._max_brace_depth = 0
        self._bracket_depth = 0
        self._max_bracket_depth = 0
        self._overflow_esc = False
        # Incremental recovery: a @CMD[ sync header may be split across chunks.
        self._marker_match: list[str] = []
        self._marker_byte_start = 0
        self._marker_char_start = 0
        self._resync_events = 0

    def stats(self) -> TokenizerStats:
        return TokenizerStats(
            chars_processed=self._pos,
            tokens_emitted=self._tokens_emitted,
            comments_skipped=self._comments_skipped,
            lex_errors=self._lex_errors,
            max_brace_depth_seen=self._max_brace_depth,
            max_bracket_depth_seen=self._max_bracket_depth,
        )

    @property
    def resync_events(self) -> int:
        return self._resync_events

    def feed_decoded(self, chunk: DecodedChunk) -> list[DirectiveToken]:
        return self.feed_text(chunk.text, byte_starts=chunk.char_byte_starts)

    def feed_text(self, text: str, byte_starts: tuple[int, ...] | list[int] | None = None) -> list[DirectiveToken]:
        out: list[DirectiveToken] = []
        i = 0
        n = len(text)
        n_starts = len(byte_starts) if byte_starts is not None else 0
        while i < n:
            ch = text[i]
            byte_at = byte_starts[i] if n_starts and i < n_starts else self._byte_pos
            reprocess = self._step_char(ch, byte_at, out)
            if not reprocess:
                self._pos += 1
                if n_starts and i + 1 < n_starts:
                    self._byte_pos = byte_starts[i + 1]
                else:
                    self._byte_pos = byte_at + _char_width(ch)
                i += 1
        return out

    def finish(self) -> list[DirectiveToken]:
        out: list[DirectiveToken] = []
        if self._state == _ST_DIRECTIVE:
            self._flush_directive(out)
        elif self._state == _ST_COMMENT:
            self._comments_skipped += 1
            self._state = _ST_IDLE
        elif self._state == _ST_SLASH:
            self._emit(out, TokenKind.ERROR, "UNEXPECTED_CHAR", "/", self._tok_start, self._pos,
                       self._tok_byte_start, self._byte_pos)
            self._state = _ST_IDLE
        elif self._state in (
            _ST_STRING, _ST_STRING_ESC, _ST_STRING_UNI,
            _ST_OVERFLOW_STRING, _ST_MARKER, _ST_OVERFLOW_MARKER,
        ):
            if self._state in (_ST_MARKER, _ST_OVERFLOW_MARKER) and self._marker_match:
                # A dangling partial marker at EOF is ordinary string content.
                matched = "".join(self._marker_match)
                self._marker_match = []
                self._raw_buf.append(matched)
                self._val_buf.append(matched)
                self._state = _ST_STRING
            if self._state == _ST_OVERFLOW_MARKER:
                # Overflow strings keep no buffered content; nothing to emit.
                self._state = _ST_IDLE
            else:
                raw = "".join(self._raw_buf)
                byte_end = self._byte_pos
                self._reset_string_buffers()
                self._emit(out, TokenKind.ERROR, "UNTERMINATED_STRING", raw, self._tok_start, self._pos,
                           self._tok_byte_start, byte_end)
                self._state = _ST_IDLE
        elif self._state == _ST_WORD:
            self._flush_word(out)
        elif self._state == _ST_OVERFLOW_WORD:
            self._state = _ST_IDLE
        self._marker_match = []
        self._emit(out, TokenKind.EOF, "", "", self._pos, self._pos, self._byte_pos, self._byte_pos)
        return out

    def _emit(
        self,
        out: list[DirectiveToken],
        kind: TokenKind,
        value: str,
        raw_lexeme: str,
        start: int,
        end: int,
        byte_start: int | None = None,
        byte_end: int | None = None,
    ) -> None:
        if byte_start is None:
            byte_start = self._tok_byte_start
        if byte_end is None:
            byte_end = self._tok_byte_end if self._tok_byte_end >= byte_start else self._byte_pos
        tok = DirectiveToken(kind=kind, value=value, raw_lexeme=raw_lexeme, char_start=start, char_end=end,
                             byte_start=byte_start, byte_end=byte_end)
        out.append(tok)
        self._tokens_emitted += 1
        if kind == TokenKind.ERROR:
            self._lex_errors += 1
        elif kind == TokenKind.LBRACE:
            self._brace_depth += 1
            if self._brace_depth > self._max_brace_depth:
                self._max_brace_depth = self._brace_depth
        elif kind == TokenKind.RBRACE:
            self._brace_depth = max(0, self._brace_depth - 1)
        elif kind in (TokenKind.LBRACKET, TokenKind.CMD_OPEN):
            self._bracket_depth += 1
            if self._bracket_depth > self._max_bracket_depth:
                self._max_bracket_depth = self._bracket_depth
        elif kind == TokenKind.RBRACKET:
            self._bracket_depth = max(0, self._bracket_depth - 1)

    def _reset_string_buffers(self) -> None:
        self._raw_buf.clear()
        self._val_buf.clear()
        self._uni_hex.clear()
        self._string_err = None
        self._pending_high_surrogate = None
        self._overflow_esc = False

    def _flush_pending_surrogate(self) -> None:
        if self._pending_high_surrogate is not None:
            self._val_buf.append("�")
            self._pending_high_surrogate = None

    def _flush_directive(self, out: list[DirectiveToken]) -> None:
        raw = "".join(self._raw_buf)
        self._raw_buf.clear()
        self._state = _ST_IDLE
        self._tok_byte_end = self._byte_pos
        if raw == "@END":
            self._emit(out, TokenKind.END_MARKER, raw, raw, self._tok_start, self._pos)
        elif raw == "@CANCEL":
            self._emit(out, TokenKind.CANCEL_MARKER, raw, raw, self._tok_start, self._pos)
        else:
            self._emit(out, TokenKind.ERROR, "UNKNOWN_DIRECTIVE", raw, self._tok_start, self._pos)

    def _flush_word(self, out: list[DirectiveToken]) -> None:
        raw = "".join(self._raw_buf)
        self._raw_buf.clear()
        self._state = _ST_IDLE
        self._tok_byte_end = self._byte_pos
        if _STRICT_NUM_RE.match(raw):
            normalized = raw.replace("_", "")
            self._emit(out, TokenKind.NUMBER, normalized, raw, self._tok_start, self._pos)
        else:
            self._emit(out, TokenKind.IDENT, raw, raw, self._tok_start, self._pos)

    # -- Incremental sync-marker recovery ----------------------------------

    def _begin_marker(self, ch: str, byte_at: int) -> None:
        self._marker_match = [ch]
        self._marker_byte_start = byte_at
        self._marker_char_start = self._pos

    def _step_marker(self, ch: str, byte_at: int, out: list[DirectiveToken]) -> bool:
        """Process a char while tentatively matching the @CMD[ sync header.

        Returns True when the char was consumed by marker matching.
        """
        expect = _SYNC_MARKER[len(self._marker_match)]
        if ch == expect:
            self._marker_match.append(ch)
            if len(self._marker_match) == len(_SYNC_MARKER):
                self._abort_runaway_string(out, byte_at + 1)
                self._emit(
                    out, TokenKind.CMD_OPEN, _SYNC_MARKER, _SYNC_MARKER,
                    self._marker_char_start, self._pos + 1,
                    self._marker_byte_start, byte_at + 1,
                )
                self._marker_match = []
                self._state = _ST_IDLE
            return True
        # False prefix: the buffered marker chars were ordinary string content.
        self._flush_pending_surrogate()
        matched = "".join(self._marker_match)
        self._raw_buf.append(matched)
        self._val_buf.append(matched)
        self._marker_match = []
        self._state = _ST_STRING
        return False

    def _abort_runaway_string(self, out: list[DirectiveToken], byte_end: int) -> None:
        raw = "".join(self._raw_buf)
        self._reset_string_buffers()
        self._emit(
            out, TokenKind.ERROR, "UNTERMINATED_STRING", raw,
            self._tok_start, self._marker_char_start, self._tok_byte_start, self._marker_byte_start,
        )
        self._resync_events += 1

    # -- Main per-char state machine ---------------------------------------

    def _step_char(self, ch: str, byte_at: int, out: list[DirectiveToken]) -> bool:
        st = self._state
        if st == _ST_IDLE:
            if ch in (" ", "\t", "\r", "\n"):
                return False
            if ch == "#":
                self._state = _ST_COMMENT
                return False
            if ch == "/":
                self._tok_start = self._pos
                self._tok_byte_start = byte_at
                self._state = _ST_SLASH
                return False
            if ch == "@":
                self._tok_start = self._pos
                self._tok_byte_start = byte_at
                self._raw_buf = ["@"]
                self._state = _ST_DIRECTIVE
                return False
            if ch == '"':
                self._tok_start = self._pos
                self._tok_byte_start = byte_at
                self._reset_string_buffers()
                self._raw_buf.append('"')
                self._state = _ST_STRING
                return False
            single = _SINGLE_CHAR_TOKENS.get(ch)
            if single is not None:
                self._emit(out, single, ch, ch, self._pos, self._pos + 1, byte_at, byte_at + 1)
                return False
            if _is_word_start(ch):
                self._tok_start = self._pos
                self._tok_byte_start = byte_at
                self._raw_buf = [ch]
                self._state = _ST_WORD
                return False
            self._emit(out, TokenKind.ERROR, "UNEXPECTED_CHAR", ch, self._pos, self._pos + 1,
                       byte_at, byte_at + _char_width(ch))
            return False

        if st == _ST_COMMENT:
            if ch == "\n":
                self._comments_skipped += 1
                self._state = _ST_IDLE
            return False

        if st == _ST_SLASH:
            if ch == "/":
                self._state = _ST_COMMENT
                return False
            self._emit(out, TokenKind.ERROR, "UNEXPECTED_CHAR", "/", self._tok_start, self._pos,
                       self._tok_byte_start, byte_at)
            self._state = _ST_IDLE
            return True

        if st == _ST_DIRECTIVE:
            if ch == "[" and self._raw_buf == ["@", "C", "M", "D"]:
                self._raw_buf.append("[")
                raw = "".join(self._raw_buf)
                self._raw_buf.clear()
                self._state = _ST_IDLE
                self._emit(out, TokenKind.CMD_OPEN, raw, raw, self._tok_start, self._pos + 1,
                           self._tok_byte_start, byte_at + 1)
                return False
            if ch.isalnum() or ch == "_":
                if len(self._raw_buf) < 32:
                    self._raw_buf.append(ch)
                return False
            self._flush_directive(out)
            return True

        if st == _ST_WORD:
            if _is_word_cont(ch):
                if len(self._raw_buf) >= self._cfg.max_token_chars:
                    excerpt = "".join(self._raw_buf[:64])
                    self._raw_buf.clear()
                    self._tok_byte_end = byte_at
                    self._emit(out, TokenKind.ERROR, "TOKEN_TOO_LONG", excerpt, self._tok_start, self._pos)
                    self._state = _ST_OVERFLOW_WORD
                    return False
                self._raw_buf.append(ch)
                return False
            self._flush_word(out)
            return True

        if st == _ST_OVERFLOW_WORD:
            if _is_word_cont(ch):
                return False
            self._state = _ST_IDLE
            return True

        if st == _ST_MARKER:
            if self._step_marker(ch, byte_at, out):
                return False
            # Marker match just failed: _step_marker restored _ST_STRING; the
            # current char is reprocessed below as ordinary string content.
            st = _ST_STRING

        if st == _ST_STRING:
            if ch == "\\":
                self._raw_buf.append(ch)
                self._state = _ST_STRING_ESC
                return False
            if ch == '"':
                self._flush_pending_surrogate()
                self._raw_buf.append('"')
                raw = "".join(self._raw_buf)
                val = "".join(self._val_buf)
                err = self._string_err
                self._reset_string_buffers()
                self._state = _ST_IDLE
                self._tok_byte_end = byte_at + 1
                if err is not None:
                    self._emit(out, TokenKind.ERROR, err, raw, self._tok_start, self._pos + 1)
                else:
                    self._emit(out, TokenKind.STRING, val, raw, self._tok_start, self._pos + 1)
                return False
            if ch in ("\n", "\r"):
                raw = "".join(self._raw_buf)
                self._reset_string_buffers()
                self._state = _ST_IDLE
                self._tok_byte_end = byte_at
                self._emit(out, TokenKind.ERROR, "UNTERMINATED_STRING", raw, self._tok_start, self._pos)
                return True
            if len(self._raw_buf) >= self._cfg.max_token_chars:
                excerpt = "".join(self._raw_buf[:64])
                self._reset_string_buffers()
                self._tok_byte_end = byte_at
                self._emit(out, TokenKind.ERROR, "TOKEN_TOO_LONG", excerpt, self._tok_start, self._pos)
                self._state = _ST_OVERFLOW_STRING
                return False
            if ch == "@":
                # Tentatively recognize an embedded @CMD[ sync header so a lost
                # quote cannot swallow the following legal frame.
                self._begin_marker(ch, byte_at)
                self._state = _ST_MARKER
                return False
            self._flush_pending_surrogate()
            self._raw_buf.append(ch)
            self._val_buf.append(ch)
            return False

        if st == _ST_STRING_ESC:
            if ch in ("\n", "\r"):
                raw = "".join(self._raw_buf)
                self._reset_string_buffers()
                self._state = _ST_IDLE
                self._emit(out, TokenKind.ERROR, "UNTERMINATED_STRING", raw, self._tok_start, self._pos)
                return True
            self._raw_buf.append(ch)
            if ch == "u":
                self._uni_hex.clear()
                self._state = _ST_STRING_UNI
                return False
            self._flush_pending_surrogate()
            mapped = _ESCAPE_MAP.get(ch)
            if mapped is None:
                self._string_err = self._string_err or "INVALID_ESCAPE"
                self._val_buf.append(ch)
            else:
                self._val_buf.append(mapped)
            self._state = _ST_STRING
            return False

        if st == _ST_STRING_UNI:
            if ch in _HEX_DIGITS:
                self._raw_buf.append(ch)
                self._uni_hex.append(ch)
                if len(self._uni_hex) == 4:
                    code = int("".join(self._uni_hex), 16)
                    self._uni_hex.clear()
                    if 0xD800 <= code <= 0xDBFF:
                        self._flush_pending_surrogate()
                        self._pending_high_surrogate = code
                    elif 0xDC00 <= code <= 0xDFFF:
                        if self._pending_high_surrogate is not None:
                            hi = self._pending_high_surrogate
                            self._pending_high_surrogate = None
                            combined = 0x10000 + ((hi - 0xD800) << 10) + (code - 0xDC00)
                            self._val_buf.append(chr(combined))
                        else:
                            self._val_buf.append("�")
                    else:
                        self._flush_pending_surrogate()
                        self._val_buf.append(chr(code))
                    self._state = _ST_STRING
                return False
            self._flush_pending_surrogate()
            self._uni_hex.clear()
            self._string_err = self._string_err or "INVALID_UNICODE_ESCAPE"
            self._state = _ST_STRING
            return True

        if st == _ST_OVERFLOW_MARKER:
            if self._step_overflow_marker(ch, byte_at, out):
                return False
            st = _ST_OVERFLOW_STRING

        if st == _ST_OVERFLOW_STRING:
            if self._overflow_esc:
                self._overflow_esc = False
                return False
            if ch == "\\":
                self._overflow_esc = True
                return False
            if ch == "@":
                # Even inside an over-long runaway string, an embedded sync
                # header must be able to restart the enqueue path.
                self._begin_marker(ch, byte_at)
                self._state = _ST_OVERFLOW_MARKER
                return False
            if ch in ('"', "\n", "\r"):
                self._state = _ST_IDLE
            return False

        return False

    def _step_overflow_marker(self, ch: str, byte_at: int, out: list[DirectiveToken]) -> bool:
        expect = _SYNC_MARKER[len(self._marker_match)]
        if ch == expect:
            self._marker_match.append(ch)
            if len(self._marker_match) == len(_SYNC_MARKER):
                self._marker_match = []
                self._emit(
                    out, TokenKind.CMD_OPEN, _SYNC_MARKER, _SYNC_MARKER,
                    self._marker_char_start, self._pos + 1,
                    self._marker_byte_start, byte_at + 1,
                )
                self._resync_events += 1
                self._state = _ST_IDLE
            return True
        # False prefix: resume ordinary overflow skipping.
        self._marker_match = []
        self._state = _ST_OVERFLOW_STRING
        return False
