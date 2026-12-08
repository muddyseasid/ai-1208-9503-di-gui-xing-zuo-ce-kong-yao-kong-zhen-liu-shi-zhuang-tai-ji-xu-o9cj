from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class TokenKind(str, Enum):
    CMD_OPEN = "CMD_OPEN"
    END_MARKER = "END_MARKER"
    CANCEL_MARKER = "CANCEL_MARKER"
    LBRACKET = "LBRACKET"
    RBRACKET = "RBRACKET"
    LBRACE = "LBRACE"
    RBRACE = "RBRACE"
    COLON = "COLON"
    COMMA = "COMMA"
    EQUALS = "EQUALS"
    STRING = "STRING"
    NUMBER = "NUMBER"
    IDENT = "IDENT"
    ERROR = "ERROR"
    EOF = "EOF"


@dataclass(frozen=True)
class TokenizerConfig:
    max_token_chars: int = 16384


@dataclass(frozen=True)
class DirectiveToken:
    kind: TokenKind
    value: str
    raw_lexeme: str
    char_start: int
    char_end: int
    byte_start: int = -1
    byte_end: int = -1

    @property
    def span(self) -> tuple[int, int]:
        return (self.char_start, self.char_end)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "value": self.value,
            "raw_lexeme": self.raw_lexeme,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
        }


@dataclass(frozen=True)
class TokenizerStats:
    chars_processed: int
    tokens_emitted: int
    comments_skipped: int
    lex_errors: int
    max_brace_depth_seen: int
    max_bracket_depth_seen: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "chars_processed": self.chars_processed,
            "tokens_emitted": self.tokens_emitted,
            "comments_skipped": self.comments_skipped,
            "lex_errors": self.lex_errors,
            "max_brace_depth_seen": self.max_brace_depth_seen,
            "max_bracket_depth_seen": self.max_bracket_depth_seen,
        }
