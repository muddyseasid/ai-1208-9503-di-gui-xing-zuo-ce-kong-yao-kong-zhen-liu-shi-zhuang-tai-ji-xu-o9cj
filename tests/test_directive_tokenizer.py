from __future__ import annotations

import random
import unittest

from leo_telecmd_fsm.directive_tokenizer import (
    DirectiveTokenizer,
    TokenKind,
    TokenizerConfig,
)


class TestDirectiveTokenizer(unittest.TestCase):
    def _tokenize_split(self, text: str, sizes: list[int], max_chars: int = 16384) -> list[tuple]:
        tok = DirectiveTokenizer(TokenizerConfig(max_token_chars=max_chars))
        tokens = []
        idx = 0
        s_idx = 0
        while idx < len(text):
            step = sizes[s_idx % len(sizes)]
            s_idx += 1
            tokens.extend(tok.feed_text(text[idx : idx + step]))
            idx += step
        tokens.extend(tok.finish())
        return [(t.kind, t.value, t.raw_lexeme, t.char_start, t.char_end) for t in tokens]

    def test_spans_match_exact_source_substrings_with_cjk_emoji_and_combining(self) -> None:
        src = (
            "# 卫星遥测注释🛰️\n"
            "@CMD[seq=101,sat=LEO-07,ver=ephem-2026.12-r1] "
            "{\"op\":\"TELEM_PING\",\"label\":\"姿态e\u0301🚀\",\"gain\":1_024.5e-2} @END\n"
        )
        tok = DirectiveTokenizer()
        tokens = tok.feed_text(src) + tok.finish()
        for token in tokens:
            if token.kind != TokenKind.EOF:
                self.assertEqual(src[token.char_start : token.char_end], token.raw_lexeme)
        num_tokens = [t for t in tokens if t.kind == TokenKind.NUMBER]
        self.assertEqual([t.value for t in num_tokens], ["101", "1024.5e-2"])
        self.assertEqual(tok.stats().comments_skipped, 1)

    def test_single_char_random_and_whole_tokenization_identical(self) -> None:
        src = (
            "// slash comment\n"
            "@CMD[seq=12,sat=LEO-9,crc=0a1b2c3d] "
            "{\"op\":\"ORBIT_BURN\",\"note\":\"line1\\n\\\"quoted\\\" \\uD83D\\uDE80 \\u4e2d\","
            "\"vec\":[-3.25,0,42_000,true,false,null]} @END\n"
            "@CANCEL"
        )
        whole = self._tokenize_split(src, [len(src)])
        by_one = self._tokenize_split(src, [1])
        rng = random.Random(101)
        by_rand = self._tokenize_split(src, [rng.randint(1, 7) for _ in range(40)])

        self.assertEqual(whole, by_one)
        self.assertEqual(whole, by_rand)
        strings = [item[1] for item in whole if item[0] == TokenKind.STRING]
        self.assertIn('line1\n"quoted" 🚀 中', strings)
        self.assertEqual(whole[-2][0], TokenKind.CANCEL_MARKER)

    def test_directive_markers_split_character_by_character(self) -> None:
        src = "@CMD[seq=1,sat=S1]{}@END@CANCEL"
        whole = self._tokenize_split(src, [len(src)])
        by_one = self._tokenize_split(src, [1])
        self.assertEqual(whole, by_one)
        kinds = [item[0] for item in by_one]
        self.assertEqual(
            kinds,
            [
                TokenKind.CMD_OPEN,
                TokenKind.IDENT,
                TokenKind.EQUALS,
                TokenKind.NUMBER,
                TokenKind.COMMA,
                TokenKind.IDENT,
                TokenKind.EQUALS,
                TokenKind.IDENT,
                TokenKind.RBRACKET,
                TokenKind.LBRACE,
                TokenKind.RBRACE,
                TokenKind.END_MARKER,
                TokenKind.CANCEL_MARKER,
                TokenKind.EOF,
            ],
        )

    def test_unterminated_string_at_newline_and_eof_produces_error(self) -> None:
        src = '"unclosed line\n@END\n"unclosed eof'
        whole = self._tokenize_split(src, [len(src)])
        by_one = self._tokenize_split(src, [1])
        self.assertEqual(whole, by_one)
        errs = [item for item in whole if item[0] == TokenKind.ERROR]
        self.assertEqual([e[1] for e in errs], ["UNTERMINATED_STRING", "UNTERMINATED_STRING"])
        self.assertIn(TokenKind.END_MARKER, [item[0] for item in whole])

    def test_invalid_escapes_unknown_directives_and_lone_slash(self) -> None:
        src = "@BOGUS / \"bad\\q\" \"bad\\u12Z4\" @END"
        whole = self._tokenize_split(src, [len(src)])
        by_one = self._tokenize_split(src, [1])
        self.assertEqual(whole, by_one)
        err_values = [item[1] for item in whole if item[0] == TokenKind.ERROR]
        self.assertEqual(
            err_values,
            ["UNKNOWN_DIRECTIVE", "UNEXPECTED_CHAR", "INVALID_ESCAPE", "INVALID_UNICODE_ESCAPE"],
        )
        self.assertEqual(whole[-2][0], TokenKind.END_MARKER)

    def test_bounded_token_length_rejects_oversized_string_and_recovers(self) -> None:
        src = '"aaaaaaaaaaaaaaaaaaaaaaaa" @END'
        whole = self._tokenize_split(src, [len(src)], max_chars=8)
        by_one = self._tokenize_split(src, [1], max_chars=8)
        self.assertEqual(whole, by_one)
        self.assertEqual(whole[0][0], TokenKind.ERROR)
        self.assertEqual(whole[0][1], "TOKEN_TOO_LONG")
        self.assertEqual(whole[1][0], TokenKind.END_MARKER)


if __name__ == "__main__":
    unittest.main()
