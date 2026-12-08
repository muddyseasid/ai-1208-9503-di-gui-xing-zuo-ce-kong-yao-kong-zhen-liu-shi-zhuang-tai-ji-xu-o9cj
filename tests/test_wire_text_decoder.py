from __future__ import annotations

import random
import unittest

from leo_telecmd_fsm.wire_text_decoder import IncrementalWireDecoder


class TestWireTextDecoder(unittest.TestCase):
    def _decode_by_chunks(self, raw: bytes, sizes: list[int]) -> tuple[str, list[tuple[str, int, int]], dict]:
        dec = IncrementalWireDecoder(strip_bom=True)
        parts: list[str] = []
        anomalies: list[tuple[str, int, int]] = []
        idx = 0
        s_idx = 0
        while idx < len(raw):
            step = sizes[s_idx % len(sizes)]
            s_idx += 1
            res = dec.feed(raw[idx : idx + step])
            parts.append(res.text)
            for an in res.anomalies:
                anomalies.append((an.kind, an.byte_offset, an.char_offset))
            idx += step
        tail = dec.finish()
        parts.append(tail.text)
        for an in tail.anomalies:
            anomalies.append((an.kind, an.byte_offset, an.char_offset))
        return "".join(parts), anomalies, dec.stats().to_dict()

    def test_bom_stripped_identically_under_single_byte_and_whole_feed(self) -> None:
        raw = b"\xef\xbb\xbf@CMD[seq=1,sat=LEO-01] {\"op\":\"TELEM_PING\"} @END"
        whole_text, whole_an, whole_st = self._decode_by_chunks(raw, [len(raw)])
        byte_text, byte_an, byte_st = self._decode_by_chunks(raw, [1])
        self.assertEqual(whole_text, byte_text)
        self.assertTrue(whole_text.startswith("@CMD["))
        self.assertEqual(whole_an, [("BOM_STRIPPED", 0, 0)])
        self.assertEqual(byte_an, whole_an)
        self.assertTrue(byte_st["bom_stripped"])
        self.assertEqual(whole_st, byte_st)

    def test_non_bom_ef_lead_fullwidth_char_preserved_across_single_bytes(self) -> None:
        # Fullwidth exclamation mark '！' is \xef\xbc\x81 (shares \xef lead byte with UTF-8 BOM)
        raw = "！轨道指令".encode("utf-8")
        whole_text, whole_an, _ = self._decode_by_chunks(raw, [len(raw)])
        byte_text, byte_an, byte_st = self._decode_by_chunks(raw, [1])
        self.assertEqual(whole_text, "！轨道指令")
        self.assertEqual(byte_text, whole_text)
        self.assertEqual(whole_an, [])
        self.assertEqual(byte_an, [])
        self.assertFalse(byte_st["bom_stripped"])

    def test_multibyte_cjk_emoji_and_combining_marks_split_parity(self) -> None:
        sample = "姿态变轨🛰️🚀e\u0301a\u0308@CMD[seq=9]".encode("utf-8")
        whole_text, whole_an, whole_st = self._decode_by_chunks(sample, [len(sample)])
        byte_text, byte_an, byte_st = self._decode_by_chunks(sample, [1])
        rng = random.Random(19)
        rand_sizes = [rng.randint(1, 5) for _ in range(32)]
        rand_text, rand_an, rand_st = self._decode_by_chunks(sample, rand_sizes)

        self.assertEqual(whole_text, "姿态变轨🛰️🚀e\u0301a\u0308@CMD[seq=9]")
        self.assertEqual(byte_text, whole_text)
        self.assertEqual(rand_text, whole_text)
        self.assertEqual(whole_an, byte_an)
        self.assertEqual(whole_an, rand_an)
        self.assertEqual(whole_st, byte_st)
        self.assertEqual(whole_st, rand_st)
        self.assertEqual(whole_st["combining_marks_seen"], 2)
        self.assertEqual(whole_st["chars_emitted"], len(whole_text))

    def test_invalid_bytes_and_overlong_surrogates_replaced_without_swallowing_ascii(self) -> None:
        # Contains stray continuation 0x80, 0xFF, overlong 0xC0 0xAF, UTF-16 surrogate 0xED 0xA0 0x80, then valid @CMD[
        raw = b"\x80\xff\xc0\xaf\xed\xa0\x80@CMD[seq=2]"
        whole_text, whole_an, whole_st = self._decode_by_chunks(raw, [len(raw)])
        byte_text, byte_an, byte_st = self._decode_by_chunks(raw, [1])
        self.assertEqual(whole_text, byte_text)
        self.assertEqual(whole_an, byte_an)
        self.assertEqual(whole_st, byte_st)
        self.assertTrue(whole_text.endswith("@CMD[seq=2]"))
        self.assertGreaterEqual(whole_st["invalid_byte_replacements"], 5)
        kinds = {k for k, _, _ in whole_an}
        self.assertIn("OVERLONG_UTF8", kinds)
        self.assertIn("SURROGATE_UTF8", kinds)

    def test_truncated_multibyte_sequence_at_eof_emits_replacement(self) -> None:
        raw = b"@END" + b"\xf0\x9f\x9a"  # First 3 bytes of 4-byte 🚀 without final byte
        whole_text, whole_an, whole_st = self._decode_by_chunks(raw, [len(raw)])
        byte_text, byte_an, byte_st = self._decode_by_chunks(raw, [1])
        self.assertEqual(whole_text, "@END\ufffd")
        self.assertEqual(byte_text, whole_text)
        self.assertEqual(whole_an, [("TRUNCATED_UTF8_EOF", 4, 4)])
        self.assertEqual(byte_an, whole_an)
        self.assertEqual(byte_st["truncated_utf8_at_eof"], 1)

    def test_truncated_bom_at_eof_flushes_as_invalid_utf8(self) -> None:
        raw = b"\xef\xbb"
        whole_text, whole_an, whole_st = self._decode_by_chunks(raw, [len(raw)])
        byte_text, byte_an, byte_st = self._decode_by_chunks(raw, [1])
        self.assertEqual(whole_text, "\ufffd")
        self.assertEqual(byte_text, whole_text)
        self.assertEqual(whole_an, [("TRUNCATED_UTF8_EOF", 0, 0)])
        self.assertEqual(byte_an, whole_an)
        self.assertFalse(byte_st["bom_stripped"])
        self.assertEqual(byte_st["truncated_utf8_at_eof"], 1)


if __name__ == "__main__":
    unittest.main()
