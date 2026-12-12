import struct
import unittest

from auditpulse.framed_input import (
    END_MARKER,
    MAGIC,
    DecoderSnapshot,
    IncrementalFramedDecoder,
    MAX_FRAME_BYTES,
    decode_chunks,
    encode_frame,
)


def sample():
    payloads = [
        "审批🔎".encode(),
        b'{"quote":"\\\"","newline":"\\\\n"}',
        "审计/策略".encode(),
    ]
    return MAGIC + b"".join(encode_frame(payload) for payload in payloads) + END_MARKER


class TestFramedInput(unittest.TestCase):
    def test_whole_and_bytewise_ranges_match(self):
        data = sample()
        whole, _ = decode_chunks(data, len(data))
        one, _ = decode_chunks(data, 1)
        self.assertEqual(
            [frame.payload_view() for frame in whole],
            [frame.payload_view() for frame in one],
        )

    def test_utf8_and_escape_characters_survive_split(self):
        data = sample()
        frames, faults = decode_chunks(data, 3)
        self.assertFalse(faults)
        self.assertEqual(frames[0].payload.decode(), "审批🔎")
        self.assertIn(b"\\\\n", frames[1].payload)

    def test_partial_header_waits_for_more_bytes(self):
        decoder = IncrementalFramedDecoder()
        frames, faults = decoder.feed(MAGIC + b"R\x00\x00")
        self.assertEqual(frames, ())
        self.assertFalse(faults)
        self.assertEqual(decoder.snapshot().pending, b"R\x00\x00")

    def test_snapshot_restores_half_frame(self):
        data = sample()
        first = IncrementalFramedDecoder()
        initial_frames, _ = first.feed(data[:41])
        state = first.snapshot()
        restarted = IncrementalFramedDecoder.restore(DecoderSnapshot(
            state.pending,
            state.position,
            state.magic_seen,
            state.ended,
            state.fatal,
        ))
        frames, faults = restarted.feed(data[41:])
        self.assertEqual(len(initial_frames) + len(frames), 3)
        self.assertFalse(faults)

    def test_crc_fault_has_exact_frame_range(self):
        payload = b'{"ok":true}'
        bad = bytearray(encode_frame(payload))
        bad[8] ^= 0xFF
        data = MAGIC + bytes(bad) + END_MARKER
        frames, faults = decode_chunks(data, 5)
        self.assertEqual(faults[0].start, 5)
        self.assertEqual(faults[0].end, 5 + len(bad))
        self.assertEqual(faults[0].reason, "crc-mismatch")

    def test_invalid_length_is_rejected_before_payload_buffer(self):
        decoder = IncrementalFramedDecoder()
        data = MAGIC + b"R" + struct.pack(">I", MAX_FRAME_BYTES + 1) + b"\0\0\0\0"
        frames, faults = decoder.feed(data)
        self.assertEqual(frames, ())
        self.assertEqual(faults[0].reason, "invalid-frame-length")
        self.assertTrue(decoder.snapshot().fatal)

    def test_bad_magic_is_located(self):
        _, faults = decode_chunks(b"BAD!\n", 1)
        self.assertEqual(faults[0].reason, "bad-magic")
        self.assertEqual((faults[0].start, faults[0].end), (0, 5))

    def test_trailing_bytes_after_end_are_fault(self):
        data = sample() + b"X"
        _, faults = decode_chunks(data, 9)
        self.assertEqual(faults[-1].reason, "trailing-bytes")
