"""Chunk-boundary invariance and bounded half-frame buffer guarantees.

The same clean three-event sample must yield identical event content, identity
and absolute half-open ranges whether delivered whole, one byte at a time,
split at every byte offset, split inside fixed headers / UTF-8 characters /
JSON escapes / emoji, or resumed after a decoder snapshot restore.
"""
import random
import unittest

from auditpulse.fixtures import sample_stream
from auditpulse.framed_input import (
    END_MARKER,
    MAGIC,
    MAX_FRAME_BYTES,
    DecoderSnapshot,
    IncrementalFramedDecoder,
    encode_frame,
)
from auditpulse.framed_input.contracts import HEADER_BYTES
from auditpulse.json_guard import guard_frames


DATA, _ = sample_stream(False)


def _parse_two_chunks(data: bytes, cut: int, restore: bool = False):
    first = IncrementalFramedDecoder()
    first_frames, first_faults = first.feed(data[:cut])
    if restore:
        state = first.snapshot()
        decoder = IncrementalFramedDecoder.restore(DecoderSnapshot(
            state.pending, state.position, state.magic_seen,
            state.ended, state.fatal,
        ))
        frames_a = first_frames
        faults_a = first_faults
    else:
        decoder = first
        frames_a, faults_a = first_frames, first_faults
    frames_b, faults_b = decoder.feed(data[cut:])
    frames = (*frames_a, *frames_b)
    faults = (*faults_a, *faults_b)
    guarded = guard_frames(frames)
    return [event.payload() for event in guarded.events], \
        [fault.payload() for fault in (*faults, *guarded.faults)], \
        decoder.snapshot()


def _whole():
    decoder = IncrementalFramedDecoder()
    frames, faults = decoder.feed(DATA)
    guarded = guard_frames(frames)
    return [event.payload() for event in guarded.events], \
        [fault.payload() for fault in (*faults, *guarded.faults)]


class TestChunkInvariance(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.whole_events, cls.whole_faults = _whole()
        cls.expected_ids = ["ev-101", "ev-102", "ev-103"]

    def test_whole_stream_has_three_events_and_ranges(self):
        self.assertEqual([e["event_id"] for e in self.whole_events],
                         self.expected_ids)
        self.assertEqual(self.whole_faults, [])
        self.assertEqual(
            [(e["frame_start"], e["frame_end"]) for e in self.whole_events],
            [(5, 137), (137, 279), (279, 415)],
        )

    def test_every_single_byte_cut_is_invariant(self):
        for cut in range(len(DATA) + 1):
            events, faults, state = _parse_two_chunks(DATA, cut)
            self.assertEqual(events, self.whole_events, msg=f"cut={cut}")
            self.assertEqual(faults, [], msg=f"faults at cut={cut}: {faults}")
            self.assertTrue(state.ended and not state.pending)

    def test_one_byte_and_fixed_width_chunking(self):
        for width in (1, 2, 3, 7, 9, 17, 64, 419):
            decoder = IncrementalFramedDecoder()
            frames, faults = [], []
            for cursor in range(0, len(DATA), width):
                part_frames, part_faults = decoder.feed(
                    DATA[cursor:cursor + width])
                frames.extend(part_frames)
                faults.extend(part_faults)
            guarded = guard_frames(frames)
            self.assertEqual([e.payload() for e in guarded.events],
                             self.whole_events, msg=f"width={width}")
            self.assertEqual(faults + list(guarded.faults), [])

    def test_random_chunk_boundaries_with_seed(self):
        rng = random.Random(20261213)
        for _ in range(30):
            decoder = IncrementalFramedDecoder()
            frames, faults = [], []
            cursor = 0
            while cursor < len(DATA):
                size = rng.randint(1, 40)
                part_frames, part_faults = decoder.feed(
                    DATA[cursor:cursor + size])
                frames.extend(part_frames)
                faults.extend(part_faults)
                cursor += size
            guarded = guard_frames(frames)
            self.assertEqual([e.payload() for e in guarded.events],
                             self.whole_events)
            self.assertEqual(faults + list(guarded.faults), [])

    def test_splits_inside_special_byte_sequences(self):
        emoji = "🔎".encode("utf-8")
        chinese = "审".encode("utf-8")
        quote_escape = b'\\"'          # JSON escaped quote inside ev-102
        backslash_n = b"\\\\n"          # raw JSON bytes for escaped backslash + n
        special_offsets = [
            6, 7, 8, 9, 10, 11, 12, 13,          # inside fixed frame header
            DATA.index(emoji), DATA.index(emoji) + 1,
            DATA.index(emoji) + 2, DATA.index(emoji) + 3,
            DATA.index(chinese), DATA.index(chinese) + 1,
            DATA.index(chinese) + 2,
            DATA.index(quote_escape), DATA.index(quote_escape) + 1,
            DATA.index(backslash_n), DATA.index(backslash_n) + 1,
            DATA.index(backslash_n) + 2,
        ]
        for cut in special_offsets:
            events, faults, _ = _parse_two_chunks(DATA, cut)
            self.assertEqual(events, self.whole_events,
                             msg=f"special cut={cut}")
            self.assertEqual(faults, [], msg=f"special cut={cut}: {faults}")

    def test_restart_restore_at_header_and_multibyte_cuts(self):
        for cut in (9, 10, 120, DATA.index("审".encode()) + 1,
                    DATA.index("🔎".encode()) + 2):
            events, faults, state = _parse_two_chunks(DATA, cut, restore=True)
            self.assertEqual(events, self.whole_events, msg=f"restart cut={cut}")
            self.assertEqual(faults, [], msg=f"restart cut={cut}: {faults}")
            self.assertTrue(state.ended)


class TestBoundedHalfFrameBuffer(unittest.TestCase):
    def test_partial_declared_frame_is_bounded_by_max_frame(self):
        payload = b"a" * 1000
        frame = encode_frame(payload)
        self.assertEqual(len(frame), HEADER_BYTES + 1000)
        decoder = IncrementalFramedDecoder()
        frames, faults = decoder.feed(MAGIC + frame[:200])
        self.assertEqual(frames, ())
        self.assertFalse(faults)
        pending = decoder.snapshot().pending
        self.assertEqual(len(pending), 200)
        self.assertLessEqual(len(pending), HEADER_BYTES + MAX_FRAME_BYTES)
        frames, faults = decoder.feed(frame[200:] + END_MARKER)
        self.assertEqual(len(frames), 1)
        self.assertFalse(faults)
        self.assertEqual(decoder.snapshot().pending, b"")
        self.assertTrue(decoder.snapshot().ended)

    def test_end_marker_prefix_waits_with_four_byte_bound(self):
        decoder = IncrementalFramedDecoder()
        decoder.feed(MAGIC + encode_frame(b'{"ok":1}') + b"EN")
        self.assertEqual(decoder.snapshot().pending, b"EN")
        frames, faults = decoder.feed(b"D1")
        self.assertTrue(decoder.snapshot().ended)
        self.assertFalse(faults)


if __name__ == "__main__":
    unittest.main()
