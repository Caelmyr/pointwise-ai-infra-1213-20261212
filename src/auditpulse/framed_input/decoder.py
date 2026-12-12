"""A bounded incremental state machine for AUD1 frames."""
import struct
import zlib

from .contracts import (
    END_MARKER,
    HEADER_BYTES,
    MAGIC,
    MAX_FRAME_BYTES,
    DecoderSnapshot,
    FaultFact,
    FrameFact,
)


class IncrementalFramedDecoder:
    def __init__(self):
        self._buffer = bytearray()
        self._position = 0
        self._magic_seen = False
        self._ended = False
        self._fatal = False

    @classmethod
    def restore(cls, state: DecoderSnapshot) -> "IncrementalFramedDecoder":
        decoder = cls()
        decoder._buffer = bytearray(state.pending)
        decoder._position = int(state.position)
        decoder._magic_seen = bool(state.magic_seen)
        decoder._ended = bool(state.ended)
        decoder._fatal = bool(state.fatal)
        return decoder

    def snapshot(self) -> DecoderSnapshot:
        return DecoderSnapshot(
            bytes(self._buffer),
            self._position,
            self._magic_seen,
            self._ended,
            self._fatal,
        )

    @property
    def pending_size(self) -> int:
        return len(self._buffer)

    def feed(self, chunk: bytes) -> tuple[tuple[FrameFact, ...], tuple[FaultFact, ...]]:
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise TypeError("stream chunk must be bytes-like")
        if self._fatal:
            return (), ()
        self._buffer.extend(chunk)
        frames = []
        faults = []
        if not self._magic_seen:
            if len(self._buffer) < len(MAGIC):
                return (), ()
            if not bytes(self._buffer[:len(MAGIC)]) == MAGIC:
                faults.append(FaultFact(self._position, self._position + len(self._buffer), "bad-magic"))
                self._fatal = True
                self._buffer.clear()
                return (), tuple(faults)
            del self._buffer[:len(MAGIC)]
            self._position += len(MAGIC)
            self._magic_seen = True

        while True:
            if self._ended:
                if self._buffer:
                    faults.append(FaultFact(
                        self._position,
                        self._position + len(self._buffer),
                        "trailing-bytes",
                    ))
                    self._buffer.clear()
                break
            if not self._buffer:
                break
            if self._buffer.startswith(END_MARKER):
                del self._buffer[:len(END_MARKER)]
                self._position += len(END_MARKER)
                self._ended = True
                continue
            if bytes(self._buffer) == END_MARKER[:len(self._buffer)]:
                break
            start = self._position
            if self._buffer[0:1] != b"R":
                faults.append(FaultFact(start, start + len(self._buffer), "bad-frame-tag"))
                self._fatal = True
                self._buffer.clear()
                break
            if len(self._buffer) < HEADER_BYTES:
                break
            length = struct.unpack(">I", self._buffer[1:5])[0]
            declared_crc = struct.unpack(">I", self._buffer[5:9])[0]
            if length == 0 or length > MAX_FRAME_BYTES:
                faults.append(FaultFact(
                    start,
                    start + HEADER_BYTES + length,
                    "invalid-frame-length",
                ))
                self._fatal = True
                self._buffer.clear()
                break
            frame_size = HEADER_BYTES + length
            if len(self._buffer) < frame_size:
                break
            payload = bytes(self._buffer[HEADER_BYTES:frame_size])
            computed_crc = zlib.crc32(payload) & 0xFFFFFFFF
            frame = FrameFact(
                start,
                start + frame_size,
                start + HEADER_BYTES,
                start + frame_size,
                payload,
                declared_crc,
                computed_crc,
            )
            frames.append(frame)
            if not frame.valid:
                faults.append(FaultFact(frame.start, frame.end, "crc-mismatch"))
            del self._buffer[:frame_size]
            self._position += frame_size
        return tuple(frames), tuple(faults)
