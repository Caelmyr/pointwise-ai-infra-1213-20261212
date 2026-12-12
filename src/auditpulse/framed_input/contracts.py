"""Wire contracts for the AUD1 framed byte stream."""
from dataclasses import dataclass
from hashlib import sha256
import struct
import zlib


MAGIC = b"AUD1\n"
END_MARKER = b"END1"
HEADER_BYTES = 9
MAX_FRAME_BYTES = 65536


class ProtocolError(ValueError):
    """The stream cannot be advanced without an external repair."""


@dataclass(frozen=True)
class FrameFact:
    start: int
    end: int
    payload_start: int
    payload_end: int
    payload: bytes
    declared_crc: int
    computed_crc: int

    @property
    def valid(self) -> bool:
        return self.declared_crc == self.computed_crc

    @property
    def payload_digest(self) -> str:
        return sha256(self.payload).hexdigest()

    def payload_view(self) -> dict[str, object]:
        return {
            "start": self.start,
            "end": self.end,
            "payload_start": self.payload_start,
            "payload_end": self.payload_end,
            "payload_length": len(self.payload),
            "payload_digest": self.payload_digest,
            "crc_ok": self.valid,
        }


@dataclass(frozen=True)
class FaultFact:
    start: int
    end: int
    reason: str

    def payload(self) -> dict[str, object]:
        return {"start": self.start, "end": self.end, "reason": self.reason}


@dataclass(frozen=True)
class DecoderSnapshot:
    pending: bytes
    position: int
    magic_seen: bool
    ended: bool
    fatal: bool

    def payload(self) -> dict[str, object]:
        return {
            "pending_hex": self.pending.hex(),
            "position": self.position,
            "magic_seen": self.magic_seen,
            "ended": self.ended,
            "fatal": self.fatal,
            "pending_size": len(self.pending),
        }


def encode_frame(payload: bytes, crc: int | None = None) -> bytes:
    if not payload or len(payload) > MAX_FRAME_BYTES:
        raise ProtocolError("frame payload length is outside the supported range")
    checksum = zlib.crc32(payload) if crc is None else int(crc) & 0xFFFFFFFF
    return b"R" + struct.pack(">I", len(payload)) + struct.pack(">I", checksum) + payload
