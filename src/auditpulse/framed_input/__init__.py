"""Incremental framed audit-stream input."""
from .contracts import (
    END_MARKER,
    MAGIC,
    MAX_FRAME_BYTES,
    DecoderSnapshot,
    FaultFact,
    FrameFact,
    ProtocolError,
    encode_frame,
)
from .decoder import IncrementalFramedDecoder
from .service import decode_chunks

__all__ = [
    "END_MARKER",
    "MAGIC",
    "MAX_FRAME_BYTES",
    "DecoderSnapshot",
    "FaultFact",
    "FrameFact",
    "IncrementalFramedDecoder",
    "ProtocolError",
    "decode_chunks",
    "encode_frame",
]
