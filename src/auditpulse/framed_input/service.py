"""Convenience chunking helpers around the framed decoder."""
from .contracts import END_MARKER, MAGIC, FaultFact, FrameFact
from .decoder import IncrementalFramedDecoder


def split_chunks(data: bytes, width: int):
    if width < 1:
        raise ValueError("chunk width must be positive")
    for start in range(0, len(data), width):
        yield data[start:start + width]


def decode_chunks(data: bytes, width: int) -> tuple[tuple[FrameFact, ...], tuple[FaultFact, ...]]:
    decoder = IncrementalFramedDecoder()
    frames = []
    faults = []
    for chunk in split_chunks(data, width):
        part_frames, part_faults = decoder.feed(chunk)
        frames.extend(part_frames)
        faults.extend(part_faults)
    state = decoder.snapshot()
    if state.pending:
        faults.append(FaultFact(
            state.position,
            state.position + len(state.pending),
            "unfinished-frame",
        ))
    if not state.ended and not state.fatal:
        faults.append(FaultFact(state.position, state.position, "missing-end-marker"))
    return tuple(frames), tuple(faults)


def build_stream(payloads) -> bytes:
    from .contracts import encode_frame

    return MAGIC + b"".join(encode_frame(payload) for payload in payloads) + END_MARKER


def expected_frame_position(frame: FrameFact) -> tuple[int, int]:
    return frame.payload_start, frame.payload_end
