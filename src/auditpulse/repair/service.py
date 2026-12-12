"""Immutable absolute-range repair verification.

A repair span is interpreted at its declared absolute offset with the same
bounded incremental decoder used by the live stream. It must consist entirely
of complete, CRC-valid, schema-valid AUD1 frames (and may end with ``END1`` for
a suffix repair). Nothing is persisted until the whole span verifies.
"""
from dataclasses import dataclass
from typing import Any

from auditpulse.framed_input import (
    DecoderSnapshot,
    FaultFact,
    FrameFact,
    IncrementalFramedDecoder,
)
from auditpulse.json_guard import AuditEvent, guard_frames
from auditpulse.session_store.contracts import RepairError


@dataclass(frozen=True)
class RepairVerification:
    start: int
    end: int
    frames: tuple[FrameFact, ...]
    events: tuple[AuditEvent, ...]
    faults: tuple[FaultFact, ...]
    ended: bool
    position: int

    @property
    def frame_count(self) -> int:
        return len(self.frames)

    def payload(self) -> dict[str, Any]:
        return {
            "start": self.start,
            "end": self.end,
            "frames": [frame.payload_view() for frame in self.frames],
            "events": [event.payload() for event in self.events],
            "faults": [fault.payload() for fault in self.faults],
            "ended": self.ended,
            "position": self.position,
        }


def verify_repair_span(start: int, end: int, data: bytes) -> RepairVerification:
    """Validate ``data`` as the exact byte interval ``[start, end)``.

    Raises ``RepairError`` (HTTP 400) when the span is truncated, contains a
    bad tag/length/CRC/JSON/schema, leaves buffered bytes, or does not consume
    exactly the requested range.
    """
    if not isinstance(start, int) or isinstance(start, bool):
        raise RepairError("invalid-range", "start must be an integer", status=400)
    if not isinstance(end, int) or isinstance(end, bool):
        raise RepairError("invalid-range", "end must be an integer", status=400)
    if start < 0 or end <= start:
        raise RepairError(
            "invalid-range",
            f"repair range must be a nonnegative half-open interval with end>start, got [{start},{end})",
        )
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise RepairError("invalid-repair-data", "repair data must be bytes")
    data = bytes(data)
    if len(data) != end - start:
        raise RepairError(
            "repair-length-mismatch",
            f"data length {len(data)} does not equal range length {end - start} "
            f"for [{start},{end})",
        )

    # The repair channel starts at an arbitrary absolute offset inside the
    # stream, so the decoder is restored past the magic with position=start.
    decoder = IncrementalFramedDecoder.restore(DecoderSnapshot(
        pending=b"",
        position=start,
        magic_seen=True,
        ended=False,
        fatal=False,
    ))
    frames, decoder_faults = decoder.feed(data)
    state = decoder.snapshot()
    guarded = guard_frames(frames)
    faults = tuple(sorted(
        (*decoder_faults, *guarded.faults),
        key=lambda row: (row.start, row.end, row.reason),
    ))

    problems: list[str] = []
    if faults:
        problems.append("; ".join(
            f"[{fault.start},{fault.end}) {fault.reason}" for fault in faults
        ))
    if state.fatal:
        problems.append("decoder entered fatal state")
    if state.pending:
        problems.append(
            f"span leaves {len(state.pending)} buffered byte(s) at "
            f"[{state.position},{state.position + len(state.pending)})"
        )
    if state.position != end:
        problems.append(
            f"parsed position {state.position} does not reach requested end {end}"
        )
    # Every emitted frame must have produced a validated event.
    if len(guarded.events) != len(frames):
        problems.append(
            f"only {len(guarded.events)} of {len(frames)} frame(s) passed validation"
        )

    if problems:
        raise RepairError(
            "repair-span-invalid",
            "repair bytes failed independent verification: " + " | ".join(problems),
            status=400,
        )

    return RepairVerification(
        start=start,
        end=end,
        frames=tuple(frames),
        events=guarded.events,
        faults=(),
        ended=state.ended,
        position=state.position,
    )
