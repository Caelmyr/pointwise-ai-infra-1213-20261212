"""Application service joining framing, validation, and snapshot leases."""
from typing import Any

from .adoption_policy import plan_complete_adoption
from .event_reconcile import current_events, reconcile_events
from .framed_input import (
    FaultFact,
    FrameFact,
    IncrementalFramedDecoder,
    DecoderSnapshot,
)
from .json_guard import guard_frames
from .resume_planner import suffix_repair
from .session_store import AuditSessionStore, StoreError
from .snapshot_lease import open_lease, read_lease


class Workbench:
    def __init__(self, database: str = ":memory:"):
        self.store = AuditSessionStore(database)

    def close(self):
        self.store.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def start(self, session_id: str) -> dict[str, Any]:
        if not session_id.strip():
            raise ValueError("session id is required")
        state = self.store.state(session_id)
        if state is None:
            state = self.store.checkpoint(
                session_id, b"", 0, False, False, False, (), (), ()
            )
        return state.payload()

    def _decoder(self, session_id: str) -> IncrementalFramedDecoder:
        state = self.store.state(session_id)
        if state is None:
            return IncrementalFramedDecoder()
        return IncrementalFramedDecoder.restore(DecoderSnapshot(
            state.pending,
            state.position,
            state.magic_seen,
            state.ended,
            state.fatal,
        ))

    def feed(
        self,
        session_id: str,
        data: bytes,
        chunk_width: int | None = None,
    ) -> dict[str, Any]:
        if self.store.state(session_id) is None:
            self.start(session_id)
        if not data:
            return self.status(session_id)
        decoder = self._decoder(session_id)
        frames: list[FrameFact] = []
        faults: list[FaultFact] = []
        width = len(data) if chunk_width is None else int(chunk_width)
        if width < 1:
            raise ValueError("chunk width must be positive")
        for cursor in range(0, len(data), width):
            part_frames, part_faults = decoder.feed(data[cursor:cursor + width])
            frames.extend(part_frames)
            faults.extend(part_faults)
        guarded = guard_frames(frames)
        faults.extend(guarded.faults)
        reconciled = reconcile_events(guarded.events, self.store.events(session_id))
        faults.extend(reconciled.conflicts)
        state = decoder.snapshot()
        stored = self.store.checkpoint(
            session_id,
            state.pending,
            state.position,
            state.magic_seen,
            state.ended,
            state.fatal,
            frames,
            _dedupe_faults(faults),
            reconciled.inserted,
        )
        return {
            "session": stored.payload(),
            "frames": [frame.payload_view() for frame in frames],
            "guarded_events": [event.payload() for event in guarded.events],
            "inserted": [event.payload() for event in reconciled.inserted],
            "replayed": len(reconciled.replayed),
            "faults": [
                fault.payload() for fault in _dedupe_faults(self.store.faults(session_id))
            ],
        }

    def publish(self, session_id: str) -> dict[str, Any]:
        state = self.store.state(session_id)
        if state is None:
            raise StoreError("unknown session")
        events = self.store.events(session_id)
        current = current_events(events)
        faults = self.store.faults(session_id)
        previous = self.store.latest_snapshot(session_id)
        plan = plan_complete_adoption(
            current,
            faults,
            state.ended,
            len(state.pending),
            state.position,
            "" if previous is None else previous.digest,
        )
        snapshot = self.store.publish(session_id, plan) if plan.active else None
        return {
            "plan": plan.payload(),
            "snapshot": None if snapshot is None else snapshot.payload(True),
        }

    def status(self, session_id: str) -> dict[str, Any]:
        state = self.store.state(session_id)
        if state is None:
            raise StoreError("unknown session")
        current = current_events(self.store.events(session_id))
        faults = self.store.faults(session_id)
        repair = suffix_repair(faults, state.position)
        return {
            **self.store.summary(session_id),
            "current_events": [event.payload() for event in current],
            "faults": [fault.payload() for fault in faults],
            "repair": repair.payload(),
        }

    def lease(self, session_id: str) -> dict[str, Any]:
        return open_lease(self.store, session_id).payload()

    def read_lease(self, lease_id: str) -> dict[str, Any]:
        return read_lease(self.store, lease_id).payload()

    def snapshots(self, session_id: str | None = None) -> list[dict[str, Any]]:
        return [item.payload(True) for item in self.store.snapshots(session_id)]

    def snapshot(self) -> dict[str, Any]:
        return {
            "store": self.store.path,
            "leases": [item.payload() for item in self.store.leases()],
            "snapshots": self.snapshots(),
        }


def _dedupe_faults(faults) -> tuple[FaultFact, ...]:
    unique = {
        (fault.start, fault.end, fault.reason): fault for fault in faults
    }
    return tuple(unique[key] for key in sorted(unique))
