"""Application service joining framing, validation, and snapshot leases."""
import threading
from hashlib import sha256
from typing import Any

from .adoption_policy import (
    plan_complete_adoption,
    plan_gap_adoption,
    unresolved_gaps,
)
from .event_reconcile import current_events, reconcile_events
from .framed_input import (
    FaultFact,
    FrameFact,
    IncrementalFramedDecoder,
    DecoderSnapshot,
)
from .json_guard import guard_frames
from .repair import verify_repair_span
from .resume_planner import ResumePlan, ResumeRange, suffix_repair
from .session_store import (
    POLICIES,
    AuditSessionStore,
    RepairError,
    StoreError,
)
from .snapshot_lease import open_lease, read_lease


class Workbench:
    def __init__(self, database: str = ":memory:"):
        self.store = AuditSessionStore(database)
        self._lock = threading.RLock()

    def close(self):
        self.store.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def start(self, session_id: str, policy: str = "retain") -> dict[str, Any]:
        with self._lock:
            if not session_id or not str(session_id).strip():
                raise ValueError("session id is required")
            policy = policy or "retain"
            if policy not in POLICIES:
                raise ValueError(
                    f"unknown adoption policy {policy!r}; expected one of {POLICIES}"
                )
            state = self.store.ensure_session(str(session_id), policy)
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
        with self._lock:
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

    def publish(
        self,
        session_id: str,
        strategy: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            state = self.store.state(session_id)
            if state is None:
                raise StoreError("unknown session")
            effective = strategy or state.policy or "retain"
            if effective not in POLICIES:
                raise ValueError(
                    f"unknown adoption strategy {effective!r}; expected one of {POLICIES}"
                )
            events = self.store.events(session_id)
            current = current_events(events)
            faults = self.store.faults(session_id)
            repairs = self.store.repair_records(session_id)
            previous = self.store.latest_snapshot(session_id)
            previous_digest = "" if previous is None else previous.digest
            if effective == "patch":
                plan = plan_gap_adoption(
                    current,
                    faults,
                    [ResumeRange(item.start, item.end) for item in repairs],
                    state.ended,
                    len(state.pending),
                    state.position,
                    previous_digest,
                )
            else:
                plan = plan_complete_adoption(
                    current,
                    faults,
                    state.ended,
                    len(state.pending),
                    state.position,
                    previous_digest,
                    [ResumeRange(item.start, item.end) for item in repairs],
                )
            snapshot = self.store.publish(session_id, plan) if plan.active else None
            return {
                "strategy": effective,
                "plan": plan.payload(),
                "snapshot": None if snapshot is None else snapshot.payload(True),
            }

    def repair(
        self,
        session_id: str,
        start: int,
        end: int,
        data: bytes,
    ) -> dict[str, Any]:
        """Apply one immutable absolute-range repair using shared business logic.

        CLI and HTTP both call this method. The supplied bytes must have exactly
        ``end - start`` bytes, independently verify as AUD1 frame(s) (plus an
        optional END1 suffix), and reconcile against the session ledger. A
        repeated identical range+bytes is idempotent; the same range with
        different bytes or an overlapping distinct range is rejected without
        touching stored evidence.
        """
        with self._lock:
            state = self.store.state(session_id)
            if state is None:
                raise RepairError(
                    "unknown-session", f"session {session_id!r} has no stream", status=404
                )
            if isinstance(start, bool) or not isinstance(start, int):
                raise RepairError("invalid-range", "start must be an integer")
            if isinstance(end, bool) or not isinstance(end, int):
                raise RepairError("invalid-range", "end must be an integer")
            if start < 0 or end <= start:
                raise RepairError(
                    "invalid-range",
                    f"repair range must satisfy 0 <= start < end, got [{start},{end})",
                )
            if not isinstance(data, (bytes, bytearray, memoryview)):
                raise RepairError("invalid-repair-data", "repair data must be bytes")
            data = bytes(data)
            if len(data) != end - start:
                raise RepairError(
                    "repair-length-mismatch",
                    f"range [{start},{end}) is {end - start} bytes but data_b64 "
                    f"decoded to {len(data)} bytes",
                )

            digest = sha256(data).hexdigest()
            existing = self.store.repair_record(session_id, start, end)
            if existing is not None:
                if existing.data_sha256 == digest:
                    return {
                        "idempotent": True,
                        "applied": False,
                        "session_id": session_id,
                        "repair": existing.payload(),
                        "status": self.status(session_id),
                    }
                raise RepairError(
                    "repair-range-conflict",
                    f"range [{start},{end}) already holds independently verified "
                    f"repair bytes ({existing.data_sha256[:12]}); different bytes "
                    "cannot overwrite that evidence",
                    status=409,
                )

            overlap = self.store.overlapping_repair(session_id, start, end)
            if overlap is not None:
                raise RepairError(
                    "repair-range-overlap",
                    f"range [{start},{end}) overlaps existing verified repair "
                    f"[{overlap.start},{overlap.end}); precise non-overlapping "
                    "ranges are required",
                    status=409,
                )

            # Independent verification happens before any write.
            verification = verify_repair_span(start, end, data)
            reconciled = reconcile_events(
                verification.events, self.store.events(session_id)
            )
            if reconciled.conflicts:
                conflict = reconciled.conflicts[0]
                raise RepairError(
                    "event-revision-conflict",
                    f"repaired bytes conflict with adopted identity at "
                    f"[{conflict.start},{conflict.end}): {conflict.reason}; "
                    "same (event_id, revision) with different content is rejected",
                    status=409,
                )

            record = self.store.save_repair(
                session_id,
                start,
                end,
                data,
                digest,
                frame_count=verification.frame_count,
                event_count=len(verification.events),
                ended=verification.ended,
                inserted_events=reconciled.inserted,
            )
            return {
                "idempotent": False,
                "applied": True,
                "session_id": session_id,
                "repair": record.payload(),
                "verified": verification.payload(),
                "inserted": [event.payload() for event in reconciled.inserted],
                "replayed": len(reconciled.replayed),
                "status": self.status(session_id),
            }

    def status(self, session_id: str) -> dict[str, Any]:
        with self._lock:
            state = self.store.state(session_id)
            if state is None:
                raise StoreError("unknown session")
            current = current_events(self.store.events(session_id))
            faults = self.store.faults(session_id)
            repairs = self.store.repair_records(session_id)
            # Baseline suffix request over raw located faults (retain policy).
            repair = suffix_repair(faults, state.position)
            # Precise remaining gaps after subtracting verified repair coverage.
            gaps = unresolved_gaps(
                faults,
                [ResumeRange(item.start, item.end) for item in repairs],
                state.ended,
                len(state.pending),
                state.position,
            )
            targeted = ResumePlan(
                tuple(ResumeRange(gap.start, gap.end) for gap in gaps),
                "targeted-gap-ranges",
            )
            return {
                **self.store.summary(session_id),
                "policy": state.policy,
                "current_events": [event.payload() for event in current],
                "faults": [fault.payload() for fault in faults],
                "repair": repair.payload(),
                "gap_repair": targeted.payload(),
                "gaps": [gap.payload() for gap in gaps],
                "repairs": [item.payload() for item in repairs],
            }

    def lease(self, session_id: str) -> dict[str, Any]:
        with self._lock:
            return open_lease(self.store, session_id).payload()

    def read_lease(self, lease_id: str) -> dict[str, Any]:
        with self._lock:
            return read_lease(self.store, lease_id).payload()

    def snapshots(self, session_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            return [item.payload(True) for item in self.store.snapshots(session_id)]

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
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
