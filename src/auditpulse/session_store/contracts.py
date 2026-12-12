"""State and snapshot records for audit streams."""
from dataclasses import dataclass, field
from typing import Any

from auditpulse.json_guard import AuditEvent


class StoreError(ValueError):
    """A persisted session operation violates an invariant."""


class RepairError(ValueError):
    """A repair request is malformed or conflicts with verified evidence."""

    def __init__(self, code: str, detail: str, status: int = 400):
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail
        self.status = status


POLICIES = ("retain", "patch")


@dataclass(frozen=True)
class SessionState:
    session_id: str
    pending: bytes
    position: int
    magic_seen: bool
    ended: bool
    fatal: bool
    revision: int
    policy: str = "retain"

    def payload(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "pending_hex": self.pending.hex(),
            "position": self.position,
            "magic_seen": self.magic_seen,
            "ended": self.ended,
            "fatal": self.fatal,
            "revision": self.revision,
            "pending_size": len(self.pending),
            "policy": self.policy,
        }


@dataclass(frozen=True)
class SnapshotRecord:
    generation: int
    session_id: str
    complete: bool
    digest: str
    gaps: tuple[dict[str, object], ...]
    events: tuple[AuditEvent, ...]

    def payload(self, include_events: bool = False) -> dict[str, Any]:
        result = {
            "generation": self.generation,
            "session_id": self.session_id,
            "complete": self.complete,
            "digest": self.digest,
            "gaps": list(self.gaps),
            "event_count": len(self.events),
        }
        if include_events:
            result["events"] = [event.payload() for event in self.events]
        return result


@dataclass(frozen=True)
class LeaseRecord:
    lease_id: str
    session_id: str
    generation: int

    def payload(self) -> dict[str, Any]:
        return {
            "lease_id": self.lease_id,
            "session_id": self.session_id,
            "generation": self.generation,
        }


@dataclass(frozen=True)
class RepairRecord:
    """An immutable, independently verified absolute byte-range repair."""

    session_id: str
    start: int
    end: int
    data_sha256: str
    data: bytes = field(repr=False, default=b"")
    frame_count: int = 0
    event_count: int = 0
    ended: bool = False
    created_at: int = 0

    @property
    def length(self) -> int:
        return self.end - self.start

    def payload(self, include_bytes: bool = False) -> dict[str, Any]:
        result: dict[str, Any] = {
            "session_id": self.session_id,
            "start": self.start,
            "end": self.end,
            "length": self.length,
            "data_sha256": self.data_sha256,
            "frame_count": self.frame_count,
            "event_count": self.event_count,
            "ended": self.ended,
            "created_at": self.created_at,
            "status": "accepted",
        }
        if include_bytes:
            result["data_hex"] = self.data.hex()
        return result
