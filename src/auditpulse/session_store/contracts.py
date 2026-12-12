"""State and snapshot records for audit streams."""
from dataclasses import dataclass
from typing import Any

from auditpulse.json_guard import AuditEvent


class StoreError(ValueError):
    """A persisted session operation violates an invariant."""


@dataclass(frozen=True)
class SessionState:
    session_id: str
    pending: bytes
    position: int
    magic_seen: bool
    ended: bool
    fatal: bool
    revision: int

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
