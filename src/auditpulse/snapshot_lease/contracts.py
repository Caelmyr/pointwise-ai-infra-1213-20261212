"""Reader-facing snapshot lease views."""
from dataclasses import dataclass
from typing import Any

from auditpulse.json_guard import AuditEvent


@dataclass(frozen=True)
class LeaseView:
    lease_id: str
    session_id: str
    generation: int
    complete: bool
    gaps: tuple[dict[str, object], ...]
    digest: str
    events: tuple[AuditEvent, ...]

    def payload(self) -> dict[str, Any]:
        return {
            "lease_id": self.lease_id,
            "session_id": self.session_id,
            "generation": self.generation,
            "complete": self.complete,
            "gaps": list(self.gaps),
            "digest": self.digest,
            "events": [event.payload() for event in self.events],
        }
