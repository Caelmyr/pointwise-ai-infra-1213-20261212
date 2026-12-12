"""Results of reconciling incoming events with session evidence."""
from dataclasses import dataclass
from typing import Any

from auditpulse.framed_input import FaultFact
from auditpulse.json_guard import AuditEvent


@dataclass(frozen=True)
class ReconcileResult:
    inserted: tuple[AuditEvent, ...]
    replayed: tuple[AuditEvent, ...]
    conflicts: tuple[FaultFact, ...]
    current: tuple[AuditEvent, ...]

    def payload(self) -> dict[str, Any]:
        return {
            "inserted": [event.payload() for event in self.inserted],
            "replayed": [event.payload() for event in self.replayed],
            "conflicts": [fault.payload() for fault in self.conflicts],
            "current": [event.payload() for event in self.current],
        }
