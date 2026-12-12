"""How parsed evidence may become a downstream snapshot."""
from dataclasses import dataclass
from typing import Any

from auditpulse.resume_planner import ResumePlan


@dataclass(frozen=True)
class GapRange:
    """An absolute half-open byte interval not yet covered by verified events."""

    start: int
    end: int
    reason: str = "uncovered-range"

    def __post_init__(self):
        if self.start < 0 or self.end < self.start:
            raise ValueError("gap range must be a nonnegative half-open interval")

    @property
    def length(self) -> int:
        return self.end - self.start

    def payload(self) -> dict[str, Any]:
        return {"start": self.start, "end": self.end, "reason": self.reason}


@dataclass(frozen=True)
class AdoptionPlan:
    mode: str
    active: bool
    complete: bool
    events: tuple
    gaps: tuple
    repair: ResumePlan
    evidence_digest: str

    def payload(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "active": self.active,
            "complete": self.complete,
            "events": [event.payload() for event in self.events],
            "gaps": [gap.payload() for gap in self.gaps],
            "repair": self.repair.payload(),
            "evidence_digest": self.evidence_digest,
        }


@dataclass(frozen=True)
class AdoptionStats:
    coverage: str
    event_count: int
    gap_count: int
    repair_ranges: int
    repair_bytes: int
    changed: bool

    def payload(self) -> dict[str, Any]:
        return {
            "coverage": self.coverage,
            "event_count": self.event_count,
            "gap_count": self.gap_count,
            "repair_ranges": self.repair_ranges,
            "repair_bytes": self.repair_bytes,
            "changed": self.changed,
        }
