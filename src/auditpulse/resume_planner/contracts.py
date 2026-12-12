"""Absolute half-open byte ranges requested from a producer."""
from dataclasses import dataclass
from typing import Any, Iterable


@dataclass(frozen=True, order=True)
class ResumeRange:
    start: int
    end: int
    unit: str = "bytes"

    def __post_init__(self):
        if self.start < 0 or self.end < self.start:
            raise ValueError("resume range must be a nonnegative half-open interval")
        if self.unit not in {"bytes", "suffix"}:
            raise ValueError("unsupported resume unit")

    @property
    def length(self) -> int:
        return self.end - self.start

    def payload(self) -> dict[str, Any]:
        return {"start": self.start, "end": self.end, "unit": self.unit}


@dataclass(frozen=True)
class ResumePlan:
    ranges: tuple[ResumeRange, ...]
    reason: str

    def payload(self) -> dict[str, Any]:
        return {
            "ranges": [item.payload() for item in self.ranges],
            "reason": self.reason,
            "total_bytes": sum(item.length for item in self.ranges),
        }


def ranges_from_pairs(values: Iterable[tuple[int, int]]) -> tuple[ResumeRange, ...]:
    return tuple(sorted({ResumeRange(int(start), int(end)) for start, end in values}))
