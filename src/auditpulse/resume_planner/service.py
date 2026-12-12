"""Build bounded byte repair requests from observed faults."""
from auditpulse.framed_input import FaultFact

from .contracts import ResumePlan, ResumeRange, ranges_from_pairs


def targeted_repairs(faults) -> ResumePlan:
    ranges = ranges_from_pairs((fault.start, fault.end) for fault in faults)
    return ResumePlan(ranges, "targeted-fault-ranges")


def suffix_repair(faults, stream_position: int) -> ResumePlan:
    ordered = sorted(faults, key=lambda row: (row.start, row.end))
    if not ordered:
        return ResumePlan((), "no-repair-required")
    start = ordered[0].start
    end = max(stream_position, max(fault.end for fault in ordered))
    return ResumePlan((ResumeRange(start, end, "suffix"),), "single-suffix")


def merge_ranges(ranges) -> tuple[ResumeRange, ...]:
    ordered = sorted(ranges)
    merged = []
    for item in ordered:
        if item.end == item.start:
            continue
        if not merged or item.start > merged[-1].end:
            merged.append(item)
        elif item.end > merged[-1].end:
            merged[-1] = ResumeRange(
                merged[-1].start,
                item.end,
                merged[-1].unit,
            )
    return tuple(merged)


def coverage(ranges, position: int) -> dict[str, object]:
    merged = merge_ranges(ranges)
    covered = sum(item.length for item in merged)
    missing = []
    cursor = 0
    for item in merged:
        if item.start > cursor:
            missing.append(ResumeRange(cursor, item.start))
        cursor = max(cursor, item.end)
    if cursor < position:
        missing.append(ResumeRange(cursor, position))
    return {
        "covered_bytes": covered,
        "missing": [item.payload() for item in missing],
        "fragmented": len(merged) > 1,
    }


def intersect(left: ResumeRange, right: ResumeRange) -> ResumeRange | None:
    start = max(left.start, right.start)
    end = min(left.end, right.end)
    return None if start >= end else ResumeRange(start, end)


def subtract(outer: ResumeRange, holes) -> tuple[ResumeRange, ...]:
    result = []
    cursor = outer.start
    for hole in sorted(holes):
        overlap = intersect(outer, hole)
        if overlap is None:
            continue
        if overlap.start > cursor:
            result.append(ResumeRange(cursor, overlap.start))
        cursor = max(cursor, overlap.end)
    if cursor < outer.end:
        result.append(ResumeRange(cursor, outer.end))
    return tuple(result)


def range_index(ranges) -> dict[str, int]:
    merged = merge_ranges(ranges)
    return {
        "count": len(merged),
        "bytes": sum(item.length for item in merged),
        "fragmented": len(merged) > 1,
    }


def range_payload(plan: ResumePlan) -> dict[str, object]:
    return {
        **plan.payload(),
        "first_start": None if not plan.ranges else plan.ranges[0].start,
        "last_end": None if not plan.ranges else plan.ranges[-1].end,
    }


def range_contains(outer: ResumeRange, value: int) -> bool:
    return outer.start <= value < outer.end


def total_bytes(ranges) -> int:
    return sum(item.length for item in merge_ranges(ranges))


def empty_plan() -> ResumePlan:
    return ResumePlan((), "no-repair-required")


def plan_text(plan: ResumePlan) -> str:
    spans = ",".join(f"[{item.start},{item.end})" for item in plan.ranges) or "-"
    return f"{plan.reason}:{spans}"
