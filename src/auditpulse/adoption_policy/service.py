"""How parsed evidence may become a downstream snapshot."""
from hashlib import sha256
from typing import Iterable

from auditpulse.framed_input import FaultFact
from auditpulse.resume_planner import (
    ResumePlan,
    ResumeRange,
    merge_ranges,
    subtract,
    suffix_repair,
)

from .contracts import AdoptionPlan, AdoptionStats, GapRange


def snapshot_digest(events) -> str:
    material = "\n".join(
        f"{event.event_id}:{event.revision}:{event.payload()['content_digest']}"
        for event in sorted(events, key=lambda row: (row.event_id, row.revision))
    )
    return sha256(material.encode("utf-8")).hexdigest()


def partial_digest(events, gaps) -> str:
    """Digest of a partial generation: adopted events plus exact coverage gaps."""
    base = snapshot_digest(events)
    gap_material = ",".join(
        f"[{gap.start},{gap.end}):{gap.reason}"
        for gap in sorted(gaps, key=lambda item: (item.start, item.end))
    )
    return sha256(f"partial|{base}|{gap_material}".encode("utf-8")).hexdigest()


def _as_ranges(ranges: Iterable) -> tuple[ResumeRange, ...]:
    return tuple(
        item if isinstance(item, ResumeRange)
        else ResumeRange(int(item.start), int(item.end))
        for item in ranges
    )


def uncovered_pieces(
    fault: FaultFact, covered: Iterable[ResumeRange]
) -> tuple[ResumeRange, ...]:
    """Return the not-yet-repaired pieces of one fault interval."""
    return tuple(subtract(ResumeRange(fault.start, fault.end), tuple(covered)))


def unresolved_gaps(
    faults: Iterable[FaultFact],
    repairs: Iterable,
    ended: bool,
    pending_size: int,
    stream_position: int,
) -> tuple[GapRange, ...]:
    """Absolute intervals still missing verified coverage.

    Stored faults describe located damage (CRC, UTF-8, JSON, schema, conflicts).
    Accepted repair ranges are immutable evidence that cover part or all of a
    fault; only the uncovered pieces remain gaps. An unfinished tail frame is
    reported as the buffered absolute interval.
    """
    covered = merge_ranges(_as_ranges(repairs))
    gaps: list[GapRange] = []
    for fault in sorted(faults, key=lambda row: (row.start, row.end, row.reason)):
        for piece in uncovered_pieces(fault, covered):
            if piece.length > 0:
                gaps.append(GapRange(piece.start, piece.end, fault.reason))
    if not ended and pending_size > 0:
        gaps.append(GapRange(
            stream_position,
            stream_position + pending_size,
            "incomplete-frame",
        ))
    return tuple(sorted(gaps, key=lambda gap: (gap.start, gap.end, gap.reason)))


def plan_complete_adoption(
    events,
    faults,
    ended: bool,
    pending_size: int,
    stream_position: int,
    previous_digest: str = "",
    covered_ranges: Iterable = (),
) -> AdoptionPlan:
    """Baseline batch-retain policy.

    Only a clean, closed stream replaces the active audit snapshot. Fault
    intervals already fully covered by independently verified repair ranges are
    treated as resolved, so a repaired session can publish its complete snapshot
    through the same publish entry.
    """
    covered = merge_ranges(_as_ranges(covered_ranges))
    unresolved = tuple(
        fault for fault in faults
        if uncovered_pieces(fault, covered)
    )
    clean = ended and not unresolved and pending_size == 0
    if clean:
        repair = suffix_repair((), stream_position)
        return AdoptionPlan(
            "complete",
            True,
            True,
            tuple(events),
            (),
            repair,
            snapshot_digest(events),
        )
    combined_faults = tuple(unresolved)
    repair = suffix_repair(combined_faults, stream_position)
    return AdoptionPlan(
        "withheld",
        False,
        False,
        (),
        combined_faults,
        repair,
        previous_digest,
    )


def plan_gap_adoption(
    events,
    faults,
    repairs: Iterable,
    ended: bool,
    pending_size: int,
    stream_position: int,
    previous_digest: str = "",
) -> AdoptionPlan:
    """Gap-patch policy: verified good frames form an active partial snapshot.

    Damaged intervals stay explicit gaps; the resume plan requests exactly the
    unresolved half-open ranges (never a suffix that includes good bytes).
    Once every gap is repaired and the stream is closed with no pending bytes,
    the plan is a complete snapshot carrying every current event and no gaps.
    """
    gaps = unresolved_gaps(
        faults, repairs, ended, pending_size, stream_position
    )
    if not gaps:
        return AdoptionPlan(
            "gap-patch",
            True,
            True,
            tuple(events),
            (),
            ResumePlan((), "no-repair-required"),
            snapshot_digest(events),
        )
    repair = ResumePlan(
        tuple(ResumeRange(gap.start, gap.end) for gap in gaps),
        "targeted-gap-ranges",
    )
    return AdoptionPlan(
        "gap-patch",
        True,
        False,
        tuple(events),
        gaps,
        repair,
        partial_digest(events, gaps),
    )


def plan_is_clean(plan: AdoptionPlan) -> bool:
    return plan.active and plan.complete and not plan.gaps and not plan.repair.ranges


def plan_summary(plan: AdoptionPlan) -> dict[str, object]:
    return {
        "mode": plan.mode,
        "active": plan.active,
        "complete": plan.complete,
        "event_count": len(plan.events),
        "gap_count": len(plan.gaps),
        "repair_count": len(plan.repair.ranges),
        "repair_bytes": plan.repair.payload()["total_bytes"],
        "digest": plan.evidence_digest,
    }


def changed_from(plan: AdoptionPlan, previous_digest: str) -> bool:
    return plan.evidence_digest != previous_digest


def coverage_label(plan: AdoptionPlan) -> str:
    if not plan.active:
        return "held"
    if plan.complete:
        return "complete"
    return "partial"


def require_complete(plan: AdoptionPlan) -> AdoptionPlan:
    if not plan_is_clean(plan):
        raise ValueError("adoption plan is not a complete clean snapshot")
    return plan


def adoption_stats(plan: AdoptionPlan, previous_digest: str) -> AdoptionStats:
    return AdoptionStats(
        coverage_label(plan),
        len(plan.events),
        len(plan.gaps),
        len(plan.repair.ranges),
        sum(item.length for item in plan.repair.ranges),
        changed_from(plan, previous_digest),
    )


def event_ids(plan: AdoptionPlan) -> tuple[str, ...]:
    return tuple(event.event_id for event in plan.events)


def gap_ranges(plan: AdoptionPlan) -> tuple[tuple[int, int], ...]:
    return tuple((gap.start, gap.end) for gap in plan.gaps)
