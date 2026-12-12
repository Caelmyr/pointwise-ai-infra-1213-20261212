"""Complete-snapshot baseline policy."""
from hashlib import sha256

from auditpulse.resume_planner import suffix_repair

from .contracts import AdoptionPlan, AdoptionStats


def snapshot_digest(events) -> str:
    material = "\n".join(
        f"{event.event_id}:{event.revision}:{event.payload()['content_digest']}"
        for event in sorted(events, key=lambda row: (row.event_id, row.revision))
    )
    return sha256(material.encode("utf-8")).hexdigest()


def plan_complete_adoption(
    events,
    faults,
    ended: bool,
    pending_size: int,
    stream_position: int,
    previous_digest: str = "",
) -> AdoptionPlan:
    """Only a clean, closed stream replaces the active audit snapshot."""
    clean = ended and not faults and pending_size == 0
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
    combined_faults = tuple(faults)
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
