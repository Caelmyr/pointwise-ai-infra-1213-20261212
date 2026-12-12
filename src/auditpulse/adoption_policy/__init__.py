"""Audit snapshot adoption policy."""
from .contracts import AdoptionPlan, AdoptionStats, GapRange
from .service import (
    adoption_stats,
    changed_from,
    coverage_label,
    event_ids,
    gap_ranges,
    partial_digest,
    plan_complete_adoption,
    plan_gap_adoption,
    plan_is_clean,
    plan_summary,
    require_complete,
    snapshot_digest,
    unresolved_gaps,
)

__all__ = [
    "AdoptionPlan",
    "AdoptionStats",
    "GapRange",
    "adoption_stats",
    "changed_from",
    "coverage_label",
    "event_ids",
    "gap_ranges",
    "partial_digest",
    "plan_complete_adoption",
    "plan_gap_adoption",
    "plan_is_clean",
    "plan_summary",
    "require_complete",
    "snapshot_digest",
    "unresolved_gaps",
]
