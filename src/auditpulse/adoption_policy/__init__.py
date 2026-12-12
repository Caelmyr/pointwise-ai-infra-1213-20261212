"""Audit snapshot adoption policy."""
from .contracts import AdoptionPlan, AdoptionStats
from .service import (
    adoption_stats,
    changed_from,
    coverage_label,
    event_ids,
    gap_ranges,
    plan_complete_adoption,
    plan_is_clean,
    plan_summary,
    require_complete,
    snapshot_digest,
)

__all__ = [
    "AdoptionPlan",
    "AdoptionStats",
    "adoption_stats",
    "changed_from",
    "coverage_label",
    "event_ids",
    "gap_ranges",
    "plan_complete_adoption",
    "plan_is_clean",
    "plan_summary",
    "require_complete",
    "snapshot_digest",
]
