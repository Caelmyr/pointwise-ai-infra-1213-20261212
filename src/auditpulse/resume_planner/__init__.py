"""Repair-range planning for incomplete streams."""
from .contracts import ResumePlan, ResumeRange
from .service import (
    coverage,
    empty_plan,
    intersect,
    merge_ranges,
    range_index,
    range_contains,
    range_payload,
    plan_text,
    subtract,
    suffix_repair,
    targeted_repairs,
    total_bytes,
)

__all__ = [
    "ResumePlan",
    "ResumeRange",
    "coverage",
    "empty_plan",
    "intersect",
    "merge_ranges",
    "range_index",
    "range_contains",
    "range_payload",
    "plan_text",
    "subtract",
    "suffix_repair",
    "targeted_repairs",
    "total_bytes",
]
