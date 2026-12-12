import unittest

from auditpulse.framed_input import FaultFact
from auditpulse.resume_planner import (
    ResumeRange,
    coverage,
    merge_ranges,
    suffix_repair,
    targeted_repairs,
)


class TestResumePlanner(unittest.TestCase):
    def test_targeted_repairs_keep_exact_fault_ranges(self):
        plan = targeted_repairs([
            FaultFact(10, 20, "crc"),
            FaultFact(40, 55, "json"),
        ])
        self.assertEqual(
            [(item.start, item.end) for item in plan.ranges],
            [(10, 20), (40, 55)],
        )

    def test_suffix_starts_at_first_fault(self):
        plan = suffix_repair([
            FaultFact(50, 80, "json"),
            FaultFact(30, 40, "crc"),
        ], 200)
        self.assertEqual((plan.ranges[0].start, plan.ranges[0].end), (30, 200))
        self.assertEqual(plan.ranges[0].unit, "suffix")

    def test_adjacent_ranges_merge(self):
        ranges = [ResumeRange(0, 10), ResumeRange(10, 20), ResumeRange(30, 40)]
        self.assertEqual(
            [(item.start, item.end) for item in merge_ranges(ranges)],
            [(0, 20), (30, 40)],
        )

    def test_coverage_reports_gaps(self):
        result = coverage([ResumeRange(5, 10), ResumeRange(20, 25)], 30)
        self.assertEqual(
            [(item["start"], item["end"]) for item in result["missing"]],
            [(0, 5), (10, 20), (25, 30)],
        )

    def test_invalid_range_is_rejected(self):
        with self.assertRaises(ValueError):
            ResumeRange(10, 4)

    def test_no_fault_needs_no_repair(self):
        plan = suffix_repair([], 100)
        self.assertEqual(plan.ranges, ())
