import unittest

from auditpulse.adoption_policy import plan_complete_adoption
from auditpulse.framed_input import FaultFact, decode_chunks
from auditpulse.fixtures import sample_stream
from auditpulse.json_guard import guard_frames


def events():
    data, _ = sample_stream(False)
    frames, _ = decode_chunks(data, 7)
    return guard_frames(frames).events


class TestAdoptionPolicy(unittest.TestCase):
    def test_clean_closed_stream_is_active(self):
        plan = plan_complete_adoption(events(), (), True, 0, 419)
        self.assertTrue(plan.active)
        self.assertEqual(plan.mode, "complete")

    def test_crc_fault_is_withheld(self):
        plan = plan_complete_adoption(
            events(), (FaultFact(42, 90, "crc-mismatch"),), True, 0, 419
        )
        self.assertFalse(plan.active)
        self.assertEqual(plan.mode, "withheld")

    def test_pending_half_frame_is_withheld(self):
        plan = plan_complete_adoption(events(), (), True, 7, 419)
        self.assertFalse(plan.active)

    def test_missing_end_is_withheld(self):
        plan = plan_complete_adoption(events(), (), False, 0, 415)
        self.assertFalse(plan.active)

    def test_clean_snapshot_digest_is_stable(self):
        left = plan_complete_adoption(events(), (), True, 0, 419)
        right = plan_complete_adoption(tuple(reversed(events())), (), True, 0, 419)
        self.assertEqual(left.evidence_digest, right.evidence_digest)

    def test_fault_plan_keeps_suffix_repair(self):
        plan = plan_complete_adoption(
            events(), (FaultFact(137, 279, "crc-mismatch"),), True, 0, 419
        )
        self.assertEqual(plan.repair.ranges[0].start, 137)
        self.assertEqual(plan.repair.ranges[0].end, 419)
