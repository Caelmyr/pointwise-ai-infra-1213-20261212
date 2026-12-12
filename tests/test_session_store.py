from pathlib import Path
import tempfile
import unittest

from auditpulse.adoption_policy import plan_complete_adoption
from auditpulse.framed_input import FaultFact, decode_chunks
from auditpulse.fixtures import sample_stream
from auditpulse.json_guard import guard_frames
from auditpulse.session_store import AuditSessionStore, StoreError


def parsed_events():
    data, _ = sample_stream(False)
    frames, _ = decode_chunks(data, 9)
    return frames, guard_frames(frames).events


class TestSessionStore(unittest.TestCase):
    def test_checkpoint_survives_reopen(self):
        with tempfile.TemporaryDirectory() as folder:
            path = str(Path(folder) / "audit.db")
            with AuditSessionStore(path) as store:
                store.checkpoint("s", b"R\x00", 5, True, False, False, (), (), ())
            with AuditSessionStore(path) as reopened:
                state = reopened.state("s")
                self.assertEqual(state.pending, b"R\x00")
                self.assertEqual(state.position, 5)

    def test_frames_faults_and_events_are_queryable(self):
        frames, events = parsed_events()
        with AuditSessionStore() as store:
            store.checkpoint("s", b"", 419, True, True, False, frames,
                             (FaultFact(10, 20, "test"),), events)
            self.assertEqual(len(store.frames("s")), 3)
            self.assertEqual(len(store.faults("s")), 1)
            self.assertEqual(len(store.events("s")), 3)

    def test_complete_snapshot_roundtrips(self):
        _, events = parsed_events()
        plan = plan_complete_adoption(events, (), True, 0, 419)
        with AuditSessionStore() as store:
            record = store.publish("s", plan)
            reopened = store.snapshot(record.generation)
            self.assertEqual([item.event_id for item in reopened.events],
                             ["ev-101", "ev-102", "ev-103"])

    def test_same_snapshot_digest_is_idempotent(self):
        _, events = parsed_events()
        plan = plan_complete_adoption(events, (), True, 0, 419)
        with AuditSessionStore() as store:
            first = store.publish("s", plan)
            second = store.publish("s", plan)
            self.assertEqual(first.generation, second.generation)

    def test_old_lease_keeps_old_generation(self):
        _, events = parsed_events()
        plan = plan_complete_adoption(events, (), True, 0, 419)
        with AuditSessionStore() as store:
            first = store.publish("s", plan)
            lease = store.create_lease("s")
            other = plan_complete_adoption(events[:2], (), True, 0, 300)
            store.publish("s", other)
            self.assertEqual(store.lease(lease.lease_id).generation, first.generation)

    def test_summary_reports_current_counts(self):
        frames, events = parsed_events()
        with AuditSessionStore() as store:
            store.checkpoint("s", b"", 419, True, True, False, frames, (), events)
            summary = store.summary("s")
            self.assertEqual(summary["event_count"], 3)
            self.assertEqual(summary["frame_count"], 3)

    def test_unknown_snapshot_is_rejected(self):
        with AuditSessionStore() as store:
            with self.assertRaises(StoreError):
                store.snapshot(999)

    def test_snapshot_event_content_is_preserved(self):
        _, events = parsed_events()
        plan = plan_complete_adoption(events, (), True, 0, 419)
        with AuditSessionStore() as store:
            snapshot = store.publish("s", plan)
            self.assertIn("🔎", snapshot.events[0].detail)
