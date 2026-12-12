import unittest

from auditpulse.event_reconcile import current_events, reconcile_events
from auditpulse.json_guard import AuditEvent


def event(event_id="ev-1", revision=1, detail="ok", start=0):
    canonical = f'{{"detail":"{detail}","event_id":"{event_id}","revision":{revision}}}'
    return AuditEvent(
        event_id, revision, "actor", "write", "resource", detail,
        start, start + 10, start + 9, start + 10, f"raw-{detail}", canonical,
    )


class TestEventReconcile(unittest.TestCase):
    def test_new_event_is_inserted(self):
        result = reconcile_events([event()])
        self.assertEqual(len(result.inserted), 1)

    def test_exact_replay_is_ignored(self):
        first = reconcile_events([event()])
        second = reconcile_events([event()], first.inserted)
        self.assertEqual(len(second.replayed), 1)
        self.assertEqual(second.inserted, ())

    def test_same_revision_conflict_is_fault(self):
        result = reconcile_events([event(detail="other")], [event(detail="first")])
        self.assertEqual(result.conflicts[0].reason, "conflicting-event:ev-1:1")

    def test_new_revision_replaces_current_view(self):
        result = reconcile_events([event(revision=2)])
        current = current_events([*result.inserted, event(revision=1)])
        self.assertEqual(current[0].revision, 2)

    def test_current_order_is_deterministic(self):
        current = current_events([event("z"), event("a")])
        self.assertEqual([item.event_id for item in current], ["a", "z"])

    def test_conflict_keeps_original_range(self):
        result = reconcile_events([event(detail="other", start=90)], [event(detail="first")])
        self.assertEqual((result.conflicts[0].start, result.conflicts[0].end), (90, 100))
