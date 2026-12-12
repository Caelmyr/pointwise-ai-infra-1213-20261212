import unittest

from auditpulse.adoption_policy import plan_complete_adoption
from auditpulse.framed_input import decode_chunks
from auditpulse.fixtures import sample_stream
from auditpulse.json_guard import guard_frames
from auditpulse.session_store import AuditSessionStore
from auditpulse.snapshot_lease import (
    lease_covers,
    lease_event_ids,
    lease_is_complete,
    open_lease,
    read_lease,
)


def events():
    data, _ = sample_stream(False)
    frames, _ = decode_chunks(data, 11)
    return guard_frames(frames).events


def publish_versions(store):
    items = events()
    first = plan_complete_adoption(items, (), True, 0, 419)
    store.publish("s", first)
    lease = open_lease(store, "s")
    second = plan_complete_adoption(items[:2], (), True, 0, 279)
    store.publish("s", second)
    return lease


class TestSnapshotLease(unittest.TestCase):
    def test_open_lease_reads_original_events(self):
        with AuditSessionStore() as store:
            lease = publish_versions(store)
            self.assertEqual(
                lease_event_ids(store, lease.lease_id),
                ("ev-101", "ev-102", "ev-103"),
            )

    def test_old_lease_does_not_follow_latest_snapshot(self):
        with AuditSessionStore() as store:
            lease = publish_versions(store)
            reread = read_lease(store, lease.lease_id)
            self.assertEqual(len(reread.events), 3)

    def test_new_lease_uses_latest_snapshot(self):
        with AuditSessionStore() as store:
            publish_versions(store)
            newer = open_lease(store, "s")
            self.assertEqual(len(newer.events), 2)

    def test_unknown_lease_is_rejected(self):
        with AuditSessionStore() as store:
            with self.assertRaises(Exception):
                read_lease(store, "missing")

    def test_lease_completeness_is_explicit(self):
        with AuditSessionStore() as store:
            lease = publish_versions(store)
            self.assertTrue(lease_is_complete(store, lease.lease_id))

    def test_lease_membership_can_be_checked(self):
        with AuditSessionStore() as store:
            lease = publish_versions(store)
            self.assertTrue(lease_covers(store, lease.lease_id, "ev-103"))
            self.assertFalse(lease_covers(store, lease.lease_id, "ev-999"))
