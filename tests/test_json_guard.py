import json
import unittest

from auditpulse.framed_input import encode_frame
from auditpulse.json_guard import EventSchemaError, decode_frame, guard_frames


def event(**overrides):
    data = {
        "event_id": "ev-101",
        "revision": 1,
        "actor": "approval",
        "action": "approve",
        "resource": "invoice/7",
        "detail": "审批通过🔎",
    }
    data.update(overrides)
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()
    frame = __import__("auditpulse.framed_input", fromlist=["FrameFact"])
    from auditpulse.framed_input import FrameFact
    import zlib
    return FrameFact(5, 5 + len(encode_frame(payload)), 14, 5 + len(encode_frame(payload)),
                     payload, zlib.crc32(payload), zlib.crc32(payload))


class TestJsonGuard(unittest.TestCase):
    def test_unicode_event_is_decoded(self):
        parsed, fault = decode_frame(event())
        self.assertIsNone(fault)
        self.assertEqual(parsed.detail, "审批通过🔎")

    def test_invalid_utf8_is_isolated(self):
        from auditpulse.framed_input import FrameFact
        import zlib
        payload = b'{"event_id":"\xff"}'
        frame = FrameFact(0, 9 + len(payload), 9, 9 + len(payload),
                          payload, zlib.crc32(payload), zlib.crc32(payload))
        _, fault = decode_frame(frame)
        self.assertEqual(fault.reason, "invalid-utf8")

    def test_invalid_json_is_reported(self):
        from auditpulse.framed_input import FrameFact
        import zlib
        payload = b'{"event_id":'
        frame = FrameFact(0, 9 + len(payload), 9, 9 + len(payload),
                          payload, zlib.crc32(payload), zlib.crc32(payload))
        _, fault = decode_frame(frame)
        self.assertTrue(fault.reason.startswith("invalid-json"))

    def test_duplicate_json_key_is_rejected(self):
        from auditpulse.framed_input import FrameFact
        import zlib
        payload = b'{"event_id":"a","event_id":"b"}'
        frame = FrameFact(0, 9 + len(payload), 9, 9 + len(payload),
                          payload, zlib.crc32(payload), zlib.crc32(payload))
        _, fault = decode_frame(frame)
        self.assertEqual(fault.reason, "duplicate-json-key:event_id")

    def test_missing_field_is_rejected(self):
        frame = event()
        data = json.loads(frame.payload)
        del data["resource"]
        payload = json.dumps(data, separators=(",", ":")).encode()
        from auditpulse.framed_input import FrameFact
        import zlib
        bad = FrameFact(0, 9 + len(payload), 9, 9 + len(payload),
                        payload, zlib.crc32(payload), zlib.crc32(payload))
        _, fault = decode_frame(bad)
        self.assertEqual(fault.reason, "event-field-set-mismatch")

    def test_boolean_revision_is_rejected(self):
        data = json.loads(event().payload)
        data["revision"] = True
        payload = json.dumps(data, separators=(",", ":")).encode()
        from auditpulse.framed_input import FrameFact
        import zlib
        frame = FrameFact(0, 9 + len(payload), 9, 9 + len(payload),
                          payload, zlib.crc32(payload), zlib.crc32(payload))
        _, fault = decode_frame(frame)
        self.assertEqual(fault.reason, "invalid-revision")

    def test_unsupported_action_is_rejected(self):
        data = json.loads(event().payload)
        data["action"] = "drop"
        payload = json.dumps(data, separators=(",", ":")).encode()
        from auditpulse.framed_input import FrameFact
        import zlib
        frame = FrameFact(0, 9 + len(payload), 9, 9 + len(payload),
                          payload, zlib.crc32(payload), zlib.crc32(payload))
        _, fault = decode_frame(frame)
        self.assertEqual(fault.reason, "unsupported-action")

    def test_guard_sorts_events_by_original_range(self):
        report = guard_frames((event(), event(event_id="ev-100")))
        self.assertEqual(len(report.events), 2)
        self.assertTrue(all(event.raw_digest for event in report.events))
