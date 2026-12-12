import base64
from pathlib import Path
import tempfile
import unittest

from auditpulse.fixtures import sample_stream
from auditpulse.http_api import handle_api
from auditpulse.replay import replay_probe
from auditpulse.workbench import Workbench
from auditpulse.__main__ import demo_payload


class TestWorkbench(unittest.TestCase):
    def test_clean_demo_publishes_and_leases(self):
        with Workbench() as workbench:
            result = demo_payload(workbench)
            self.assertTrue(result["clean"]["published"])
            self.assertEqual(result["clean"]["lease_events"],
                             ["ev-101", "ev-102", "ev-103"])

    def test_broken_demo_is_withheld(self):
        with Workbench() as workbench:
            result = demo_payload(workbench)
            self.assertTrue(result["broken"]["withheld"])
            self.assertEqual(result["broken"]["faults"][0]["reason"], "crc-mismatch")

    def test_half_frame_survives_process_reopen(self):
        data, _ = sample_stream(False)
        cut = data.index("审".encode("utf-8")) + 1
        with tempfile.TemporaryDirectory() as folder:
            path = str(Path(folder) / "audit.db")
            with Workbench(path) as first:
                first.start("restart")
                first.feed("restart", data[:cut], 5)
            with Workbench(path) as second:
                second.feed("restart", data[cut:], 7)
                published = second.publish("restart")
                self.assertIsNotNone(published["snapshot"])
                self.assertEqual(published["snapshot"]["event_count"], 3)

    def test_http_health_and_routes(self):
        with Workbench() as workbench:
            status, health = handle_api(workbench, "GET", "/healthz")
            _, routes = handle_api(workbench, "GET", "/routes")
            self.assertEqual(status, 200)
            self.assertEqual(health["service"], "auditpulse")
            self.assertGreaterEqual(len(routes["routes"]), 5)

    def test_http_chunk_uses_base64_and_publishes(self):
        data, _ = sample_stream(False)
        with Workbench() as workbench:
            handle_api(workbench, "POST", "/v1/streams/start", {"session_id": "http"})
            status, fed = handle_api(workbench, "POST", "/v1/streams/chunk", {
                "session_id": "http",
                "data_b64": base64.b64encode(data).decode(),
                "chunk_width": 1,
            })
            self.assertEqual(status, 200)
            self.assertEqual(len(fed["inserted"]), 3)
            _, published = handle_api(workbench, "POST", "/v1/streams/publish", {
                "session_id": "http"
            })
            self.assertIsNotNone(published["snapshot"])

    def test_replay_probe_covers_utf8_restart(self):
        result = replay_probe(seed=23, turns=20)
        self.assertTrue(result["all_checks"])
