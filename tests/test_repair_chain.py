import base64
import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from auditpulse.__main__ import main as cli_main
from auditpulse.fixtures import build_stream, sample_stream
from auditpulse.framed_input import END_MARKER, MAGIC, encode_frame
from auditpulse.http_api import handle_api
from auditpulse.repair_verify import run_repair_verification
from auditpulse.session_store import RepairError
from auditpulse.workbench import Workbench


CLEAN, CLEAN_RANGES = sample_stream(False)
BROKEN, BROKEN_RANGES = sample_stream(True)
GAP_START, GAP_END = 137, 279
GAP_RANGE = (GAP_START, GAP_END)
REPAIR_BYTES = CLEAN[GAP_START:GAP_END]
REPAIR_B64 = base64.b64encode(REPAIR_BYTES).decode("ascii")


def api(workbench, method, path, body=None):
    return handle_api(workbench, method, path, body or {})


class TestGapPatchChain(unittest.TestCase):
    def setUp(self):
        self.wb = Workbench(":memory:")
        self.addCleanup(self.wb.close)
        self.wb.start("gap", policy="patch")
        self.wb.feed("gap", BROKEN, 7)
        # First round: the gap-patch policy publishes the active partial view.
        self.first_publish = self.wb.publish("gap")

    def test_sample_offsets_match_contract(self):
        self.assertEqual(CLEAN_RANGES, ((5, 137), (137, 279), (279, 415)))
        self.assertEqual(len(CLEAN), 419)
        self.assertEqual(BROKEN[145] ^ CLEAN[145], 0xFF)

    def test_first_publish_is_partial_with_exact_gap_and_good_events(self):
        result = self.wb.publish("gap")
        self.assertEqual(result["strategy"], "patch")
        plan = result["plan"]
        self.assertEqual(plan["mode"], "gap-patch")
        self.assertTrue(plan["active"])
        self.assertFalse(plan["complete"])
        self.assertEqual([(g["start"], g["end"]) for g in plan["gaps"]],
                         [(GAP_START, GAP_END)])
        snapshot = result["snapshot"]
        self.assertIsNotNone(snapshot)
        self.assertEqual(snapshot["generation"], 1)
        self.assertFalse(snapshot["complete"])
        self.assertEqual([e["event_id"] for e in snapshot["events"]],
                         ["ev-101", "ev-103"])
        self.assertEqual(
            [(r["start"], r["end"]) for r in plan["repair"]["ranges"]],
            [(GAP_START, GAP_END)],
        )
        self.assertEqual(plan["repair"]["total_bytes"], GAP_END - GAP_START)

    def test_status_reports_targeted_gap_and_legacy_suffix(self):
        status = self.wb.status("gap")
        self.assertEqual(status["policy"], "patch")
        self.assertEqual([(g["start"], g["end"]) for g in status["gaps"]],
                         [(GAP_START, GAP_END)])
        self.assertEqual(
            [(r["start"], r["end"]) for r in status["gap_repair"]["ranges"]],
            [(GAP_START, GAP_END)],
        )
        # The baseline suffix view still starts at the first fault and runs to
        # the observed stream position (batch-retain comparison range).
        self.assertEqual(
            [(r["start"], r["end"]) for r in status["repair"]["ranges"]],
            [(137, 419)],
        )

    def test_partial_lease_exposes_events_and_gap_but_not_missing_event(self):
        lease = self.wb.lease("gap")
        view = self.wb.read_lease(lease["lease_id"])
        self.assertEqual(view["generation"], 1)
        self.assertFalse(view["complete"])
        self.assertEqual([e["event_id"] for e in view["events"]],
                         ["ev-101", "ev-103"])
        self.assertEqual([(g["start"], g["end"]) for g in view["gaps"]],
                         [(GAP_START, GAP_END)])
        # Repeated reads are byte-for-byte stable.
        self.assertEqual(self.wb.read_lease(lease["lease_id"]), view)

    def test_repair_then_publish_completes_and_old_lease_stays_partial(self):
        lease = self.wb.lease("gap")
        old_view = self.wb.read_lease(lease["lease_id"])

        result = self.wb.repair("gap", GAP_START, GAP_END, REPAIR_BYTES)
        self.assertTrue(result["applied"])
        self.assertFalse(result["idempotent"])
        self.assertEqual([e["event_id"] for e in result["inserted"]], ["ev-102"])
        self.assertEqual(result["repair"]["length"], 142)

        # Identical range + bytes is idempotent and adds nothing.
        again = self.wb.repair("gap", GAP_START, GAP_END, REPAIR_BYTES)
        self.assertTrue(again["idempotent"])
        self.assertFalse(again["applied"])

        completed = self.wb.publish("gap")
        snap2 = completed["snapshot"]
        self.assertEqual(snap2["generation"], 2)
        self.assertTrue(snap2["complete"])
        self.assertEqual(snap2["gaps"], [])
        self.assertEqual([e["event_id"] for e in snap2["events"]],
                         ["ev-101", "ev-102", "ev-103"])
        ev102 = next(e for e in snap2["events"] if e["event_id"] == "ev-102")
        self.assertEqual(ev102["frame_start"], 137)
        self.assertEqual(ev102["frame_end"], 279)
        self.assertEqual(ev102["detail"], '引号"与换行\\n保持')

        # The old partial lease is never backfilled by the complete snapshot.
        frozen = self.wb.read_lease(lease["lease_id"])
        self.assertEqual(frozen["generation"], 1)
        self.assertFalse(frozen["complete"])
        self.assertEqual([e["event_id"] for e in frozen["events"]],
                         ["ev-101", "ev-103"])
        self.assertEqual([(g["start"], g["end"]) for g in frozen["gaps"]],
                         [(GAP_START, GAP_END)])
        self.assertEqual(frozen, old_view)

        new_lease = self.wb.lease("gap")
        new_view = self.wb.read_lease(new_lease["lease_id"])
        self.assertEqual(new_view["generation"], 2)
        self.assertEqual([e["event_id"] for e in new_view["events"]],
                         ["ev-101", "ev-102", "ev-103"])

    def test_same_range_different_bytes_is_rejected(self):
        self.wb.repair("gap", GAP_START, GAP_END, REPAIR_BYTES)
        tampered = REPAIR_BYTES[1:] + REPAIR_BYTES[:1]
        with self.assertRaises(RepairError) as ctx:
            self.wb.repair("gap", GAP_START, GAP_END, tampered)
        self.assertEqual(ctx.exception.code, "repair-range-conflict")
        self.assertEqual(ctx.exception.status, 409)
        record = self.wb.store.repair_record("gap", GAP_START, GAP_END)
        self.assertEqual(record.data, REPAIR_BYTES)

    def test_overlapping_ranges_are_rejected(self):
        self.wb.repair("gap", GAP_START, GAP_END, REPAIR_BYTES)
        with self.assertRaises(RepairError) as ctx:
            self.wb.repair("gap", 137, 280, CLEAN[137:280])
        self.assertEqual(ctx.exception.code, "repair-range-overlap")
        with self.assertRaises(RepairError) as ctx2:
            self.wb.repair("gap", 200, 300, CLEAN[200:300])
        self.assertEqual(ctx2.exception.code, "repair-range-overlap")
        # The exact range still has exactly one immutable record.
        self.assertEqual(len(self.wb.store.repair_records("gap")), 1)

    def test_length_mismatch_is_rejected_before_storage(self):
        with self.assertRaises(RepairError) as ctx:
            self.wb.repair("gap", GAP_START, GAP_END, b"\x00" * 10)
        self.assertEqual(ctx.exception.code, "repair-length-mismatch")
        self.assertEqual(self.wb.store.repair_records("gap"), ())

    def test_bad_crc_repair_bytes_are_rejected(self):
        bad_crc_frame = BROKEN[GAP_START:GAP_END]
        with self.assertRaises(RepairError) as ctx:
            self.wb.repair("gap", GAP_START, GAP_END, bad_crc_frame)
        self.assertEqual(ctx.exception.code, "repair-span-invalid")
        self.assertIn("crc-mismatch", ctx.exception.detail)
        self.assertEqual(self.wb.store.repair_records("gap"), ())
        status = self.wb.status("gap")
        self.assertEqual([(g["start"], g["end"]) for g in status["gaps"]],
                         [(GAP_START, GAP_END)])

    def test_truncated_repair_span_is_rejected(self):
        with self.assertRaises(RepairError) as ctx:
            self.wb.repair("gap", GAP_START, 200, CLEAN[GAP_START:200])
        self.assertEqual(ctx.exception.code, "repair-span-invalid")

    def test_unknown_session_repair_is_404(self):
        with self.assertRaises(RepairError) as ctx:
            self.wb.repair("nope", 0, 5, MAGIC)
        self.assertEqual(ctx.exception.status, 404)


class TestRepairRestart(unittest.TestCase):
    def test_repair_and_leases_survive_process_reopen(self):
        with tempfile.TemporaryDirectory() as folder:
            db_path = str(Path(folder) / "repair.db")
            with Workbench(db_path) as first:
                first.start("gap", policy="patch")
                first.feed("gap", BROKEN, 1)
                first.publish("gap")
                lease_id = first.lease("gap")["lease_id"]
                first.repair("gap", GAP_START, GAP_END, REPAIR_BYTES)
            with Workbench(db_path) as second:
                status = second.status("gap")
                self.assertEqual(status["repair_count"], 1)
                self.assertEqual(status["gaps"], [])
                old = second.read_lease(lease_id)
                self.assertEqual(old["generation"], 1)
                self.assertEqual([e["event_id"] for e in old["events"]],
                                 ["ev-101", "ev-103"])
                self.assertEqual([(g["start"], g["end"]) for g in old["gaps"]],
                                 [GAP_RANGE])
                done = second.publish("gap")
                self.assertEqual(done["snapshot"]["generation"], 2)
                self.assertEqual(done["snapshot"]["complete"], True)
                new_lease = second.lease("gap")
                new_view = second.read_lease(new_lease["lease_id"])
                self.assertEqual(new_view["generation"], 2)
                self.assertEqual([e["event_id"] for e in new_view["events"]],
                                 ["ev-101", "ev-102", "ev-103"])
            with Workbench(db_path) as third:
                self.assertEqual(
                    [s["generation"] for s in third.snapshots("gap")], [1, 2])
                self.assertEqual(third.read_lease(lease_id)["generation"], 1)


class TestDefaultRetainStrategy(unittest.TestCase):
    def test_default_publish_still_withholds_broken_stream(self):
        with Workbench(":memory:") as wb:
            wb.start("retain")
            wb.feed("retain", BROKEN, 7)
            result = wb.publish("retain")
            self.assertIsNone(result["snapshot"])
            self.assertEqual(result["plan"]["mode"], "withheld")
            self.assertEqual(
                [(r["start"], r["end"]) for r in result["plan"]["repair"]["ranges"]],
                [(137, 419)],
            )
            with self.assertRaises(Exception):
                wb.lease("retain")

    def test_exact_repair_unblocks_default_publish(self):
        with Workbench(":memory:") as wb:
            wb.start("retain")
            wb.feed("retain", BROKEN, 7)
            wb.publish("retain")
            wb.repair("retain", GAP_START, GAP_END, REPAIR_BYTES)
            done = wb.publish("retain")
            self.assertIsNotNone(done["snapshot"])
            self.assertTrue(done["snapshot"]["complete"])
            self.assertEqual(done["snapshot"]["gaps"], [])
            self.assertEqual(
                [e["event_id"] for e in done["snapshot"]["events"]],
                ["ev-101", "ev-102", "ev-103"],
            )

    def test_retain_suffix_range_repairs_two_frames_and_end(self):
        with Workbench(":memory:") as wb:
            wb.start("suffix")
            wb.feed("suffix", BROKEN, 7)
            suffix = CLEAN[137:419]
            result = wb.repair("suffix", 137, 419, suffix)
            self.assertTrue(result["applied"])
            self.assertTrue(result["repair"]["ended"])
            self.assertEqual([e["event_id"] for e in result["inserted"]], ["ev-102"])
            self.assertEqual(result["replayed"], 1)
            done = wb.publish("suffix")
            self.assertEqual(len(done["snapshot"]["events"]), 3)


class TestRepairConflictIdentity(unittest.TestCase):
    def test_same_identity_different_content_in_repair_is_rejected(self):
        def payload(detail):
            return json.dumps({
                "event_id": "ev-dup", "revision": 1, "actor": "a",
                "action": "write", "resource": "r", "detail": detail,
            }, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

        p1, p2 = payload("first-content"), payload("second-content-different")
        clean, ranges = build_stream([p1, p2])
        broken, _ = build_stream([p1, p2], corrupt_index=1)
        bad_start, bad_end = ranges[1]
        with Workbench(":memory:") as wb:
            wb.start("conflict", policy="patch")
            wb.feed("conflict", broken, 11)
            first = wb.publish("conflict")
            self.assertEqual(
                [e["event_id"] for e in first["snapshot"]["events"]], ["ev-dup"])
            with self.assertRaises(RepairError) as ctx:
                wb.repair("conflict", bad_start, bad_end,
                          clean[bad_start:bad_end])
            self.assertEqual(ctx.exception.code, "event-revision-conflict")
            self.assertEqual(ctx.exception.status, 409)
            self.assertEqual(wb.store.repair_records("conflict"), ())
            current = wb.status("conflict")["current_events"]
            self.assertEqual(current[0]["detail"], "first-content")


class TestRepairHttpAndCli(unittest.TestCase):
    def test_http_repair_contract_and_route(self):
        with Workbench(":memory:") as wb:
            status, routes = api(wb, "GET", "/routes")
            self.assertEqual(status, 200)
            self.assertIn(
                {"method": "POST", "path": "/v1/streams/repair"}, routes["routes"])

            status, body = api(wb, "POST", "/v1/streams/start",
                              {"session_id": "http-gap", "policy": "patch"})
            self.assertEqual(status, 200)
            self.assertEqual(body["policy"], "patch")

            status, fed = api(wb, "POST", "/v1/streams/chunk", {
                "session_id": "http-gap",
                "data_b64": base64.b64encode(BROKEN).decode(),
                "chunk_width": 1,
            })
            self.assertEqual(status, 200)
            self.assertEqual(len(fed["inserted"]), 2)

            status, published = api(wb, "POST", "/v1/streams/publish",
                                    {"session_id": "http-gap"})
            self.assertEqual(status, 200)
            self.assertFalse(published["snapshot"]["complete"])
            self.assertEqual(published["snapshot"]["gaps"][0]["start"], 137)

            status, repaired = api(wb, "POST", "/v1/streams/repair", {
                "session_id": "http-gap", "start": 137, "end": 279,
                "data_b64": REPAIR_B64,
            })
            self.assertEqual(status, 200, repaired)
            self.assertTrue(repaired["applied"])

            status, idem = api(wb, "POST", "/v1/streams/repair", {
                "session_id": "http-gap", "start": 137, "end": 279,
                "data_b64": REPAIR_B64,
            })
            self.assertEqual(status, 200)
            self.assertTrue(idem["idempotent"])

            status, conflict = api(wb, "POST", "/v1/streams/repair", {
                "session_id": "http-gap", "start": 137, "end": 279,
                "data_b64": base64.b64encode(REPAIR_BYTES[1:] + REPAIR_BYTES[:1]).decode(),
            })
            self.assertEqual(status, 409)
            self.assertEqual(conflict["error"], "repair-range-conflict")

            status, mismatch = api(wb, "POST", "/v1/streams/repair", {
                "session_id": "http-gap", "start": 137, "end": 279,
                "data_b64": base64.b64encode(b"x" * 5).decode(),
            })
            self.assertEqual(status, 400)
            self.assertEqual(mismatch["error"], "repair-length-mismatch")

            status, bad_b64 = api(wb, "POST", "/v1/streams/repair", {
                "session_id": "http-gap", "start": 137, "end": 279,
                "data_b64": "not base64!!",
            })
            self.assertEqual(status, 400)
            self.assertEqual(bad_b64["error"], "invalid-base64")

            status, done = api(wb, "POST", "/v1/streams/publish",
                               {"session_id": "http-gap"})
            self.assertEqual(status, 200)
            self.assertEqual(done["snapshot"]["event_count"], 3)

            status, leased = api(wb, "POST", "/v1/leases",
                                 {"session_id": "http-gap"})
            self.assertEqual(status, 200)
            lease_id = leased["lease_id"]
            status, view = api(wb, "GET", f"/v1/leases?lease_id={lease_id}")
            self.assertEqual(status, 200)
            self.assertEqual([e["event_id"] for e in view["events"]],
                             ["ev-101", "ev-102", "ev-103"])

    def test_cli_repair_command_uses_same_logic(self):
        with tempfile.TemporaryDirectory() as folder:
            db_path = Path(folder) / "cli.db"
            frame_path = Path(folder) / "ev102.frame"
            frame_path.write_bytes(REPAIR_BYTES)
            with Workbench(str(db_path)) as wb:
                wb.start("cli-gap", policy="patch")
                wb.feed("cli-gap", BROKEN, 7)
                wb.publish("cli-gap")
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                code = cli_main([
                    "--db", str(db_path), "repair",
                    "--session-id", "cli-gap",
                    "--start", "137", "--end", "279",
                    "--data-file", str(frame_path),
                ])
            self.assertEqual(code, 0)
            payload = json.loads(buf.getvalue())
            self.assertTrue(payload["applied"])
            self.assertEqual(payload["repair"]["start"], 137)
            self.assertEqual(payload["repair"]["end"], 279)
            with Workbench(str(db_path)) as wb:
                done = wb.publish("cli-gap")
                self.assertEqual(done["snapshot"]["event_count"], 3)

    def test_cli_verify_repair_matrix_passes(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = cli_main(["verify-repair"])
        self.assertEqual(code, 0, buf.getvalue()[-2000:])


class TestVerificationMatrix(unittest.TestCase):
    def test_matrix_report_is_all_green(self):
        report = run_repair_verification()
        self.assertTrue(report["ok"], msg=json.dumps(report["summary"], indent=2))
        self.assertGreaterEqual(report["summary"]["total_checks"], 40)


class TestDemoGapSection(unittest.TestCase):
    def test_demo_payload_includes_selected_gap_patch_chain(self):
        from auditpulse.__main__ import demo_payload

        with Workbench(":memory:") as wb:
            result = demo_payload(wb)
        gp = result["gap_patch"]
        self.assertEqual(gp["policy"], "patch")
        self.assertFalse(gp["first_complete"])
        self.assertEqual(gp["first_events"], ["ev-101", "ev-103"])
        self.assertEqual(gp["first_gaps"], [[137, 279]])
        self.assertEqual(gp["resume_ranges"], [[137, 279]])
        self.assertTrue(gp["repair_applied"])
        self.assertEqual(gp["repair_inserted"], ["ev-102"])
        self.assertTrue(gp["resend_idempotent"])
        self.assertTrue(gp["complete_complete"])
        self.assertEqual(gp["complete_events"],
                         ["ev-101", "ev-102", "ev-103"])
        self.assertEqual(gp["complete_gaps"], [])
        self.assertEqual(gp["complete_generation"], gp["first_generation"] + 1)
        frozen = gp["partial_lease_after_completion"]
        self.assertEqual(frozen["generation"], gp["first_generation"])
        self.assertFalse(frozen["complete"])
        self.assertEqual(frozen["events"], ["ev-101", "ev-103"])
        self.assertEqual(frozen["gaps"], [[137, 279]])
        self.assertEqual(gp["complete_lease_events"],
                         ["ev-101", "ev-102", "ev-103"])


if __name__ == "__main__":
    unittest.main()
