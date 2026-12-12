"""Deterministic acceptance matrix for the gap-patch repair chain.

Runs entirely against the same ``Workbench`` business logic used by the HTTP
adapter and the CLI ``repair`` command, including a file-backed database
reopened between phases to prove restart durability. Returns a structured
report; ``scripts/verify_repair.py`` and ``auditpulse verify-repair`` print it.
"""
from __future__ import annotations

import base64
import hashlib
import json
import tempfile
from pathlib import Path
from typing import Any

from .fixtures import build_stream, sample_events, sample_stream
from .session_store import RepairError
from .workbench import Workbench


SAMPLE_RANGES = ((5, 137), (137, 279), (279, 415))
GAP_RANGE = (137, 279)
STREAM_END = 419


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _ids(payload: dict[str, Any]) -> list[str]:
    return [event["event_id"] for event in payload["events"]]


def _gap_pairs(payload: dict[str, Any]) -> list[tuple[int, int]]:
    return [(gap["start"], gap["end"]) for gap in payload["gaps"]]


def _build_revision_chain() -> tuple[bytes, tuple[tuple[int, int], ...], bytes, list[dict]]:
    """Three frames; the middle (CRC-corrupted) frame carries ev-drift rev2."""
    events = sample_events()
    rev1 = dict(events[0])
    rev1["event_id"] = "ev-drift"
    rev1["revision"] = 1
    rev1["detail"] = "revision-one"
    rev2 = dict(events[1])
    rev2["event_id"] = "ev-drift"
    rev2["revision"] = 2
    rev2["detail"] = "revision-two-内容"
    keep = dict(events[2])
    keep["event_id"] = "ev-keep"
    payloads = [
        json.dumps(rev1, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        json.dumps(rev2, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        json.dumps(keep, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
    ]
    clean, ranges = build_stream(payloads)
    broken, _ = build_stream(payloads, corrupt_index=1)
    return broken, ranges, clean, [rev1, rev2, keep]


def run_repair_verification() -> dict[str, Any]:
    checks: dict[str, bool] = {}
    evidence: dict[str, Any] = {}

    def check(name: str, condition: bool, **detail: Any) -> bool:
        checks[name] = bool(condition)
        if detail:
            evidence[name] = detail
        return bool(condition)

    clean, clean_ranges = sample_stream(False)
    broken, broken_ranges = sample_stream(True)
    check("sample-ranges-match-spec",
          clean_ranges == SAMPLE_RANGES and len(clean) == STREAM_END,
          clean_ranges=list(clean_ranges), broken_ranges=list(broken_ranges))

    # ------------------------------------------------------------------
    # 1. Normal clean stream chain: feed (1-byte chunks), publish, lease.
    # ------------------------------------------------------------------
    with Workbench(":memory:") as wb:
        wb.start("clean-chain")
        fed = wb.feed("clean-chain", clean, 1)
        published = wb.publish("clean-chain")
        lease = wb.lease("clean-chain")
        read = wb.read_lease(lease["lease_id"])
        ev102 = next(e for e in read["events"] if e["event_id"] == "ev-102")
        ev103 = next(e for e in read["events"] if e["event_id"] == "ev-103")
        check("clean-feed-inserts-three", len(fed["inserted"]) == 3,
              inserted=[e["event_id"] for e in fed["inserted"]])
        check("clean-publish-complete-gen1",
              published["snapshot"] is not None
              and published["snapshot"]["complete"] is True
              and published["snapshot"]["generation"] == 1
              and _ids(published["snapshot"]) == ["ev-101", "ev-102", "ev-103"],
              generation=published["snapshot"]["generation"] if published["snapshot"] else None)
        check("clean-lease-reads-three", _ids(read) == ["ev-101", "ev-102", "ev-103"],
              lease_generation=read["generation"])
        check("clean-ev102-escapes-preserved",
              ev102["detail"] == '引号"与换行\\n保持'
              and ev102["frame_start"] == 137 and ev102["frame_end"] == 279,
              detail=ev102["detail"], range=[ev102["frame_start"], ev102["frame_end"]])
        check("clean-ev103-chinese-and-range",
              ev103["resource"] == "审计/策略"
              and ev103["frame_start"] == 279 and ev103["frame_end"] == 415,
              resource=ev103["resource"], range=[ev103["frame_start"], ev103["frame_end"]])
        clean_lease_id = lease["lease_id"]
        reread = wb.read_lease(clean_lease_id)
        check("clean-lease-repeat-read-stable", reread == read)

    # ------------------------------------------------------------------
    # 2. Chosen gap-patch strategy on the damaged sample, file-backed so the
    #    chain can be reopened between phases.
    # ------------------------------------------------------------------
    with tempfile.TemporaryDirectory() as folder:
        db_path = str(Path(folder) / "repair-audit.db")
        repair_bytes = clean[GAP_RANGE[0]:GAP_RANGE[1]]
        repair_b64 = base64.b64encode(repair_bytes).decode("ascii")

        with Workbench(db_path) as wb:
            wb.start("gap-chain", policy="patch")
            wb.feed("gap-chain", broken, 7)
            first = wb.publish("gap-chain")
            snap1 = first["snapshot"]
            check("gap-first-plan-mode", first["strategy"] == "patch"
                  and first["plan"]["mode"] == "gap-patch"
                  and first["plan"]["active"] is True
                  and first["plan"]["complete"] is False)
            check("gap-partial-snapshot-events",
                  snap1 is not None and snap1["generation"] == 1
                  and snap1["complete"] is False
                  and _ids(snap1) == ["ev-101", "ev-103"],
                  events=_ids(snap1) if snap1 else None)
            check("gap-partial-snapshot-reports-exact-gap",
                  _gap_pairs(snap1) == [GAP_RANGE],
                  gaps=snap1["gaps"] if snap1 else None)
            lease1 = wb.lease("gap-chain")
            lease1_view = wb.read_lease(lease1["lease_id"])
            check("gap-partial-lease-shows-events-and-gap",
                  lease1_view["generation"] == 1
                  and lease1_view["complete"] is False
                  and _ids(lease1_view) == ["ev-101", "ev-103"]
                  and _gap_pairs(lease1_view) == [GAP_RANGE],
                  lease=lease1_view)
            lease1_reread = wb.read_lease(lease1["lease_id"])
            check("gap-partial-lease-repeat-stable", lease1_reread == lease1_view)

            status_before = wb.status("gap-chain")
            targeted_pairs = [
                (r["start"], r["end"]) for r in status_before["gap_repair"]["ranges"]
            ]
            check("gap-targeted-resume-is-exact-range",
                  targeted_pairs == [GAP_RANGE]
                  and status_before["gap_repair"]["total_bytes"] == 142,
                  gap_repair=status_before["gap_repair"],
                  legacy_suffix=status_before["repair"])

            # Successful precise repair.
            applied = wb.repair("gap-chain", *GAP_RANGE, repair_bytes)
            check("gap-repair-applied-ev102",
                  applied["applied"] is True and applied["idempotent"] is False
                  and [e["event_id"] for e in applied["inserted"]] == ["ev-102"]
                  and applied["repair"]["data_sha256"] == _sha256(repair_bytes),
                  repair=applied["repair"])
            # Same range + same bytes is idempotent.
            again = wb.repair("gap-chain", *GAP_RANGE, repair_bytes)
            check("gap-repair-same-bytes-idempotent",
                  again["idempotent"] is True and again["applied"] is False)
            # Same range + different bytes is rejected, evidence untouched.
            conflict_detail = None
            try:
                wb.repair("gap-chain", *GAP_RANGE, repair_bytes[::-1]
                          if len(repair_bytes) % 2 else repair_bytes[1:] + repair_bytes[:1])
            except RepairError as exc:
                conflict_detail = {"code": exc.code, "status": exc.status}
            check("gap-repair-different-bytes-rejected",
                  conflict_detail == {"code": "repair-range-conflict", "status": 409},
                  rejected=conflict_detail)
            record = wb.store.repair_record("gap-chain", *GAP_RANGE)
            check("gap-repair-evidence-unchanged",
                  record is not None and record.data_sha256 == _sha256(repair_bytes))
            # Overlapping distinct ranges are rejected.
            overlap_detail = None
            try:
                wb.repair("gap-chain", 137, 280, clean[137:280])
            except RepairError as exc:
                overlap_detail = {"code": exc.code, "status": exc.status}
            check("gap-repair-overlap-rejected",
                  overlap_detail == {"code": "repair-range-overlap", "status": 409},
                  rejected=overlap_detail)
            overlap2 = None
            try:
                wb.repair("gap-chain", 200, 300, clean[200:300])
            except RepairError as exc:
                overlap2 = {"code": exc.code, "status": exc.status}
            check("gap-repair-overlap-interior-rejected",
                  overlap2 == {"code": "repair-range-overlap", "status": 409},
                  rejected=overlap2)
            lease1_id = lease1["lease_id"]

        # ------------------------------------------------------------
        # Reopen the database in a fresh Workbench (process restart).
        # ------------------------------------------------------------
        with Workbench(db_path) as reopened:
            status_after = reopened.status("gap-chain")
            check("restart-repair-record-survives",
                  status_after["repair_count"] == 1
                  and status_after["gaps"] == []
                  and status_after["gap_repair"]["ranges"] == [],
                  repairs=status_after["repairs"])
            old_lease = reopened.read_lease(lease1_id)
            check("restart-old-partial-lease-frozen",
                  old_lease["generation"] == 1 and old_lease["complete"] is False
                  and _ids(old_lease) == ["ev-101", "ev-103"]
                  and _gap_pairs(old_lease) == [GAP_RANGE])
            completed = reopened.publish("gap-chain")
            snap2 = completed["snapshot"]
            check("restart-publish-completes-three-events",
                  completed["plan"]["complete"] is True
                  and snap2["generation"] == 2 and snap2["complete"] is True
                  and snap2["gaps"] == []
                  and _ids(snap2) == ["ev-101", "ev-102", "ev-103"],
                  snapshot=snap2)
            # The legacy retain plan over covered faults reaches the same digest
            # and reuses the same complete generation.
            retain_publish = reopened.publish("gap-chain", strategy="retain")
            check("restart-retain-publish-agrees",
                  retain_publish["strategy"] == "retain"
                  and retain_publish["snapshot"]["generation"] == 2
                  and retain_publish["snapshot"]["complete"] is True)
            lease2 = reopened.lease("gap-chain")
            new_lease = reopened.read_lease(lease2["lease_id"])
            check("restart-new-lease-reads-complete",
                  new_lease["generation"] == 2 and new_lease["complete"] is True
                  and new_lease["gaps"] == []
                  and _ids(new_lease) == ["ev-101", "ev-102", "ev-103"],
                  lease_id=lease2["lease_id"])
            lease2_id = lease2["lease_id"]

        # Third open: every lease and snapshot still reads the same bytes.
        with Workbench(db_path) as third:
            again_old = third.read_lease(lease1_id)
            again_new = third.read_lease(lease2_id)
            gens = [s["generation"] for s in third.snapshots("gap-chain")]
            check("third-reopen-leases-unchanged",
                  again_old["generation"] == 1 and _gap_pairs(again_old) == [GAP_RANGE]
                  and _ids(again_old) == ["ev-101", "ev-103"]
                  and again_new["generation"] == 2 and _ids(again_new)
                  == ["ev-101", "ev-102", "ev-103"] and gens == [1, 2],
                  generations=gens)

    # ------------------------------------------------------------------
    # 3. Error comparisons on isolated sessions: bad CRC and length mismatch.
    # ------------------------------------------------------------------
    with Workbench(":memory:") as wb:
        wb.start("error-crc", policy="patch")
        wb.feed("error-crc", broken, 5)
        wb.publish("error-crc")
        crc_error = None
        try:
            wb.repair("error-crc", *GAP_RANGE, broken[137:279])
        except RepairError as exc:
            crc_error = {"code": exc.code, "status": exc.status, "detail": exc.detail}
        check("error-bad-crc-repair-rejected",
              crc_error is not None and crc_error["status"] == 400
              and crc_error["code"] == "repair-span-invalid"
              and "crc-mismatch" in crc_error["detail"],
              rejected=crc_error)
        error_status = wb.status("error-crc")
        check("error-bad-crc-no-evidence-pollution",
              wb.store.repair_records("error-crc") == ()
              and [event["event_id"] for event in error_status["current_events"]]
              == ["ev-101", "ev-103"]
              and _gap_pairs(error_status) == [GAP_RANGE])
        length_error = None
        try:
            wb.repair("error-crc", *GAP_RANGE, b"\x00" * 10)
        except RepairError as exc:
            length_error = {"code": exc.code, "status": exc.status}
        check("error-length-mismatch-rejected",
              length_error == {"code": "repair-length-mismatch", "status": 400},
              rejected=length_error)
        unknown = None
        try:
            wb.repair("missing-session", 0, 1, b"R")
        except RepairError as exc:
            unknown = {"code": exc.code, "status": exc.status}
        check("error-unknown-session-404",
              unknown == {"code": "unknown-session", "status": 404}, rejected=unknown)

    # ------------------------------------------------------------------
    # 4. Batch-retain strategy comparison: first round withholds; its exact
    #    suffix resume is [137,419); suffix repair then completes everything.
    # ------------------------------------------------------------------
    with Workbench(":memory:") as wb:
        wb.start("retain-chain")
        wb.feed("retain-chain", broken, 7)
        withheld = wb.publish("retain-chain")
        check("retain-first-round-withholds",
              withheld["snapshot"] is None
              and withheld["plan"]["mode"] == "withheld"
              and withheld["plan"]["active"] is False
              and [(r["start"], r["end"], r["unit"])
                    for r in withheld["plan"]["repair"]["ranges"]]
              == [(137, 419, "suffix")],
              plan_repair=withheld["plan"]["repair"])
        lease_blocked = False
        try:
            wb.lease("retain-chain")
        except Exception:
            lease_blocked = True
        check("retain-no-snapshot-means-no-lease", lease_blocked)
        suffix = clean[137:419]
        suffix_result = wb.repair("retain-chain", 137, 419, suffix)
        check("retain-suffix-repair-verifies-two-frames-plus-end",
              suffix_result["applied"] is True
              and [e["event_id"] for e in suffix_result["inserted"]] == ["ev-102"]
              and suffix_result["replayed"] == 1
              and suffix_result["repair"]["ended"] is True,
              repair=suffix_result["repair"])
        retained_done = wb.publish("retain-chain")
        check("retain-after-suffix-publishes-complete",
              retained_done["snapshot"] is not None
              and retained_done["snapshot"]["complete"] is True
              and retained_done["snapshot"]["gaps"] == []
              and _ids(retained_done["snapshot"]) == ["ev-101", "ev-102", "ev-103"])
        retain_lease = wb.lease("retain-chain")
        check("retain-lease-reads-all-three",
              _ids(wb.read_lease(retain_lease["lease_id"]))
              == ["ev-101", "ev-102", "ev-103"])

    # ------------------------------------------------------------------
    # 5. Lease boundary: partial lease vs genuinely newer revision, and the
    #    classic complete-snapshot -> revised-snapshot drift with duplicate
    #    leases bound to the old generation.
    # ------------------------------------------------------------------
    broken_rev, rev_ranges, clean_rev, rev_events = _build_revision_chain()
    rev_gap = rev_ranges[1]
    with Workbench(":memory:") as wb:
        wb.start("revision-drift", policy="patch")
        wb.feed("revision-drift", broken_rev, 13)
        partial = wb.publish("revision-drift")
        check("drift-partial-has-old-revision-and-gap",
              partial["snapshot"] is not None
              and _ids(partial["snapshot"]) == ["ev-drift", "ev-keep"]
              and _gap_pairs(partial["snapshot"]) == [rev_gap],
              gap=list(rev_gap))
        old_lease_id = wb.lease("revision-drift")["lease_id"]
        old_view = wb.read_lease(old_lease_id)
        old_drift = next(e for e in old_view["events"] if e["event_id"] == "ev-drift")
        check("drift-old-partial-lease-is-rev1",
              old_view["generation"] == 1 and old_drift["revision"] == 1
              and old_drift["detail"] == "revision-one"
              and _gap_pairs(old_view) == [rev_gap])
        wb.repair("revision-drift", *rev_gap, clean_rev[rev_gap[0]:rev_gap[1]])
        revised = wb.publish("revision-drift")
        new_lease_id = wb.lease("revision-drift")["lease_id"]
        new_view = wb.read_lease(new_lease_id)
        new_drift = next(e for e in new_view["events"] if e["event_id"] == "ev-drift")
        frozen_old = wb.read_lease(old_lease_id)
        frozen_drift = next(e for e in frozen_old["events"] if e["event_id"] == "ev-drift")
        check("drift-new-snapshot-is-rev2-complete",
              revised["snapshot"]["generation"] == 2
              and revised["snapshot"]["complete"] is True
              and new_view["generation"] == 2 and new_drift["revision"] == 2
              and new_drift["detail"] == "revision-two-内容"
              and _ids(new_view) == ["ev-drift", "ev-keep"])
        check("drift-old-partial-lease-not-backfilled",
              frozen_old["generation"] == 1 and frozen_old["complete"] is False
              and frozen_drift["revision"] == 1
              and frozen_drift["detail"] == "revision-one"
              and _gap_pairs(frozen_old) == [rev_gap])

    # Classic complete -> newer revision within one session, two duplicate
    # leases on generation 1, then a revised generation 2.
    with Workbench(":memory:") as wb:
        from auditpulse.adoption_policy import plan_complete_adoption
        from auditpulse.json_guard import AuditEvent

        def event_row(event_id: str, revision: int, detail: str) -> AuditEvent:
            return AuditEvent.from_payload({
                "event_id": event_id, "revision": revision,
                "actor": "approval", "action": "approve",
                "resource": "invoice/7", "detail": detail,
                "frame_start": 5, "frame_end": 137,
                "payload_start": 14, "payload_end": 137,
                "raw_digest": hashlib.sha256(detail.encode()).hexdigest(),
            })

        v1 = [event_row("ev-101", 1, sample_events()[0]["detail"]),
              event_row("ev-102", 2, sample_events()[1]["detail"]),
              event_row("ev-103", 1, sample_events()[2]["detail"])]
        plan_v1 = plan_complete_adoption(v1, (), True, 0, 419)
        gen1 = wb.store.publish("complete-drift", plan_v1)
        lease_a = wb.lease("complete-drift")["lease_id"]
        lease_b = wb.lease("complete-drift")["lease_id"]
        view_a = wb.read_lease(lease_a)
        view_b = wb.read_lease(lease_b)
        bound_a = {k: v for k, v in view_a.items() if k != "lease_id"}
        bound_b = {k: v for k, v in view_b.items() if k != "lease_id"}
        check("duplicate-leases-share-generation",
              lease_a != lease_b and view_a["generation"] == gen1.generation == 1
              and view_b["generation"] == 1 and bound_a == bound_b,
              lease_ids=[lease_a, lease_b])
        view_a_again = wb.read_lease(lease_a)
        check("duplicate-lease-repeated-read-stable", view_a_again == view_a)

        v2 = [event_row("ev-101", 2, "审批通过✅修订版"),
              v1[1], v1[2]]
        plan_v2 = plan_complete_adoption(v2, (), True, 0, 419)
        gen2 = wb.store.publish("complete-drift", plan_v2)
        lease_c = wb.lease("complete-drift")["lease_id"]
        old_a = wb.read_lease(lease_a)
        old_b = wb.read_lease(lease_b)
        new_c = wb.read_lease(lease_c)
        old_a_101 = next(e for e in old_a["events"] if e["event_id"] == "ev-101")
        new_c_101 = next(e for e in new_c["events"] if e["event_id"] == "ev-101")
        check("old-complete-leases-keep-old-generation",
              gen2.generation == 2
              and old_a["generation"] == 1 and old_b["generation"] == 1
              and old_a_101["revision"] == 1
              and old_a_101["detail"] == sample_events()[0]["detail"]
              and old_a["digest"] == gen1.digest)
        check("new-lease-reads-revised-generation",
              new_c["generation"] == 2 and new_c["digest"] == gen2.digest
              and new_c_101["revision"] == 2
              and new_c_101["detail"] == "审批通过✅修订版"
              and len(new_c["events"]) == 3)

    ok = all(checks.values())
    return {
        "ok": ok,
        "summary": {
            "total_checks": len(checks),
            "passed": sum(1 for value in checks.values() if value),
            "failed": [name for name, value in checks.items() if not value],
        },
        "checks": checks,
        "evidence": evidence,
        "sample": {
            "stream_bytes": len(clean),
            "ranges": [list(item) for item in clean_ranges],
            "gap_range": list(GAP_RANGE),
            "repair_b64_length": len(repair_b64) if "repair_b64" in locals() else None,
        },
    }


def format_report(report: dict[str, Any]) -> str:
    lines = [
        "Auditpulse repair acceptance matrix",
        "=" * 40,
        f"result: {'PASS' if report['ok'] else 'FAIL'} "
        f"({report['summary']['passed']}/{report['summary']['total_checks']} checks)",
    ]
    for name, passed in report["checks"].items():
        lines.append(f"  [{'PASS' if passed else 'FAIL'}] {name}")
    if not report["ok"]:
        lines.append("failed: " + ", ".join(report["summary"]["failed"]))
    lines.append("")
    lines.append("sample: " + json.dumps(report["sample"], ensure_ascii=False))
    return "\n".join(lines)
