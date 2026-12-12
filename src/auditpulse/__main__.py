"""Command-line operations for the streaming audit service."""
import argparse
import base64
import binascii
import json
from math import ceil
from pathlib import Path
import time
import tracemalloc

from .fixtures import build_stream, event_payloads, sample_stream
from .http_api import make_server
from .replay import replay_probe
from .repair_verify import format_report, run_repair_verification
from .session_store import RepairError
from .workbench import Workbench


def emit(payload):
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


def gap_patch_demo(workbench):
    """Run the selected gap-patch strategy on the fixed three-event sample."""
    clean, _ = sample_stream(False)
    broken, _ = sample_stream(True)
    repair = clean[137:279]
    workbench.start("demo-gap", policy="patch")
    workbench.feed("demo-gap", broken, 7)
    first = workbench.publish("demo-gap")
    partial = first["snapshot"]
    partial_lease = workbench.lease("demo-gap")
    status_before = workbench.status("demo-gap")
    repaired = workbench.repair("demo-gap", 137, 279, repair)
    idempotent = workbench.repair("demo-gap", 137, 279, repair)
    completed = workbench.publish("demo-gap")
    complete_lease = workbench.lease("demo-gap")
    complete_view = workbench.read_lease(complete_lease["lease_id"])
    frozen_partial = workbench.read_lease(partial_lease["lease_id"])
    return {
        "policy": "patch",
        "first_generation": partial["generation"],
        "first_complete": partial["complete"],
        "first_events": [event["event_id"] for event in partial["events"]],
        "first_gaps": [[gap["start"], gap["end"]] for gap in partial["gaps"]],
        "resume_ranges": [
            [item["start"], item["end"]]
            for item in status_before["gap_repair"]["ranges"]
        ],
        "repair_applied": repaired["applied"],
        "repair_inserted": [event["event_id"] for event in repaired["inserted"]],
        "resend_idempotent": idempotent["idempotent"],
        "complete_generation": completed["snapshot"]["generation"],
        "complete_complete": completed["snapshot"]["complete"],
        "complete_events": [
            event["event_id"] for event in completed["snapshot"]["events"]
        ],
        "complete_gaps": completed["snapshot"]["gaps"],
        "partial_lease_after_completion": {
            "generation": frozen_partial["generation"],
            "complete": frozen_partial["complete"],
            "events": [event["event_id"] for event in frozen_partial["events"]],
            "gaps": [
                [gap["start"], gap["end"]] for gap in frozen_partial["gaps"]
            ],
        },
        "complete_lease_events": [
            event["event_id"] for event in complete_view["events"]
        ],
    }


def demo_payload(workbench):
    clean, clean_ranges = sample_stream(False)
    workbench.start("demo-clean")
    fed = workbench.feed("demo-clean", clean, 1)
    published = workbench.publish("demo-clean")
    lease = workbench.lease("demo-clean")
    read = workbench.read_lease(lease["lease_id"])

    broken, broken_ranges = sample_stream(True)
    workbench.start("demo-broken")
    broken_feed = workbench.feed("demo-broken", broken, 7)
    withheld = workbench.publish("demo-broken")
    return {
        "clean_ranges": clean_ranges,
        "clean": {
            "inserted": len(fed["inserted"]),
            "published": published["snapshot"] is not None,
            "generation": None if published["snapshot"] is None else published["snapshot"]["generation"],
            "lease_events": [event["event_id"] for event in read["events"]],
        },
        "broken_ranges": broken_ranges,
        "broken": {
            "faults": broken_feed["faults"],
            "withheld": withheld["snapshot"] is None,
            "repair": withheld["plan"]["repair"],
        },
        "gap_patch": gap_patch_demo(workbench),
    }


def command_demo(database):
    with Workbench(database) as workbench:
        emit(demo_payload(workbench))
    return 0


def command_bench(count, width, runs):
    if count < 1 or runs < 1 or width < 1:
        raise ValueError("bench arguments must be positive")
    count = min(count, 5000)
    payloads = event_payloads(count)
    data, _ = build_stream(payloads)
    timings = []
    peak = 0
    checks = []
    for run in range(runs):
        tracemalloc.start()
        started = time.perf_counter()
        with Workbench(":memory:") as workbench:
            session_id = f"bench-{run}"
            workbench.start(session_id)
            workbench.feed(session_id, data, width)
            published = workbench.publish(session_id)
            checks.append(published["snapshot"] is not None)
        timings.append(time.perf_counter() - started)
        _, measured = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        peak = max(peak, measured)
    ordered = sorted(timings)
    p95 = ordered[max(0, ceil(len(ordered) * 0.95) - 1)]
    emit({
        "events": count,
        "bytes": len(data),
        "runs": runs,
        "throughput_events_per_second": round(count / max(sum(timings), 1e-9), 2),
        "p95_milliseconds": round(p95 * 1000, 3),
        "peak_memory_bytes": peak,
        "linear_baseline_ok": all(checks),
    })
    return 0


def command_fuzz(seed, turns):
    emit(replay_probe(seed, turns))
    return 0


def command_serve(database, host, port):
    with Workbench(database) as workbench:
        server = make_server(workbench, host, port)
        print(f"auditpulse listening on http://{host}:{port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
    return 0


def command_repair(database, session_id, start, end, data_b64, data_file):
    if bool(data_b64) == bool(data_file):
        raise ValueError("provide exactly one of --data-b64 or --data-file")
    try:
        if data_file:
            data = Path(data_file).read_bytes()
        else:
            data = base64.b64decode(data_b64, validate=True)
    except (OSError, binascii.Error, ValueError) as exc:
        emit({"error": "repair-input-error", "detail": str(exc)})
        return 2
    try:
        with Workbench(database) as workbench:
            result = workbench.repair(session_id, start, end, data)
    except RepairError as exc:
        emit({"error": exc.code, "detail": exc.detail, "status": exc.status})
        return 1
    emit(result)
    return 0


def command_verify_repair(as_json):
    # The matrix is self-contained: it uses in-memory stores and a temporary
    # file database for its restart phase, so it is safe to run repeatedly.
    report = run_repair_verification()
    if as_json:
        emit(report)
    else:
        print(format_report(report))
    return 0 if report["ok"] else 1


def build_parser():
    root = argparse.ArgumentParser(prog="auditpulse")
    root.add_argument("--db", default=":memory:", help="SQLite database path")
    sub = root.add_subparsers(dest="command", required=True)
    for name in ("demo", "run"):
        sub.add_parser(name, help="run a clean and a damaged stream")
    bench = sub.add_parser("bench", help="measure linear framed parsing")
    bench.add_argument("--events", type=int, default=1000)
    bench.add_argument("--width", type=int, default=17)
    bench.add_argument("--runs", type=int, default=3)
    fuzz = sub.add_parser("fuzz", help="compare arbitrary chunk boundaries")
    fuzz.add_argument("--seed", type=int, default=23)
    fuzz.add_argument("--turns", type=int, default=20)
    serve = sub.add_parser("serve", help="serve the JSON API")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=24485)
    repair = sub.add_parser("repair", help="apply one immutable absolute-range repair")
    repair.add_argument("--session-id", required=True)
    repair.add_argument("--start", type=int, required=True)
    repair.add_argument("--end", type=int, required=True)
    source = repair.add_mutually_exclusive_group(required=True)
    source.add_argument("--data-b64", help="base64-encoded repair bytes")
    source.add_argument("--data-file", help="path to raw repair bytes")
    verify = sub.add_parser(
        "verify-repair",
        help="run the gap-patch chain, restart, lease and error matrix",
    )
    verify.add_argument("--json", action="store_true", help="emit the full JSON report")
    return root


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.command in {"demo", "run"}:
        return command_demo(args.db)
    if args.command == "bench":
        return command_bench(args.events, args.width, args.runs)
    if args.command == "fuzz":
        return command_fuzz(args.seed, args.turns)
    if args.command == "serve":
        return command_serve(args.db, args.host, args.port)
    if args.command == "repair":
        return command_repair(
            args.db, args.session_id, args.start, args.end,
            args.data_b64, args.data_file,
        )
    if args.command == "verify-repair":
        return command_verify_repair(args.json)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
