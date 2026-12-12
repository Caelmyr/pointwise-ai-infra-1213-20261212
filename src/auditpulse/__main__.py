"""Command-line operations for the streaming audit service."""
import argparse
import json
from math import ceil
import time
import tracemalloc

from .fixtures import build_stream, event_payloads, sample_stream
from .http_api import make_server
from .replay import replay_probe
from .workbench import Workbench


def emit(payload):
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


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
    }


def command_demo(database):
    with Workbench(database) as workbench:
        emit(demo_payload(workbench))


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
    return root


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.command in {"demo", "run"}:
        command_demo(args.db)
    elif args.command == "bench":
        command_bench(args.events, args.width, args.runs)
    elif args.command == "fuzz":
        emit(replay_probe(args.seed, args.turns))
    elif args.command == "serve":
        command_serve(args.db, args.host, args.port)


if __name__ == "__main__":
    main()
