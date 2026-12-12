# Auditpulse

## Local Python

Python 3.11 and the standard library are sufficient. Run commands from this directory.

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m auditpulse demo
PYTHONPATH=src python3 -m auditpulse fuzz --seed 23 --turns 20
PYTHONPATH=src python3 -m auditpulse bench --events 1000 --width 17 --runs 3
```

The demo parses a clean three-event stream one byte at a time, publishes a
snapshot, opens a reader lease, and reads the original events. It then parses a
stream whose second frame has a CRC failure, reports the exact frame interval,
and withholds a new snapshot until repair. The same `demo` output now also
contains a `gap_patch` section that runs the selected gap-patch chain end to
end (partial snapshot with `[137,279)`, exact repair, idempotent resend,
complete generation, and the frozen partial lease).

The repair extension implements a **gap-patch adoption policy** (opt-in per
session with `"policy": "patch"`): the independently valid frames on both sides
of a bad frame immediately form an active partial snapshot whose lease exposes
the exact missing half-open ranges (`[137,279)` for the sample), and
`POST /v1/streams/repair` accepts only that precise verified range (idempotent
for identical bytes, rejected for different/overlapping bytes). The existing
publish entry then emits the complete three-event snapshot; old partial and
complete leases stay bound to their original generations. The original
batch-retain behavior remains the default (`retain`): a faulty round withholds
and the suffix resume is `[137,419)`.

Run the full acceptance matrix (42 checks) and the real-HTTP walkthrough
(35 assertions, including restart):

```bash
python3 scripts/verify_repair.py
bash scripts/http_repair_walkthrough.sh
```

See [docs/REPAIR_OPERATIONS.md](docs/REPAIR_OPERATIONS.md) for the complete
curl/CLI runbook: clean chain, gap-patch first round, precise resume, process
restart, overlap/CRC/length errors, duplicate leases, and old-snapshot drift.

Generate a replayable binary sample:

```bash
PYTHONPATH=src python3 examples/build_stream.py
```

## Operations

```bash
PYTHONPATH=src python3 -m auditpulse --db ./audit.db serve --port 24485
curl -fsS http://127.0.0.1:24485/healthz
curl -fsS http://127.0.0.1:24485/routes
```

The chunk API accepts base64 bytes and an optional `chunk_width`. See [the wire
and state contract](docs/SPEC.md) and [the implementation design](docs/DESIGN.md).

The default adoption path publishes only a clean, closed stream (batch retain).
A damaged stream retains independently valid frame evidence and an exact
repair interval, but the existing complete snapshot continues to serve
readers. The opt-in `patch` policy additionally publishes gap-marked partial
snapshots and accepts immutable absolute-range repairs via
`POST /v1/streams/repair`; see [the repair operations runbook](docs/REPAIR_OPERATIONS.md).

CLI repair shares the HTTP business logic:

```bash
PYTHONPATH=src python3 -m auditpulse --db ./audit.db repair \
  --session-id gap --start 137 --end 279 --data-file ./ev-102.frame
PYTHONPATH=src python3 -m auditpulse verify-repair
```

## Optional Docker

```bash
docker compose up --build
```
