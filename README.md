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
and withholds a new snapshot until repair.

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

The current adoption path publishes only a clean, closed stream. A damaged
stream retains independently valid frame evidence and an exact repair interval,
but the existing complete snapshot continues to serve readers.

## Optional Docker

```bash
docker compose up --build
```
