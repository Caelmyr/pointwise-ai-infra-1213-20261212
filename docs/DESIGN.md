# Auditpulse Design

## 1. Project positioning

- Application domain: AI Infra and incremental audit-log delivery.
- Engineering role: parse a framed JSON byte stream across arbitrary chunk
  boundaries, retain exact source ranges, and serve stable audit snapshots.
- Target users: audit collectors, incident reviewers, and read-only export jobs.

The parser keeps one incomplete frame at a time. SQLite stores the pending
bytes, absolute position, completed frames, faults, events, snapshots, and
reader leases.

## 2. Module responsibilities

| Subsystem | Core responsibility | Public entry | Implementation | Tests |
|---|---|---|---|---|
| `framed_input` | Incremental AUD1 framing, bounds, CRC, and end marker | `POST /v1/streams/chunk` | `src/auditpulse/framed_input/` | `tests/test_framed_input.py` |
| `json_guard` | Strict UTF-8 JSON and event field validation | stream feed | `src/auditpulse/json_guard/` | `tests/test_json_guard.py` |
| `event_reconcile` | Identity, revision, replay, and conflict handling | snapshot publish | `src/auditpulse/event_reconcile/` | `tests/test_event_reconcile.py` |
| `adoption_policy` | Decide whether parsed evidence becomes a snapshot (complete/retain and gap-patch plans) | `POST /v1/streams/publish` | `src/auditpulse/adoption_policy/` | `tests/test_adoption_policy.py`, `tests/test_repair_chain.py` |
| `resume_planner` | Produce absolute half-open repair requests (exact targeted ranges and suffixes) | status and publish | `src/auditpulse/resume_planner/` | `tests/test_resume_planner.py` |
| `session_store` | Persist parser checkpoints, evidence, repairs, snapshots, and leases | SQLite API | `src/auditpulse/session_store/` | `tests/test_session_store.py` |
| `repair` | Independently verify an out-of-band absolute repair span as frames/END1 | `Workbench.repair` | `src/auditpulse/repair/` | `tests/test_repair_chain.py` |
| `snapshot_lease` | Resolve readers against their original generation | `POST /v1/leases` | `src/auditpulse/snapshot_lease/` | `tests/test_snapshot_lease.py` |

## 3. Main data flow

The incremental decoder removes the stream header, waits for complete fixed
headers, validates frame length and CRC, and emits complete payload bytes with
absolute source intervals. The JSON guard performs strict UTF-8 and schema
validation.

Validated events are reconciled by `(event_id, revision)`. The adoption policy
allows a new snapshot only when the stream is closed, has no faults, and has no
pending bytes. Snapshot publication and event rows commit in one transaction.
Reader leases resolve the stored generation rather than the latest generation.

## 4. State and correctness invariants

- Whole-stream, one-byte, random, and restarting chunk delivery produce equal
  events and absolute ranges.
- UTF-8 multibyte characters and JSON escapes may be split at any byte.
- CRC failure and invalid schema do not discard adjacent valid frame evidence.
- A frame is never decoded before all declared bytes are present.
- Identical event replay is idempotent; conflicting same-revision content is
  never silently selected.
- Existing snapshots and leases remain readable after a new publish or restart.

## 5. Operating boundaries

Two adoption policies coexist behind one workbench and one publish entry:

- The default `retain` policy is the original complete-only baseline: a faulty
  or unfinished round publishes nothing new and the suffix planner requests
  `[first fault, position)`. The `demo` command and the original regression pin
  this behavior.
- The selected extension is the `patch` gap-patch policy. A damaged round
  publishes an active partial snapshot of independently validated events with
  explicit gap ranges; `Workbench.repair` (shared by `POST /v1/streams/repair`
  and `auditpulse repair`) verifies each precise range with the bounded decoder
  and guard, persists it immutably in `repairs`, and reconciles its events.
  Gap subtraction makes `status.gap_repair` request only unresolved ranges;
  after coverage closes and the stream is sealed, publish emits the complete
  snapshot. Covered faults also unblock the default retain publish.

Repair is out-of-band range evidence, not a second contiguous feed: the live
decoder checkpoint and its located fault/frame records are never rewritten, so
the original CRC/JSON/schema evidence and absolute ranges remain auditable.
Snapshot rows and lease rows are append-only; leases resolve their stored
generation, and partial snapshots keep their gaps for the life of the lease.

The acceptance matrix lives in `src/auditpulse/repair_verify.py` (CLI
`verify-repair`, `scripts/verify_repair.py`) and the real-HTTP walkthrough in
`scripts/http_repair_walkthrough.sh`; the runbook is
`docs/REPAIR_OPERATIONS.md`.

The implementation is pure Python 3.11, has no third-party runtime dependency,
and uses at most one application container.
