# Auditpulse Wire and State Contract

## Stream framing

An audit stream begins with the five bytes `AUD1\n`. It then contains zero or
more frames and ends with `END1`. No bytes may follow the end marker.

Each frame is:

| Bytes | Meaning |
|---|---|
| 1 | ASCII `R` |
| 4 | unsigned big-endian payload length |
| 4 | unsigned big-endian CRC32 of the payload |
| payload | exact UTF-8 JSON bytes |

Payload length is from 1 through 65536. A reader keeps at most one incomplete
frame plus the four-byte end marker. All frame, payload, and repair intervals
are absolute half-open byte ranges beginning at stream offset zero.

## Event payload

Each JSON object contains exactly these fields:

| Field | Rule |
|---|---|
| `event_id` | 1–64 identifier characters, beginning alphanumeric |
| `revision` | positive integer, not a boolean |
| `actor` | nonempty string, at most 4096 Unicode scalars |
| `action` | `read`, `write`, `update`, `delete`, `approve`, or `rollback` |
| `resource` | nonempty string |
| `detail` | nonempty string; escaped quotes and newlines remain inside JSON |

Duplicate JSON keys, invalid UTF-8, bad JSON, CRC mismatch, missing fields, and
unsupported actions are isolated to the frame interval. A frame is complete
only after its declared payload bytes have all arrived.

## Event identity

The identity pair is `(event_id, revision)`. An identical replay is ignored.
The same identity with different canonical JSON is a conflict. The current
view selects the highest revision for each event id while retaining historical
revisions in the session ledger.

## Snapshot and lease

A clean, closed stream can produce a complete snapshot. A snapshot stores its
event set, completeness, evidence digest, and gap list. A reader lease binds the
snapshot generation that existed when the lease was created. Publishing a later
snapshot never changes an existing lease.

Two adoption policies are supported per session (`policy` at start, or
`strategy` on publish; the default is `retain`):

- `retain` (batch retain, baseline): a fault, unfinished frame, or missing end
  marker withholds a new snapshot. The status `repair` plan is the single suffix
  `[first fault start, stream position)`. A previous complete snapshot and its
  leases keep serving. Fault intervals fully covered by accepted repairs are
  treated as resolved, so the same publish entry can then emit the complete
  snapshot.
- `patch` (gap patch, selected extension): independently valid frames form an
  active partial snapshot even when other frames are damaged. Its `gaps` are
  the uncovered pieces of located fault intervals (plus a buffered unfinished
  tail), and the status `gap_repair` plan requests exactly those ranges. The
  partial snapshot is `complete:false`; every lease on its generation returns
  the same events and gaps. Once all gaps are repaired and the stream is closed
  with no pending bytes, publish emits a complete snapshot with empty gaps.

A gap is coverage metadata, never an event: reads, leases, and exports expose
`events` and `gaps` separately.

## Absolute-range repair

`POST /v1/streams/repair` extends one session with an immutable verified byte
range. Request:

| Field | Rule |
|---|---|
| `session_id` | existing stream session |
| `start` | nonnegative integer absolute half-open start |
| `end` | integer exclusive end, strictly greater than `start` |
| `data_b64` | canonical base64 of exactly `end - start` bytes |

The decoded span is verified at its absolute offset with the same bounded
framing/guard pipeline: it must consist of complete CRC-valid schema-valid
frames (a suffix may additionally end with `END1`), consume exactly
`[start,end)`, and reconcile with the session ledger. Accepted ranges are stored
in the `repairs` table with their SHA-256 and exact bytes.

Error and idempotency contract:

- length mismatch or malformed base64 → `400 repair-length-mismatch` /
  `400 invalid-base64`;
- bytes that fail framing, CRC, UTF-8, JSON, or schema →
  `400 repair-span-invalid` (the located reason is in the detail);
- unknown session → `404 unknown-session`;
- same `(session,start,end)` with identical bytes → `200` with
  `idempotent:true, applied:false`;
- same range with different bytes → `409 repair-range-conflict`; the original
  evidence is never overwritten;
- a distinct range overlapping an accepted repair →
  `409 repair-range-overlap`;
- repaired events whose `(event_id,revision)` matches an adopted identity with
  different canonical content → `409 event-revision-conflict`.

Repair does not publish by itself; after repair the client calls the existing
`POST /v1/streams/publish`. The CLI `auditpulse repair` and the HTTP route call
the same `Workbench.repair` business logic.

For the contract sample, the damaged `ev-102` frame is exactly `[137,279)`;
gap-patch first publish contains `ev-101`/`ev-103` and gap `[137,279)`, and
the precise repair is the 142-byte good frame. The retain suffix request is
`[137,419)` (282 bytes).

## HTTP routes

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz` | Process health |
| GET | `/routes` | Machine-readable routes |
| GET | `/v1/status?session_id=...` | Parser and repair state (`faults`, `gaps`, `gap_repair`, legacy `repair`, `repairs`) |
| GET | `/v1/snapshots?session_id=...` | Snapshot history |
| GET | `/v1/leases?lease_id=...` | Stable lease read |
| POST | `/v1/streams/start` | Create a stream session (`policy`: `retain` or `patch`) |
| POST | `/v1/streams/chunk` | Feed base64 bytes |
| POST | `/v1/streams/publish` | Evaluate and publish (`strategy` optional) |
| POST | `/v1/streams/repair` | Apply one immutable absolute-range repair |
| POST | `/v1/leases` | Lease the latest snapshot |
