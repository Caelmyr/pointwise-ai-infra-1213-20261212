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

The baseline adoption policy withholds a new snapshot when there is a fault, an
unfinished frame, or no end marker. It records the first fault and a suffix
repair request in the session state.

## HTTP routes

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz` | Process health |
| GET | `/routes` | Machine-readable routes |
| GET | `/v1/status?session_id=...` | Parser and repair state |
| GET | `/v1/snapshots?session_id=...` | Snapshot history |
| GET | `/v1/leases?lease_id=...` | Stable lease read |
| POST | `/v1/streams/start` | Create a stream session |
| POST | `/v1/streams/chunk` | Feed base64 bytes |
| POST | `/v1/streams/publish` | Evaluate and publish |
| POST | `/v1/leases` | Lease the latest snapshot |
