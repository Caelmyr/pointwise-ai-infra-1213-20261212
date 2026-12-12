# Repair Operations: Gap Patch, Precise Resume, and Stable Leases

This guide is the operational acceptance record for the bad-frame adoption
extension. Run all commands from the repository root (`/workspace`).

- Runtime: Python 3.11 standard library only.
- Every command below uses `PYTHONPATH=src` (the Docker image sets it too).
- Two executable proofs are provided:
  - `python3 scripts/verify_repair.py` — 42 in-process checks covering the full
    matrix (sample chain, restart, every error comparison, lease drift).
  - `bash scripts/http_repair_walkthrough.sh [port]` — 35 assertions against a
    real HTTP server, including a server restart on the same SQLite file.
- The unit regression is `PYTHONPATH=src python3 -m unittest discover -s tests`
  (82 tests, roughly 0.3–0.5 s wall in this environment, limit 2 s).

## Strategy selected in this implementation

The selected strategy is **gap patch (缺口贴片)**, selected per session with
`"policy": "patch"` (or per publish with `"strategy": "gap-patch"`):

1. A damaged round still publishes an **active partial snapshot** containing
   every independently validated frame before and after the bad frame.
2. The partial snapshot and every lease on its generation carry explicit
   half-open `gaps` (for the sample: `[137,279)`). Gaps are never events and the
   snapshot is never marked complete.
3. The resume plan `gap_repair.ranges` requests **only** the unresolved gap
   ranges — for the sample exactly `[137,279)` (142 bytes, the single `ev-102`
   frame).
4. `POST /v1/streams/repair` stores each accepted range as immutable evidence.
   Identical `(range, bytes)` resends are idempotent; the same range with
   different bytes, or any overlapping distinct range, is rejected.
5. Repair bytes are independently re-parsed and CRC/UTF-8/JSON/schema checked
   before any write, and reconciled with the same `(event_id, revision)` rules.
6. After the exact repair, the existing `POST /v1/streams/publish` publishes
   generation 2, a complete snapshot with `ev-101`, `ev-102`, `ev-103` and no
   gaps.

The original **batch retain (批次保留)** baseline remains the default policy
(`"policy": "retain"`) and is fully working: a faulty round withholds a new
snapshot, the legacy `repair` plan is the suffix `[first_fault_start,
stream_end)` = `[137,419)`, and a verified suffix repair followed by publish
produces the complete snapshot (see [section 7](#7-batch-retain-comparison-the-other-strategy)).
CLI and HTTP call the same `Workbench.repair` / `Workbench.publish` logic.

## The fixed sample

`auditpulse.fixtures.sample_stream` builds the contract sample:

| Stream region | Absolute half-open range | Content |
|---|---|---|
| `AUD1\n` magic | `[0,5)` | 5 bytes |
| `ev-101` frame | `[5,137)` | approve `invoice/7`, detail `审批通过🔎` |
| `ev-102` frame | `[137,279)` | update `audit/policy`; detail contains escaped `"` and a literal `\n` (`引号"与换行\n保持`) |
| `ev-103` frame | `[279,415)` | rollback `审计/策略` |
| `END1` | `[415,419)` | 4 bytes |

The fault stream flips CRC byte 8 of the `ev-102` frame (absolute offset 145),
so the located fault is exactly `[137,279)` with reason `crc-mismatch`; the
good frames on both sides keep their positions and events.

Build the request artifacts used by the curl walkthrough:

```bash
mkdir -p /tmp/audit-ops && cd /tmp/audit-ops
PYTHONPATH=/workspace/src python3 - <<'PY'
import base64, json, sys
sys.path.insert(0, "/workspace/src")
from auditpulse.fixtures import sample_stream
clean, ranges = sample_stream(False)
broken, _ = sample_stream(True)
repair = clean[137:279]
open("clean.aud", "wb").write(clean)
open("broken.aud", "wb").write(broken)
open("ev102.frame", "wb").write(repair)
json.dump({"session_id": "gap", "policy": "patch"}, open("start.json", "w"))
json.dump({"session_id": "gap",
           "data_b64": base64.b64encode(broken).decode(),
           "chunk_width": 1}, open("chunk.json", "w"))
json.dump({"session_id": "gap", "start": 137, "end": 279,
           "data_b64": base64.b64encode(repair).decode()},
          open("repair.json", "w"))
print("ranges:", ranges, "repair bytes:", len(repair),
      "repair_b64:", base64.b64encode(repair).decode())
PY
```

Start the service (file-backed so restart can be demonstrated):

```bash
PYTHONPATH=/workspace/src python3 -m auditpulse --db /tmp/audit-ops/audit.db \
  serve --host 127.0.0.1 --port 24485
B=http://127.0.0.1:24485
curl -fsS $B/healthz
```

## 1. Normal complete stream chain

```bash
curl -s -X POST $B/v1/streams/start -H 'Content-Type: application/json' \
  -d '{"session_id":"clean"}'
# Feed the whole clean stream; chunk_width is optional and any split is equal.
curl -s -X POST $B/v1/streams/chunk -H 'Content-Type: application/json' \
  -d "$(python3 -c 'import base64,json,sys; d=open("/tmp/audit-ops/clean.aud","rb").read(); print(json.dumps({"session_id":"clean","data_b64":base64.b64encode(d).decode(),"chunk_width":1}))')" \
  | jq '{inserted:[.inserted[].event_id], faults:[.faults[]|.reason]}'
curl -s -X POST $B/v1/streams/publish -H 'Content-Type: application/json' \
  -d '{"session_id":"clean"}' | jq '{gen:.snapshot.generation,complete:.snapshot.complete,events:[.snapshot.events[].event_id],gaps:.snapshot.gaps}'
LEASE=$(curl -s -X POST $B/v1/leases -H 'Content-Type: application/json' \
  -d '{"session_id":"clean"}' | jq -r .lease_id)
curl -s "$B/v1/leases?lease_id=$LEASE" | jq '{generation,complete,events:[.events[].event_id],gaps}'
```

Observed result:

```json
{"inserted":["ev-101","ev-102","ev-103"],"faults":[]}
{"gen":1,"complete":true,"events":["ev-101","ev-102","ev-103"],"gaps":[]}
{"generation":1,"complete":true,"events":["ev-101","ev-102","ev-103"],"gaps":[]}
```

`ev-102.detail` round-trips as `引号"与换行\n保持` (the JSON escapes for the
quote and backslash-n survive), and `ev-103.resource` is `审计/策略` with frame
range `[279,415)`.

## 2. Gap-patch adoption of the damaged stream (first round)

> Generation ids are a global `AUTOINCREMENT` per SQLite file and leases bind
> the exact id. The captured outputs below come from a **fresh database
> containing only the `gap` chain** — the same arrangement as
> `scripts/http_repair_walkthrough.sh`, so the partial snapshot is generation 1
> and the completed one generation 2. The section-1 clean chain above uses its
> own server/database; for the gap chain start a second, isolated server (or
> just run the walkthrough script, which does this automatically):

```bash
PYTHONPATH=/workspace/src python3 -m auditpulse --db /tmp/audit-ops/gap.db \
  serve --host 127.0.0.1 --port 24486 &
GAP_PID=$!
for i in $(seq 1 50); do curl -fsS http://127.0.0.1:24486/healthz >/dev/null && break; sleep 0.1; done
B=http://127.0.0.1:24486   # all remaining curl examples target the gap server
```

```bash
curl -s -X POST $B/v1/streams/start -H 'Content-Type: application/json' \
  -d @/tmp/audit-ops/start.json
curl -s -X POST $B/v1/streams/chunk -H 'Content-Type: application/json' \
  -d @/tmp/audit-ops/chunk.json | jq -c '{inserted:[.inserted[].event_id],faults}'
curl -s -X POST $B/v1/streams/publish -H 'Content-Type: application/json' \
  -d '{"session_id":"gap"}' | jq -c '{strategy,mode:.plan.mode,
    gen:.snapshot.generation,complete:.snapshot.complete,
    events:[.snapshot.events[].event_id],gaps:.snapshot.gaps,
    targeted_resume:.plan.repair.ranges}'
```

Observed first-round adoption (the required gap-patch result):

```json
{"inserted":["ev-101","ev-103"],"faults":[{"start":137,"end":279,"reason":"crc-mismatch"}]}
{"strategy":"patch","mode":"gap-patch","gen":1,"complete":false,
 "events":["ev-101","ev-103"],
 "gaps":[{"end":279,"reason":"crc-mismatch","start":137}],
 "targeted_resume":[{"end":279,"start":137,"unit":"bytes"}]}
```

A new lease on this partial generation already serves the good events **and**
the incomplete-coverage marker; it never returns `ev-102` and never claims
completeness:

```bash
PARTIAL_LEASE=$(curl -s -X POST $B/v1/leases -H 'Content-Type: application/json' \
  -d '{"session_id":"gap"}' | jq -r .lease_id)
curl -s "$B/v1/leases?lease_id=$PARTIAL_LEASE" \
  | jq -c '{generation,complete,events:[.events[].event_id],gaps}'
curl -s "$B/v1/status?session_id=gap" \
  | jq -c '{gaps,gap_repair:.gap_repair.ranges,legacy_suffix:.repair.ranges}'
```

```json
{"generation":1,"complete":false,"events":["ev-101","ev-103"],
 "gaps":[{"end":279,"reason":"crc-mismatch","start":137}]}
{"gaps":[{"start":137,"end":279,"reason":"crc-mismatch"}],
 "gap_repair":[{"start":137,"end":279,"unit":"bytes"}],
 "legacy_suffix":[{"start":137,"end":419,"unit":"suffix"}]}
```

The patch strategy's precise resume is `gap_repair = [137,279)` (142 bytes).
The legacy `repair` suffix `[137,419)` is shown for the retain comparison only;
the gap-patch client must request the targeted range.

## 3. Precise resume via `POST /v1/streams/repair`, then the existing publish

The request body is exactly the contract: `session_id`, absolute inclusive of
`start`, exclusive `end`, and base64 bytes whose decoded length equals
`end - start`. The supplied bytes are the corrected complete `ev-102` frame
(CRC recomputed by the producer; here sliced from the known-good sample).

```bash
curl -s -w '\nHTTP %{http_code}\n' -X POST $B/v1/streams/repair \
  -H 'Content-Type: application/json' -d @/tmp/audit-ops/repair.json \
  | jq -c '{applied,idempotent,inserted:[.inserted[].event_id],
            repair:{start:.repair.start,end:.repair.end,sha:.repair.data_sha256}}'
# Same range, same bytes again -> idempotent, no second event adoption.
curl -s -X POST $B/v1/streams/repair -H 'Content-Type: application/json' \
  -d @/tmp/audit-ops/repair.json | jq -c '{applied,idempotent}'
# The existing publish entry now evaluates the repaired chain.
curl -s -X POST $B/v1/streams/publish -H 'Content-Type: application/json' \
  -d '{"session_id":"gap"}' \
  | jq -c '{gen:.snapshot.generation,complete:.snapshot.complete,gaps:.snapshot.gaps,
            events:[.snapshot.events[].event_id],
            ev102_detail:(.snapshot.events[]|select(.event_id=="ev-102")|.detail)}'
COMPLETE_LEASE=$(curl -s -X POST $B/v1/leases -H 'Content-Type: application/json' \
  -d '{"session_id":"gap"}' | jq -r .lease_id)
curl -s "$B/v1/leases?lease_id=$COMPLETE_LEASE" \
  | jq -c '{generation,complete,gaps,events:[.events[].event_id]}'
# The partial lease from step 2 is unchanged.
curl -s "$B/v1/leases?lease_id=$PARTIAL_LEASE" \
  | jq -c '{generation,complete,events:[.events[].event_id],gaps}'
```

Observed:

```json
{"applied":true,"idempotent":false,"inserted":["ev-102"],
 "repair":{"start":137,"end":279,"sha":"3977a9706d63…"}}
{"applied":false,"idempotent":true}
{"gen":2,"complete":true,"gaps":[],
 "events":["ev-101","ev-102","ev-103"],
 "ev102_detail":"引号\"与换行\\n保持"}
{"generation":2,"complete":true,"gaps":[],"events":["ev-101","ev-102","ev-103"]}
{"generation":1,"complete":false,"events":["ev-101","ev-103"],
 "gaps":[{"end":279,"reason":"crc-mismatch","start":137}]}
```

The old partial lease is **not** backfilled by generation 2: it still reads the
two events and the `[137,279)` gap. This is the core snapshot/lease consistency
rule.

The same operation from the CLI (identical business logic, structured JSON
errors and exit code `1` on rejection):

```bash
PYTHONPATH=/workspace/src python3 -m auditpulse --db /tmp/audit-ops/gap.db \
  repair --session-id gap --start 137 --end 279 \
  --data-file /tmp/audit-ops/ev102.frame
# or: --data-b64 "$(base64 -w0 /tmp/audit-ops/ev102.frame)"
```

Against a database where that exact range was already repaired, the CLI returns
`{"applied": false, "idempotent": true, ...}` with exit code `0`; a conflicting
range prints `{"error": "repair-range-conflict", "status": 409, ...}` and exits
`1`. The `python -m auditpulse demo` command now prints the original clean and
withheld-broken sections plus a `gap_patch` section running this whole chain in
memory.

## 4. Process-restart verification

All parser checkpoints, frames, faults, events, snapshots, repair records and
leases live in SQLite. Stop the server (`Ctrl-C`) and start it again on the
same `--db`; the leases and the single repair record survive:

```bash
# Restart the gap server (the section-2 background process) on the same file:
kill "$GAP_PID" 2>/dev/null || true; wait "$GAP_PID" 2>/dev/null || true
PYTHONPATH=/workspace/src python3 -m auditpulse --db /tmp/audit-ops/gap.db \
  serve --host 127.0.0.1 --port 24486 &
GAP_PID=$!
for i in $(seq 1 50); do curl -fsS http://127.0.0.1:24486/healthz >/dev/null && break; sleep 0.1; done
curl -s "$B/v1/status?session_id=gap" \
  | jq -c '{repair_count, gaps, gap_repair:.gap_repair.ranges}'
curl -s "$B/v1/leases?lease_id=$PARTIAL_LEASE" \
  | jq -c '{generation,complete,events:[.events[].event_id],gaps}'
curl -s "$B/v1/leases?lease_id=$COMPLETE_LEASE" \
  | jq -c '{generation,complete,events:[.events[].event_id]}'
curl -s "$B/v1/snapshots?session_id=gap" \
  | jq -c '[.items[]|{generation,complete,event_count,gaps}]'
```

The automated restart proof opens the same database with a second and third
`Workbench` (equivalent to process reopen) and asserts:

- the accepted repair row and its digest survive;
- the generation-1 partial lease still returns `ev-101/ev-103` + `[137,279)`;
- publishing after reopen creates generation 2 complete with three events;
- a third reopen leaves both leases byte-stable and snapshot generations are
  exactly `[1, 2]`.

Run it directly: `python3 scripts/verify_repair.py` (checks
`restart-repair-record-survives`, `restart-old-partial-lease-frozen`,
`restart-publish-completes-three-events`, `third-reopen-leases-unchanged`).

The pre-existing half-frame restart regression is unchanged: feeding a clean
stream cut inside the Chinese bytes of `ev-103`, reopening the DB, and feeding
the remainder yields the same three events and ranges (unit test
`test_half_frame_survives_process_reopen`).

## 5. Error comparisons

All rejection paths leave stored evidence untouched and return structured
errors. The walkthrough script asserts every row below.

| Case | Request | Status / `error` | Observable guarantee |
|---|---|---|---|
| Length mismatch | `[137,279)` with 5 decoded bytes | `400 repair-length-mismatch` | No repair row; gap remains |
| Bad CRC repair bytes | `[137,279)` with the original CRC-broken slice `broken[137:279]` | `400 repair-span-invalid`, detail contains `crc-mismatch` | No repair row; `ev-102` not adopted; partial gap stays |
| Truncated span | `[137,200)` with `clean[137:200]` (incomplete declared frame) | `400 repair-span-invalid` (buffered/position problem) | No repair row |
| Same range, different bytes | `[137,279)` with a 142-byte rotated copy after the good repair | `409 repair-range-conflict` | Original digest/bytes retained; no overwrite |
| Overlapping range | `[137,280)` with `clean[137:280]` after `[137,279)` accepted | `409 repair-range-overlap` | Rejected before verification; one repair record |
| Interior overlap | `[200,300)` with `clean[200:300]` | `409 repair-range-overlap` | Same |
| Event identity conflict | Repair a located frame with `(ev-dup,1)` content differing from the adopted one | `409 event-revision-conflict` | Reconciliation rejects; no repair/event write |
| Unknown session | any repair on missing session | `404 unknown-session` | — |
| Malformed base64 | `data_b64:"not base64!!"` | `400 invalid-base64` | — |

Concrete curl comparisons (after the successful `[137,279)` repair):

```bash
# wrong length
curl -s -w ' HTTP%{http_code}\n' -X POST $B/v1/streams/repair \
  -H 'Content-Type: application/json' \
  -d '{"session_id":"gap","start":137,"end":279,"data_b64":"AA=="}'
# same range, different bytes
python3 - <<'PY'
import base64, json
repair = open("/tmp/audit-ops/ev102.frame","rb").read()
json.dump({"session_id":"gap","start":137,"end":279,
           "data_b64":base64.b64encode(repair[1:]+repair[:1]).decode()},
          open("/tmp/audit-ops/conflict.json","w"))
json.dump({"session_id":"gap","start":137,"end":280,
           "data_b64":base64.b64encode(open("/tmp/audit-ops/clean.aud","rb").read()[137:280]).decode()},
          open("/tmp/audit-ops/overlap.json","w"))
PY
curl -s -w ' HTTP%{http_code}\n' -X POST $B/v1/streams/repair -H 'Content-Type: application/json' -d @/tmp/audit-ops/conflict.json
curl -s -w ' HTTP%{http_code}\n' -X POST $B/v1/streams/repair -H 'Content-Type: application/json' -d @/tmp/audit-ops/overlap.json
# bad CRC on an isolated session
curl -s -X POST $B/v1/streams/start -H 'Content-Type: application/json' \
  -d '{"session_id":"badcrc","policy":"patch"}' >/dev/null
python3 - <<'PY'
import base64, json
broken = open("/tmp/audit-ops/broken.aud","rb").read()
json.dump({"session_id":"badcrc","data_b64":base64.b64encode(broken).decode(),"chunk_width":5},
          open("/tmp/audit-ops/badcrc-chunk.json","w"))
json.dump({"session_id":"badcrc","start":137,"end":279,
           "data_b64":base64.b64encode(broken[137:279]).decode()},
          open("/tmp/audit-ops/badcrc-repair.json","w"))
PY
curl -s -X POST $B/v1/streams/chunk -H 'Content-Type: application/json' -d @/tmp/audit-ops/badcrc-chunk.json >/dev/null
curl -s -w ' HTTP%{http_code}\n' -X POST $B/v1/streams/repair -H 'Content-Type: application/json' -d @/tmp/audit-ops/badcrc-repair.json
```

Expected status lines: `400 repair-length-mismatch`, `409 repair-range-conflict`,
`409 repair-range-overlap`, and `400 repair-span-invalid` with
`[137,279) crc-mismatch` in the detail.

## 6. Lease boundaries, duplicate leases, and old-snapshot drift

Leases bind the snapshot generation that was current at creation; publishing a
new snapshot never mutates them, and a partial lease is never backfilled.

**Partial lease vs the repaired complete snapshot** is demonstrated in
section 3 (`$PARTIAL_LEASE` stays generation 1 with the gap while
`$COMPLETE_LEASE` is generation 2).

**Complete snapshot → newer event revision.** The verification matrix builds a
three-frame chain whose middle CRC-broken frame would carry `ev-drift` revision
2 (`revision-two-内容`) while the first good frame carries `ev-drift` revision 1
(`revision-one`):

- first publish (patch) → generation 1 partial: `ev-drift@1`, `ev-keep`,
  gap = the middle range;
- lease `L_old` reads generation 1 with `ev-drift` revision 1 and the gap;
- repair the middle exact range with the revision-2 frame; publish →
  generation 2 complete with `ev-drift@2`;
- a new lease reads revision 2; `L_old` still reads revision 1 and its gap.

The matrix also exercises the classic complete→revision drift at the snapshot
store level (the same path the existing lease tests use): publish a complete
generation 1 containing `ev-101@1`, create **two distinct leases `A` and `B`**
on it (distinct lease ids, identical bound generation and content), read `A`
repeatedly (stable), then publish generation 2 with `ev-101@2`
(`审批通过✅修订版`). Both `A` and `B` continue to return generation 1, the old
digest and revision 1; a freshly created lease returns generation 2 and
revision 2. Checks: `duplicate-leases-share-generation`,
`duplicate-lease-repeated-read-stable`, `old-complete-leases-keep-old-generation`,
`new-lease-reads-revised-generation`, `drift-old-partial-lease-not-backfilled`.

There is no search/export endpoint that could conflate gaps with events: the
lease/snapshot payload is the read model, and it exposes `events` (only
validated adopted events with their original absolute ranges) separately from
`gaps` (half-open missing intervals). Consumers must treat a gap as uncovered
bytes, not as an empty event and not as full coverage.

## 7. Batch-retain comparison (the other strategy)

The default `retain` policy preserves the original product behavior and is
exercised by the unchanged `demo` command and the original regression:

```bash
PYTHONPATH=/workspace/src python3 -m auditpulse demo
```

For the damaged sample on a default session:

```json
{"withheld":true,
 "repair":{"ranges":[{"start":137,"end":419,"unit":"suffix"}],
           "reason":"single-suffix","total_bytes":282}}
```

No snapshot is published and no lease can be opened on that session until a
snapshot exists; any earlier complete snapshot and its leases keep serving the
old generation. The retain resume request is the suffix **`[137,419)`** =
corrected `ev-102` frame (142 B) + untouched `ev-103` frame (136 B) + `END1`
(4 B) = 282 bytes. Submitting that exact suffix to `/v1/streams/repair`
verifies two frames plus the end marker (the re-sent `ev-103` is an identical
replay), inserts `ev-102`, and the next existing publish returns the complete
three-event snapshot. The matrix checks `retain-first-round-withholds`,
`retain-no-snapshot-means-no-lease`, `retain-suffix-repair-verifies-two-frames-plus-end`,
and `retain-after-suffix-publishes-complete`.

A precise `[137,279)` repair also unblocks a default `retain` publish: covered
fault ranges are subtracted before the clean/closed decision, so both
strategies converge on the same complete generation while keeping their
different first-round adoption behavior.

## 8. HTTP and CLI reference

| Method / command | Purpose |
|---|---|
| `GET /healthz`, `GET /routes` | Health and machine-readable route list |
| `POST /v1/streams/start` | Body `{"session_id":..., "policy":"retain\|patch"}` (default `retain`) |
| `POST /v1/streams/chunk` | `{"session_id","data_b64","chunk_width?"}` — arbitrary splits |
| `GET /v1/status?session_id=` | Parser state, `faults`, `repairs`, `gaps`, `gap_repair` (precise), legacy `repair` (suffix) |
| `POST /v1/streams/publish` | `{"session_id", "strategy?":"retain\|patch"}`; strategy defaults to the session policy |
| `POST /v1/streams/repair` | `{"session_id","start","end","data_b64"}` — immutable verified range repair |
| `GET /v1/snapshots?session_id=` | Snapshot generations with `complete`, `digest`, `gaps`, counts |
| `POST /v1/leases` / `GET /v1/leases?lease_id=` | Generation-bound stable reads |
| `python -m auditpulse repair --db DB --session-id S --start A --end B (--data-b64 … | --data-file PATH)` | CLI wrapper over the same `Workbench.repair` |
| `python -m auditpulse verify-repair [--json]` | Run the 42-check acceptance matrix |
| `scripts/verify_repair.py [--json]` | Same matrix as a standalone script |
| `scripts/http_repair_walkthrough.sh [port]` | 35-assertion real-HTTP + restart walkthrough |

Persistence additions (all in the same SQLite file): the `repairs` table
(`(session_id,start,end)` primary key, SHA-256, exact bytes, frame/event
counts, ended flag, timestamp) and a `sessions.policy` column with an
automatic `ALTER TABLE` migration for databases created by the initial product.
Repair rows and event ledger rows commit atomically; snapshot and lease
records remain append-only and generation-bound.

## 9. Test and proof commands

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
PYTHONPATH=src python3 -m auditpulse demo
PYTHONPATH=src python3 -m auditpulse fuzz --seed 23 --turns 20
PYTHONPATH=src python3 -m auditpulse bench --events 1000 --width 17 --runs 3
python3 scripts/verify_repair.py
bash scripts/http_repair_walkthrough.sh
```

The full unittest run is 82 tests in about 0.3 s of test time (~0.45 s wall
including interpreter startup in this environment; limit 2 s). The fuzz probe
keeps `whole == one-byte == width-7 == random` event content and ranges and the
UTF-8-inside restart split green; `tests/test_chunk_invariance.py` additionally
proves equality at every byte cut and at header/emoji/JSON-escape/Chinese
interior cuts, plus the bounded pending-buffer invariant.
