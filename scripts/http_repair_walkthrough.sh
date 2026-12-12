#!/usr/bin/env bash
# End-to-end HTTP walkthrough for the gap-patch repair chain.
#
# Starts the real stdlib HTTP server on a temp SQLite database, drives the
# documented curl chain (clean chain is covered by the Python matrix; here we
# focus on the damaged gap-patch chain, error comparisons and a process
# restart), and asserts every observable result with jq.
#
# Usage: scripts/http_repair_walkthrough.sh [port]
# Requires: python3 (3.11, stdlib), curl, jq.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${1:-${PORT:-24499}}"
WORK="$(mktemp -d -t audit-repair-XXXXXX)"
DB="$WORK/audit.db"
export PYTHONPATH="$ROOT/src"
export PYTHONUNBUFFERED=1

cleanup() {
  if [[ -n "${SRV_PID:-}" ]]; then
    kill "$SRV_PID" 2>/dev/null || true
    wait "$SRV_PID" 2>/dev/null || true
  fi
  rm -rf "$WORK"
}
trap cleanup EXIT

python3 - "$WORK" <<'PY'
import base64, json, sys
from auditpulse.fixtures import sample_stream
work = sys.argv[1]
clean, _ = sample_stream(False)
broken, _ = sample_stream(True)
repair = clean[137:279]

def write(name, obj):
    with open(f"{work}/{name}", "w", encoding="utf-8") as handle:
        json.dump(obj, handle)

write("start.json", {"session_id": "gap", "policy": "patch"})
write("chunk.json", {"session_id": "gap",
                     "data_b64": base64.b64encode(broken).decode(),
                     "chunk_width": 1})
write("repair.json", {"session_id": "gap", "start": 137, "end": 279,
                      "data_b64": base64.b64encode(repair).decode()})
write("conflict.json", {"session_id": "gap", "start": 137, "end": 279,
                        "data_b64": base64.b64encode(repair[1:] + repair[:1]).decode()})
write("overlap.json", {"session_id": "gap", "start": 137, "end": 280,
                       "data_b64": base64.b64encode(clean[137:280]).decode()})
write("badcrc-start.json", {"session_id": "badcrc", "policy": "patch"})
write("badcrc-chunk.json", {"session_id": "badcrc",
                            "data_b64": base64.b64encode(broken).decode(),
                            "chunk_width": 5})
write("badcrc-repair.json", {"session_id": "badcrc", "start": 137, "end": 279,
                             "data_b64": base64.b64encode(broken[137:279]).decode()})
write("length.json", {"session_id": "gap", "start": 137, "end": 279,
                      "data_b64": base64.b64encode(b"x" * 5).decode()})
PY

B="http://127.0.0.1:${PORT}"
PASS=0
FAIL=0

check() { # name expected actual
  local name="$1" expected="$2" actual="$3"
  if [[ "$expected" == "$actual" ]]; then
    echo "  PASS  $name = $actual"
    PASS=$((PASS + 1))
  else
    echo "  FAIL  $name: expected [$expected] got [$actual]"
    FAIL=$((FAIL + 1))
  fi
}

start_server() {
  python3 -m auditpulse --db "$DB" serve --host 127.0.0.1 --port "$PORT" \
    >"$WORK/server.log" 2>&1 &
  SRV_PID=$!
  for _ in $(seq 1 50); do
    if curl -fsS "$B/healthz" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "server did not become healthy; log:" >&2
  cat "$WORK/server.log" >&2
  exit 1
}

post() { # file -> stdout body
  curl -s -X POST "$B$1" -H 'Content-Type: application/json' -d "@$WORK/$2"
}
post_code() { # path file -> "HTTP_CODE BODY"
  curl -s -w '\n%{http_code}' -X POST "$B$1" -H 'Content-Type: application/json' \
    -d "@$WORK/$2"
}

start_server
echo "== HTTP gap-patch chain on $B (db $DB) =="

curl -fsS "$B/routes" | jq -e '.routes[] | select(.path=="/v1/streams/repair")' >/dev/null
echo "  PASS  /routes lists /v1/streams/repair"; PASS=$((PASS + 1))

post /v1/streams/start start.json | jq -e '.policy=="patch"' >/dev/null
echo "  PASS  start with policy=patch"; PASS=$((PASS + 1))

post /v1/streams/chunk chunk.json | jq -e '[.inserted[].event_id] == ["ev-101","ev-103"]' >/dev/null
echo "  PASS  broken stream inserts only ev-101/ev-103"; PASS=$((PASS + 1))

echo '{"session_id":"gap"}' > "$WORK/pub-body.json"
post /v1/streams/publish pub-body.json > "$WORK/pub1.json"
check "first snapshot generation" "1" "$(jq -r '.snapshot.generation' "$WORK/pub1.json")"
check "first snapshot complete flag" "false" "$(jq -r '.snapshot.complete' "$WORK/pub1.json")"
check "first snapshot events" '["ev-101","ev-103"]' "$(jq -c '[.snapshot.events[].event_id]' "$WORK/pub1.json")"
check "first snapshot gap range" "[[137,279]]" "$(jq -c '[.snapshot.gaps[] | [.start,.end]]' "$WORK/pub1.json")"
check "targeted resume range" "[[137,279]]" \
  "$(curl -s "$B/v1/status?session_id=gap" | jq -c '[.gap_repair.ranges[] | [.start,.end]]')"

curl -s -X POST "$B/v1/leases" -H 'Content-Type: application/json' \
  -d '{"session_id":"gap"}' > "$WORK/lease1.json"
L1="$(jq -r '.lease_id' "$WORK/lease1.json")"
curl -s "$B/v1/leases?lease_id=$L1" > "$WORK/lease1-view.json"
check "partial lease generation" "1" "$(jq -r '.generation' "$WORK/lease1-view.json")"
check "partial lease gaps" "[[137,279]]" "$(jq -c '[.gaps[] | [.start,.end]]' "$WORK/lease1-view.json")"

echo "== repair and error comparisons =="
post /v1/streams/repair repair.json > "$WORK/repair-ok.json"
check "repair applied" "true" "$(jq -r '.applied' "$WORK/repair-ok.json")"
check "repair inserted ev-102" '["ev-102"]' "$(jq -c '[.inserted[].event_id]' "$WORK/repair-ok.json")"
post /v1/streams/repair repair.json | jq -e '.idempotent==true and .applied==false' >/dev/null
echo "  PASS  identical resend is idempotent"; PASS=$((PASS + 1))

body_code="$(post_code /v1/streams/repair conflict.json)"
code="$(printf '%s' "$body_code" | tail -1)"; body="$(printf '%s' "$body_code" | sed '$d')"
check "different bytes status" "409" "$code"
check "different bytes error code" "repair-range-conflict" "$(printf '%s' "$body" | jq -r '.error')"

body_code="$(post_code /v1/streams/repair overlap.json)"
code="$(printf '%s' "$body_code" | tail -1)"; body="$(printf '%s' "$body_code" | sed '$d')"
check "overlap status" "409" "$code"
check "overlap error code" "repair-range-overlap" "$(printf '%s' "$body" | jq -r '.error')"

post /v1/streams/start badcrc-start.json >/dev/null
post /v1/streams/chunk badcrc-chunk.json >/dev/null
body_code="$(post_code /v1/streams/repair badcrc-repair.json)"
code="$(printf '%s' "$body_code" | tail -1)"; body="$(printf '%s' "$body_code" | sed '$d')"
check "bad CRC status" "400" "$code"
check "bad CRC error code" "repair-span-invalid" "$(printf '%s' "$body" | jq -r '.error')"
check "bad CRC reason located" "true" "$(printf '%s' "$body" | jq -r '.detail | contains("crc-mismatch")')"

body_code="$(post_code /v1/streams/repair length.json)"
code="$(printf '%s' "$body_code" | tail -1)"; body="$(printf '%s' "$body_code" | sed '$d')"
check "length mismatch status" "400" "$code"
check "length mismatch error code" "repair-length-mismatch" "$(printf '%s' "$body" | jq -r '.error')"

echo "== complete publish and lease boundary =="
post /v1/streams/publish pub-body.json > "$WORK/pub2.json"
check "complete generation" "2" "$(jq -r '.snapshot.generation' "$WORK/pub2.json")"
check "complete flag" "true" "$(jq -r '.snapshot.complete' "$WORK/pub2.json")"
check "complete gaps empty" "[]" "$(jq -c '.snapshot.gaps' "$WORK/pub2.json")"
check "complete events" '["ev-101","ev-102","ev-103"]' "$(jq -c '[.snapshot.events[].event_id]' "$WORK/pub2.json")"

curl -s -X POST "$B/v1/leases" -H 'Content-Type: application/json' \
  -d '{"session_id":"gap"}' > "$WORK/lease2.json"
L2="$(jq -r '.lease_id' "$WORK/lease2.json")"
curl -s "$B/v1/leases?lease_id=$L2" > "$WORK/lease2-view.json"
check "new lease generation" "2" "$(jq -r '.generation' "$WORK/lease2-view.json")"
check "old partial lease frozen generation" "1" \
  "$(curl -s "$B/v1/leases?lease_id=$L1" | jq -r '.generation')"
check "old partial lease still gap" "[[137,279]]" \
  "$(curl -s "$B/v1/leases?lease_id=$L1" | jq -c '[.gaps[] | [.start,.end]]')"
check "old partial lease still two events" '["ev-101","ev-103"]' \
  "$(curl -s "$B/v1/leases?lease_id=$L1" | jq -c '[.events[].event_id]')"

echo "== process restart against the same SQLite file =="
kill "$SRV_PID" 2>/dev/null || true
wait "$SRV_PID" 2>/dev/null || true
SRV_PID=""
start_server
check "after restart old lease generation" "1" \
  "$(curl -s "$B/v1/leases?lease_id=$L1" | jq -r '.generation')"
check "after restart old lease gap" "[[137,279]]" \
  "$(curl -s "$B/v1/leases?lease_id=$L1" | jq -c '[.gaps[] | [.start,.end]]')"
check "after restart new lease generation" "2" \
  "$(curl -s "$B/v1/leases?lease_id=$L2" | jq -r '.generation')"
check "after restart new lease events" '["ev-101","ev-102","ev-103"]' \
  "$(curl -s "$B/v1/leases?lease_id=$L2" | jq -c '[.events[].event_id]')"
curl -fsS "$B/v1/snapshots?session_id=gap" | jq -e '[.items[].generation] == [1,2]' >/dev/null
echo "  PASS  snapshot history generations [1,2] after restart"; PASS=$((PASS + 1))

echo
echo "HTTP walkthrough: $PASS passed, $FAIL failed"
if [[ "$FAIL" -ne 0 ]]; then
  echo "server log tail:" >&2; tail -40 "$WORK/server.log" >&2 || true
  exit 1
fi
