"""Decode exact UTF-8 JSON while retaining original frame intervals."""
import json
import re
import zlib

from auditpulse.framed_input import FaultFact, FrameFact

from .contracts import AuditEvent, EventSchemaError, GuardReport, frame_fault


REQUIRED = ("event_id", "revision", "actor", "action", "resource", "detail")
ACTIONS = {"read", "write", "update", "delete", "approve", "rollback"}
IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise EventSchemaError(f"duplicate-json-key:{key}")
        result[key] = value
    return result


def canonical_event(data: dict) -> str:
    return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def evaluate_frame(frame: FrameFact) -> AuditEvent:
    if zlib.crc32(frame.payload) != frame.declared_crc:
        raise EventSchemaError("crc-mismatch")
    try:
        text = frame.payload.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise EventSchemaError("invalid-utf8") from exc
    try:
        data = json.loads(text, object_pairs_hook=_unique_object)
    except json.JSONDecodeError as exc:
        raise EventSchemaError(f"invalid-json:{exc.pos}") from exc
    if not isinstance(data, dict):
        raise EventSchemaError("event-is-not-object")
    if set(data) != set(REQUIRED):
        raise EventSchemaError("event-field-set-mismatch")
    for field in REQUIRED:
        if field not in data:
            raise EventSchemaError(f"missing-field:{field}")
    event_id = data["event_id"]
    if not isinstance(event_id, str) or not IDENTIFIER.fullmatch(event_id):
        raise EventSchemaError("invalid-event-id")
    revision = data["revision"]
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        raise EventSchemaError("invalid-revision")
    if data["action"] not in ACTIONS:
        raise EventSchemaError("unsupported-action")
    for field in ("actor", "resource", "detail"):
        value = data[field]
        if not isinstance(value, str) or not value or len(value) > 4096:
            raise EventSchemaError(f"invalid-{field}")
    canonical = canonical_event(data)
    return AuditEvent(
        event_id,
        revision,
        data["actor"],
        data["action"],
        data["resource"],
        data["detail"],
        frame.start,
        frame.end,
        frame.payload_start,
        frame.payload_end,
        frame.payload_digest,
        canonical,
    )


def decode_frame(frame: FrameFact) -> tuple[AuditEvent | None, FaultFact | None]:
    if not frame.valid:
        return None, frame_fault(frame, "crc-mismatch")
    try:
        return evaluate_frame(frame), None
    except EventSchemaError as exc:
        return None, frame_fault(frame, str(exc))


def guard_frames(frames) -> GuardReport:
    events = []
    faults = []
    for frame in frames:
        event, fault = decode_frame(frame)
        if event is not None:
            events.append(event)
        if fault is not None:
            faults.append(fault)
    faults.sort(key=lambda row: (row.start, row.end, row.reason))
    return GuardReport(tuple(sorted(events, key=lambda row: (row.frame_start, row.frame_end))), tuple(faults))
