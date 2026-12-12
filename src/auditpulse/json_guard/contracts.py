"""Validated audit event and guard results."""
from dataclasses import dataclass
from hashlib import sha256
import json
from typing import Any

from auditpulse.framed_input import FaultFact, FrameFact


class EventSchemaError(ValueError):
    """A frame payload is not a valid audit event."""


@dataclass(frozen=True)
class AuditEvent:
    event_id: str
    revision: int
    actor: str
    action: str
    resource: str
    detail: str
    frame_start: int
    frame_end: int
    payload_start: int
    payload_end: int
    raw_digest: str
    canonical: str

    @property
    def identity(self) -> tuple[str, int]:
        return self.event_id, self.revision

    def data(self) -> dict[str, Any]:
        return json.loads(self.canonical)

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "AuditEvent":
        data = {
            "event_id": payload["event_id"],
            "revision": int(payload["revision"]),
            "actor": payload["actor"],
            "action": payload["action"],
            "resource": payload["resource"],
            "detail": payload["detail"],
        }
        canonical = json.dumps(
            data, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        )
        return cls(
            str(payload["event_id"]),
            int(payload["revision"]),
            str(payload["actor"]),
            str(payload["action"]),
            str(payload["resource"]),
            str(payload["detail"]),
            int(payload["frame_start"]),
            int(payload["frame_end"]),
            int(payload["payload_start"]),
            int(payload["payload_end"]),
            str(payload["raw_digest"]),
            canonical,
        )

    def payload(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "revision": self.revision,
            "actor": self.actor,
            "action": self.action,
            "resource": self.resource,
            "detail": self.detail,
            "frame_start": self.frame_start,
            "frame_end": self.frame_end,
            "payload_start": self.payload_start,
            "payload_end": self.payload_end,
            "raw_digest": self.raw_digest,
            "content_digest": sha256(self.canonical.encode("utf-8")).hexdigest(),
        }


@dataclass(frozen=True)
class GuardReport:
    events: tuple[AuditEvent, ...]
    faults: tuple[FaultFact, ...]

    def payload(self) -> dict[str, Any]:
        return {
            "events": [event.payload() for event in self.events],
            "faults": [fault.payload() for fault in self.faults],
        }


def frame_fault(frame: FrameFact, reason: str) -> FaultFact:
    return FaultFact(frame.start, frame.end, reason)
