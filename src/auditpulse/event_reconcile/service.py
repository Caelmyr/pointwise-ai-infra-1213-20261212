"""Apply exact replay and monotonic revision rules."""
from collections.abc import Iterable

from auditpulse.framed_input import FaultFact
from auditpulse.json_guard import AuditEvent

from .contracts import ReconcileResult


def reconcile_events(
    incoming: Iterable[AuditEvent],
    existing: Iterable[AuditEvent] = (),
) -> ReconcileResult:
    known: dict[tuple[str, int], AuditEvent] = {
        event.identity: event for event in existing
    }
    inserted = []
    replayed = []
    conflicts = []
    for event in sorted(incoming, key=lambda row: (row.frame_start, row.frame_end)):
        prior = known.get(event.identity)
        if prior is None:
            known[event.identity] = event
            inserted.append(event)
        elif prior.canonical == event.canonical:
            replayed.append(event)
        else:
            conflicts.append(FaultFact(
                event.frame_start,
                event.frame_end,
                f"conflicting-event:{event.event_id}:{event.revision}",
            ))
    current = current_events(known.values())
    return ReconcileResult(
        tuple(inserted),
        tuple(replayed),
        tuple(conflicts),
        current,
    )


def current_events(events: Iterable[AuditEvent]) -> tuple[AuditEvent, ...]:
    latest: dict[str, AuditEvent] = {}
    for event in events:
        prior = latest.get(event.event_id)
        if prior is None or event.revision > prior.revision:
            latest[event.event_id] = event
    return tuple(sorted(latest.values(), key=lambda row: (row.event_id, row.revision)))


def identity_index(events: Iterable[AuditEvent]) -> dict[tuple[str, int], AuditEvent]:
    return {event.identity: event for event in events}


def revision_counts(events: Iterable[AuditEvent]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for event in events:
        counts[event.event_id] = counts.get(event.event_id, 0) + 1
    return dict(sorted(counts.items()))


def history_by_event(events: Iterable[AuditEvent]) -> dict[str, tuple[AuditEvent, ...]]:
    grouped: dict[str, list[AuditEvent]] = {}
    for event in events:
        grouped.setdefault(event.event_id, []).append(event)
    return {
        event_id: tuple(sorted(items, key=lambda row: row.revision))
        for event_id, items in sorted(grouped.items())
    }


def conflict_ids(result: ReconcileResult) -> tuple[str, ...]:
    values = []
    for fault in result.conflicts:
        reason = fault.reason
        values.append(reason.split(":", 1)[-1])
    return tuple(sorted(values))


def accepted_identities(events: Iterable[AuditEvent]) -> tuple[tuple[str, int], ...]:
    return tuple(sorted({event.identity for event in events}))


def event_counts(result: ReconcileResult) -> dict[str, int]:
    return {
        "inserted": len(result.inserted),
        "replayed": len(result.replayed),
        "conflicts": len(result.conflicts),
        "current": len(result.current),
    }


def find_current(events: Iterable[AuditEvent], event_id: str) -> AuditEvent | None:
    return next((event for event in current_events(events) if event.event_id == event_id), None)


def history_lengths(events: Iterable[AuditEvent]) -> dict[str, int]:
    return {
        event_id: len(items)
        for event_id, items in history_by_event(events).items()
    }


def latest_revision(events: Iterable[AuditEvent], event_id: str) -> int | None:
    found = find_current(events, event_id)
    return None if found is None else found.revision


def same_content(left: AuditEvent, right: AuditEvent) -> bool:
    return left.identity == right.identity and left.canonical == right.canonical


def reconcile_summary(result: ReconcileResult) -> dict[str, object]:
    return {
        **event_counts(result),
        "event_ids": [event.event_id for event in result.current],
        "conflicts": list(conflict_ids(result)),
    }


def event_ids(result: ReconcileResult) -> tuple[str, ...]:
    return tuple(event.event_id for event in result.current)
