"""Resolve every lease against its original snapshot generation."""
from auditpulse.session_store import AuditSessionStore, StoreError

from .contracts import LeaseView


def open_lease(store: AuditSessionStore, session_id: str) -> LeaseView:
    record = store.create_lease(session_id)
    return read_lease(store, record.lease_id)


def read_lease(store: AuditSessionStore, lease_id: str) -> LeaseView:
    record = store.lease(lease_id)
    snapshot = store.snapshot(record.generation)
    if snapshot.session_id != record.session_id:
        raise StoreError("lease session does not match snapshot")
    return LeaseView(
        record.lease_id,
        record.session_id,
        record.generation,
        snapshot.complete,
        snapshot.gaps,
        snapshot.digest,
        snapshot.events,
    )


def lease_view(
    store: AuditSessionStore,
    session_id: str,
    lease_id: str,
) -> dict[str, object]:
    view = read_lease(store, lease_id)
    if view.session_id != session_id:
        raise StoreError("lease does not belong to requested session")
    return view.payload()


def lease_event_ids(store: AuditSessionStore, lease_id: str) -> tuple[str, ...]:
    view = read_lease(store, lease_id)
    return tuple(event.event_id for event in view.events)


def lease_covers(store: AuditSessionStore, lease_id: str, event_id: str) -> bool:
    return any(event.event_id == event_id for event in read_lease(store, lease_id).events)


def lease_is_complete(store: AuditSessionStore, lease_id: str) -> bool:
    return read_lease(store, lease_id).complete


def lease_summary(store: AuditSessionStore, lease_id: str) -> dict[str, object]:
    view = read_lease(store, lease_id)
    return {
        "lease_id": view.lease_id,
        "session_id": view.session_id,
        "generation": view.generation,
        "complete": view.complete,
        "event_count": len(view.events),
        "gap_count": len(view.gaps),
        "digest": view.digest,
    }


def event_index(store: AuditSessionStore, lease_id: str) -> dict[str, object]:
    view = read_lease(store, lease_id)
    return {event.event_id: event.payload() for event in view.events}


def lease_gap_ranges(store: AuditSessionStore, lease_id: str) -> tuple[tuple[int, int], ...]:
    return tuple(
        (int(item["start"]), int(item["end"]))
        for item in read_lease(store, lease_id).gaps
    )


def require_complete_lease(store: AuditSessionStore, lease_id: str) -> LeaseView:
    view = read_lease(store, lease_id)
    if not view.complete or view.gaps:
        raise StoreError("snapshot lease is not complete")
    return view


def lease_event_payloads(store: AuditSessionStore, lease_id: str) -> tuple[dict, ...]:
    return tuple(event.payload() for event in read_lease(store, lease_id).events)


def find_lease_event(store: AuditSessionStore, lease_id: str, event_id: str):
    return next(
        (event for event in read_lease(store, lease_id).events
         if event.event_id == event_id),
        None,
    )


def compare_leases(store: AuditSessionStore, left_id: str, right_id: str) -> dict[str, object]:
    left = read_lease(store, left_id)
    right = read_lease(store, right_id)
    return {
        "same_generation": left.generation == right.generation,
        "same_digest": left.digest == right.digest,
        "left_ids": [event.event_id for event in left.events],
        "right_ids": [event.event_id for event in right.events],
    }


def lease_generation(store: AuditSessionStore, lease_id: str) -> int:
    return read_lease(store, lease_id).generation


def lease_digest(store: AuditSessionStore, lease_id: str) -> str:
    return read_lease(store, lease_id).digest


def lease_identity(store: AuditSessionStore, lease_id: str) -> tuple[str, str, int]:
    view = read_lease(store, lease_id)
    return view.lease_id, view.session_id, view.generation
