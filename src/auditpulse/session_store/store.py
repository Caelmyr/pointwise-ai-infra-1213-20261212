"""Transactional storage for parser checkpoints and audit snapshots."""
from contextlib import contextmanager
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterable, Iterator

from auditpulse.adoption_policy import AdoptionPlan
from auditpulse.framed_input import FaultFact, FrameFact
from auditpulse.json_guard import AuditEvent

from .contracts import LeaseRecord, SessionState, SnapshotRecord, StoreError


SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS sessions (
    session_id TEXT PRIMARY KEY,
    pending BLOB NOT NULL,
    position INTEGER NOT NULL,
    magic_seen INTEGER NOT NULL,
    ended INTEGER NOT NULL,
    fatal INTEGER NOT NULL,
    revision INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS frames (
    session_id TEXT NOT NULL,
    frame_start INTEGER NOT NULL,
    frame_end INTEGER NOT NULL,
    payload_start INTEGER NOT NULL,
    payload_end INTEGER NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    PRIMARY KEY(session_id, frame_start)
);
CREATE TABLE IF NOT EXISTS faults (
    session_id TEXT NOT NULL,
    range_start INTEGER NOT NULL,
    range_end INTEGER NOT NULL,
    reason TEXT NOT NULL,
    PRIMARY KEY(session_id, range_start, range_end, reason)
);
CREATE TABLE IF NOT EXISTS events (
    session_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    frame_start INTEGER NOT NULL,
    PRIMARY KEY(session_id, event_id, revision)
);
CREATE TABLE IF NOT EXISTS snapshots (
    generation INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT NOT NULL,
    complete INTEGER NOT NULL,
    digest TEXT NOT NULL,
    gaps_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS snapshot_events (
    generation INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY(generation, event_id, revision)
);
CREATE TABLE IF NOT EXISTS leases (
    lease_id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    generation INTEGER NOT NULL
);
"""


class AuditSessionStore:
    def __init__(self, path: str = ":memory:"):
        self.path = path
        if path != ":memory:":
            Path(path).expanduser().parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(path, check_same_thread=False)
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(SCHEMA)

    def close(self):
        self.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        try:
            self.connection.execute("BEGIN IMMEDIATE")
            yield self.connection
        except Exception:
            self.connection.rollback()
            raise
        else:
            self.connection.commit()

    def state(self, session_id: str) -> SessionState | None:
        row = self.connection.execute(
            "SELECT * FROM sessions WHERE session_id=?", (session_id,)
        ).fetchone()
        if row is None:
            return None
        return SessionState(
            row["session_id"],
            bytes(row["pending"]),
            int(row["position"]),
            bool(row["magic_seen"]),
            bool(row["ended"]),
            bool(row["fatal"]),
            int(row["revision"]),
        )

    def checkpoint(
        self,
        session_id: str,
        pending: bytes,
        position: int,
        magic_seen: bool,
        ended: bool,
        fatal: bool,
        frames: Iterable[FrameFact],
        faults: Iterable[FaultFact],
        events: Iterable[AuditEvent],
    ) -> SessionState:
        with self.transaction() as connection:
            previous = connection.execute(
                "SELECT revision FROM sessions WHERE session_id=?", (session_id,)
            ).fetchone()
            revision = 1 if previous is None else int(previous["revision"]) + 1
            connection.execute(
                "INSERT INTO sessions VALUES(?,?,?,?,?,?,?) "
                "ON CONFLICT(session_id) DO UPDATE SET pending=excluded.pending,"
                "position=excluded.position,magic_seen=excluded.magic_seen,"
                "ended=excluded.ended,fatal=excluded.fatal,revision=excluded.revision",
                (
                    session_id, pending, position, int(magic_seen),
                    int(ended), int(fatal), revision,
                ),
            )
            for frame in frames:
                status = "valid" if frame.valid else "crc-error"
                reason = "" if frame.valid else "crc-mismatch"
                connection.execute(
                    "INSERT OR REPLACE INTO frames VALUES(?,?,?,?,?,?,?,?)",
                    (
                        session_id, frame.start, frame.end,
                        frame.payload_start, frame.payload_end,
                        status, reason, frame.payload_digest,
                    ),
                )
            for fault in faults:
                connection.execute(
                    "INSERT OR IGNORE INTO faults VALUES(?,?,?,?)",
                    (session_id, fault.start, fault.end, fault.reason),
                )
            for event in events:
                connection.execute(
                    "INSERT OR IGNORE INTO events VALUES(?,?,?,?,?)",
                    (
                        session_id, event.event_id, event.revision,
                        json.dumps(event.payload(), ensure_ascii=False, sort_keys=True),
                        event.frame_start,
                    ),
                )
        return SessionState(
            session_id, pending, position, magic_seen, ended, fatal, revision
        )

    def events(self, session_id: str) -> tuple[AuditEvent, ...]:
        rows = self.connection.execute(
            "SELECT payload FROM events WHERE session_id=? "
            "ORDER BY event_id,revision",
            (session_id,),
        )
        return tuple(
            AuditEvent.from_payload(json.loads(row["payload"])) for row in rows
        )

    def faults(self, session_id: str) -> tuple[FaultFact, ...]:
        rows = self.connection.execute(
            "SELECT range_start,range_end,reason FROM faults "
            "WHERE session_id=? ORDER BY range_start,range_end,reason",
            (session_id,),
        )
        return tuple(
            FaultFact(row["range_start"], row["range_end"], row["reason"])
            for row in rows
        )

    def frames(self, session_id: str) -> tuple[dict[str, Any], ...]:
        rows = self.connection.execute(
            "SELECT * FROM frames WHERE session_id=? ORDER BY frame_start",
            (session_id,),
        )
        return tuple(dict(row) for row in rows)

    def publish(
        self,
        session_id: str,
        plan: AdoptionPlan,
    ) -> SnapshotRecord:
        with self.transaction() as connection:
            prior = connection.execute(
                "SELECT generation FROM snapshots WHERE session_id=? "
                "AND digest=? ORDER BY generation DESC LIMIT 1",
                (session_id, plan.evidence_digest),
            ).fetchone()
            if prior is not None:
                generation = int(prior["generation"])
            else:
                cursor = connection.execute(
                    "INSERT INTO snapshots VALUES(NULL,?,?,?,?)",
                    (
                        session_id,
                        int(plan.complete),
                        plan.evidence_digest,
                        json.dumps(
                            [gap.payload() for gap in plan.gaps],
                            ensure_ascii=False,
                            sort_keys=True,
                        ),
                    ),
                )
                generation = int(cursor.lastrowid)
                for event in plan.events:
                    connection.execute(
                        "INSERT INTO snapshot_events VALUES(?,?,?,?)",
                        (
                            generation,
                            event.event_id,
                            event.revision,
                            json.dumps(
                                event.payload(), ensure_ascii=False, sort_keys=True
                            ),
                        ),
                    )
        return self.snapshot(generation)

    def snapshot(self, generation: int) -> SnapshotRecord:
        row = self.connection.execute(
            "SELECT * FROM snapshots WHERE generation=?", (generation,)
        ).fetchone()
        if row is None:
            raise StoreError("unknown snapshot generation")
        events = self.connection.execute(
            "SELECT payload FROM snapshot_events WHERE generation=? "
            "ORDER BY event_id,revision",
            (generation,),
        )
        return SnapshotRecord(
            generation,
            row["session_id"],
            bool(row["complete"]),
            row["digest"],
            tuple(json.loads(row["gaps_json"])),
            tuple(AuditEvent.from_payload(json.loads(item["payload"])) for item in events),
        )

    def latest_snapshot(self, session_id: str) -> SnapshotRecord | None:
        row = self.connection.execute(
            "SELECT generation FROM snapshots WHERE session_id=? "
            "ORDER BY generation DESC LIMIT 1",
            (session_id,),
        ).fetchone()
        return None if row is None else self.snapshot(int(row["generation"]))

    def snapshots(self, session_id: str | None = None) -> tuple[SnapshotRecord, ...]:
        if session_id is None:
            rows = self.connection.execute(
                "SELECT generation FROM snapshots ORDER BY generation"
            )
        else:
            rows = self.connection.execute(
                "SELECT generation FROM snapshots WHERE session_id=? ORDER BY generation",
                (session_id,),
            )
        return tuple(self.snapshot(int(row["generation"])) for row in rows)

    def create_lease(self, session_id: str) -> LeaseRecord:
        snapshot = self.latest_snapshot(session_id)
        if snapshot is None:
            raise StoreError("session has no active snapshot")
        material = f"{session_id}\0{snapshot.generation}\0{time.time_ns()}"
        lease_id = sha256(material.encode("utf-8")).hexdigest()
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO leases VALUES(?,?,?)",
                (lease_id, session_id, snapshot.generation),
            )
        return LeaseRecord(lease_id, session_id, snapshot.generation)

    def lease(self, lease_id: str) -> LeaseRecord:
        row = self.connection.execute(
            "SELECT * FROM leases WHERE lease_id=?", (lease_id,)
        ).fetchone()
        if row is None:
            raise StoreError("unknown snapshot lease")
        return LeaseRecord(row["lease_id"], row["session_id"], int(row["generation"]))

    def leases(self) -> tuple[LeaseRecord, ...]:
        rows = self.connection.execute(
            "SELECT * FROM leases ORDER BY rowid"
        )
        return tuple(
            LeaseRecord(row["lease_id"], row["session_id"], int(row["generation"]))
            for row in rows
        )

    def summary(self, session_id: str) -> dict[str, Any]:
        state = self.state(session_id)
        latest = self.latest_snapshot(session_id)
        return {
            "session": None if state is None else state.payload(),
            "frame_count": len(self.frames(session_id)),
            "fault_count": len(self.faults(session_id)),
            "event_count": len(self.events(session_id)),
            "latest_snapshot": None if latest is None else latest.payload(),
        }
