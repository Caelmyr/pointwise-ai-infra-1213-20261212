"""Deterministic AUD1 stream samples."""
import json

from .framed_input import END_MARKER, MAGIC, encode_frame


def sample_events():
    return [
        {
            "event_id": "ev-101",
            "revision": 1,
            "actor": "approval",
            "action": "approve",
            "resource": "invoice/7",
            "detail": "审批通过🔎",
        },
        {
            "event_id": "ev-102",
            "revision": 2,
            "actor": "config",
            "action": "update",
            "resource": "audit/policy",
            "detail": "引号\"与换行\\n保持",
        },
        {
            "event_id": "ev-103",
            "revision": 1,
            "actor": "security",
            "action": "rollback",
            "resource": "审计/策略",
            "detail": "权限已回滚",
        },
    ]


def event_payloads(count: int):
    base = sample_events()
    if count <= 0:
        return []
    payloads = []
    for index in range(count):
        event = dict(base[index % len(base)])
        event["event_id"] = f"bench-{index:06d}"
        event["revision"] = 1 + index // 100000
        payloads.append(
            json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        )
    return payloads


def build_stream(payloads, corrupt_index: int | None = None):
    data = bytearray(MAGIC)
    ranges = []
    for index, payload in enumerate(payloads):
        start = len(data)
        frame = bytearray(encode_frame(payload))
        if corrupt_index is not None and index == corrupt_index:
            frame[8] ^= 0xFF
        data.extend(frame)
        ranges.append((start, len(data)))
    data.extend(END_MARKER)
    return bytes(data), tuple(ranges)


def sample_stream(corrupt_middle=False):
    payloads = [
        json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        for event in sample_events()
    ]
    return build_stream(payloads, 1 if corrupt_middle else None)
