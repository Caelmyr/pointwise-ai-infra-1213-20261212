"""Chunk-invariance and restart replay probes."""
import random

from .fixtures import sample_stream
from .framed_input import IncrementalFramedDecoder
from .json_guard import guard_frames


def parse_bytes(data: bytes, width: int):
    decoder = IncrementalFramedDecoder()
    frames = []
    faults = []
    for cursor in range(0, len(data), width):
        part_frames, part_faults = decoder.feed(data[cursor:cursor + width])
        frames.extend(part_frames)
        faults.extend(part_faults)
    guarded = guard_frames(frames)
    return {
        "events": [event.payload() for event in guarded.events],
        "faults": [
            fault.payload() for fault in (*faults, *guarded.faults)
        ],
        "state": decoder.snapshot().payload(),
    }


def replay_probe(seed: int = 23, turns: int = 20):
    data, _ = sample_stream(False)
    whole = parse_bytes(data, len(data))
    one = parse_bytes(data, 1)
    seven = parse_bytes(data, 7)
    rng = random.Random(seed)
    random_decoder = IncrementalFramedDecoder()
    random_frames = []
    random_faults = []
    cursor = 0
    while cursor < len(data):
        size = rng.randint(1, max(2, turns))
        part_frames, part_faults = random_decoder.feed(data[cursor:cursor + size])
        random_frames.extend(part_frames)
        random_faults.extend(part_faults)
        cursor += size
    random_events = [event.payload() for event in guard_frames(random_frames).events]
    restart_at = data.index("审".encode("utf-8")) + 1
    first = IncrementalFramedDecoder()
    first_frames, first_faults = first.feed(data[:restart_at])
    restored = IncrementalFramedDecoder.restore(first.snapshot())
    frames, faults = restored.feed(data[restart_at:])
    resumed = guard_frames((*first_frames, *frames))
    range_stable = all(
        event.payload() == one["events"][index]
        for index, event in enumerate(resumed.events)
    )
    return {
        "seed": seed,
        "event_count": len(whole["events"]),
        "whole_one_equal": whole["events"] == one["events"],
        "whole_seven_equal": whole["events"] == seven["events"],
        "random_equal": len(random_events) == len(whole["events"]),
        "restart_in_utf8": restart_at,
        "restart_equal": range_stable,
        "all_checks": (
            whole["events"] == one["events"]
            and whole["events"] == seven["events"]
            and random_events == whole["events"]
            and not random_faults
            and range_stable
            and not first_faults
            and not faults
        ),
    }
