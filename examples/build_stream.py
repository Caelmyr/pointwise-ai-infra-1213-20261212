"""Build clean and damaged AUD1 samples from the example event list."""
import json
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from auditpulse.fixtures import build_stream  # noqa: E402


def main():
    events = json.loads((ROOT / "examples/events.json").read_text(encoding="utf-8"))
    payloads = [
        json.dumps(event, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        for event in events
    ]
    clean, ranges = build_stream(payloads)
    broken, broken_ranges = build_stream(payloads, corrupt_index=1)
    (ROOT / "examples/clean.aud").write_bytes(clean)
    (ROOT / "examples/broken.aud").write_bytes(broken)
    print(json.dumps({
        "clean_bytes": len(clean),
        "clean_ranges": ranges,
        "broken_bytes": len(broken),
        "broken_ranges": broken_ranges,
    }, sort_keys=True))


if __name__ == "__main__":
    main()
