#!/usr/bin/env python3
"""Run the Auditpulse repair acceptance matrix outside the package CLI.

Usage:
    python3 scripts/verify_repair.py            # human-readable report
    python3 scripts/verify_repair.py --json     # machine-readable report

The script inserts the repository ``src`` layout on ``sys.path`` and runs the
same Workbench business logic as ``POST /v1/streams/repair`` and the
``auditpulse repair`` CLI. It exits non-zero if any acceptance check fails.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from auditpulse.repair_verify import format_report, run_repair_verification  # noqa: E402


def main(argv: list[str]) -> int:
    report = run_repair_verification()
    if "--json" in argv:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(format_report(report))
        print()
        print("Full evidence: python3 scripts/verify_repair.py --json")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
