"""Auditpulse test suite.

Ensure the src-layout package is importable even when the suite is launched
without ``PYTHONPATH=src`` (the documented command sets it explicitly).
"""
import sys
from pathlib import Path

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))
