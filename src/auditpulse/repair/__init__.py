"""Absolute-range repair channel for damaged audit frames."""
from .service import RepairVerification, verify_repair_span

__all__ = ["RepairVerification", "verify_repair_span"]
