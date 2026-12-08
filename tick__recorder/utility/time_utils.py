"""Time utilities — UTC helpers used across the codebase."""

from __future__ import annotations

from datetime import UTC, datetime

_NS_PER_SEC = 1_000_000_000
_NS_PER_DAY = 86_400 * _NS_PER_SEC  # ns in 24h; UTC days are always 86400s

def utc_now_iso() -> str:
    """Current UTC time as ISO 8601 string, e.g. 2026-10-29T14:30:00.123456Z."""
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def utc_day_window(ns: int) -> tuple[int, int, str]:
    """(start_ns, end_ns, 'YYYY-MM-DD') of the UTC day containing ns.

    Boundary invariant:
        `start_ns <= ns < end_ns`, where `end_ns - start_ns == 86_400_000_000_000`
        (exact 24h UTC day, no DST).

    Precision guarantee:
        `start` is snapped to an exact multiple of `_NS_PER_DAY`, which guarantees at least 11 trailing 
        zers in nanosecond resolution. Dividing by `_NS_PER_SEC` (10^9) to convert for `datetime.fromtimestamp()`
        therefore leaves zero remainder and never involves floating-point math. 
    """

    start = ns - (ns % _NS_PER_DAY)
    day = datetime.fromtimestamp(start // _NS_PER_SEC, UTC).strftime("%Y-%m-%d")
    return start, start + _NS_PER_DAY, day