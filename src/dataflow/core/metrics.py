"""Lightweight process resource metrics (memory, CPU time)."""

from __future__ import annotations

import os
import sys


def current_rss_bytes() -> int | None:
    """Resident set size of this process, or None when unavailable."""
    try:
        import psutil
    except ImportError:  # pragma: no cover - psutil is optional
        return None
    return int(psutil.Process(os.getpid()).memory_info().rss)


def peak_rss_bytes() -> int | None:
    """Peak resident set size of this process since start (Unix only)."""
    try:
        import resource
    except ImportError:  # pragma: no cover - Windows
        return None
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes, Linux reports kilobytes.
    return int(peak if sys.platform == "darwin" else peak * 1024)


def cpu_seconds() -> float:
    """Total user + system CPU time consumed by this process."""
    times = os.times()
    return times.user + times.system
