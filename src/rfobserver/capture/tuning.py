"""Tune information recorded by a receiver when its LO locks.

Read by the pipeline right after ``start_streaming()`` returns, to know what
the hardware actually tuned to and when (see docs/superpowers/specs/
2026-12-14-fast-retune-design.md).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class TuneInfo:
    requested_hz: int
    center_freq_hz: float | None  # hardware read-back; None if not reported
    lo_locked: bool | None  # None = receiver has no lock sensor
    lo_lock_ms: float | None
    locked_device_time: float | None  # device seconds at lock; None without a device clock
    locked_host_time: float  # time.time() at lock


@dataclass(frozen=True)
class RetuneResult:
    """Outcome of ``StreamingProcessor.retune()``, reported at LO lock."""

    applied: str  # "radio" | "reconfigure" | "settings"
    requested_hz: int
    center_freq_hz: float | None
    lo_locked: bool | None
    lo_lock_ms: float | None
    stall_ms: float | None  # receiver thread took the retune -> start_cont
    valid_from_utc: str | None  # ISO-8601 UTC of the device time at lock
    stream_position: int | None  # ring total_written at the restart (= boundary)
    error: str | None = None  # set when the tune failed and the old frequency was restored

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
