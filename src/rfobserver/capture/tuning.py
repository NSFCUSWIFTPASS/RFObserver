"""Tune information recorded by a receiver when its LO locks.

Read by the pipeline right after ``start_streaming()`` returns, to know what
the hardware actually tuned to and when (see docs/superpowers/specs/
2026-12-14-fast-retune-design.md).
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class TuneInfo:
    requested_hz: int
    center_freq_hz: float | None  # hardware read-back; None if not reported
    lo_locked: bool | None  # None = receiver has no lock sensor
    lo_lock_ms: float | None
    locked_device_time: float | None  # device seconds at lock; None without a device clock
    locked_host_time: float  # time.time() at lock
