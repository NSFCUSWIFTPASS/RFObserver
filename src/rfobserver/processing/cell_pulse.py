"""Cellular UE detection, pure parts.

A nearby LTE/NR phone or modem transmitting outside the tuned band shows up as
short bursts of energy across the whole band: each uplink report (one 1 ms
subframe) desenses the front end. The reports follow the UE's DRX timing
(TS 36.331 DRX-Config, TS 36.321 5.7), so they can be told apart from other
energy by timing alone. See docs/superpowers/specs/2026-12-18-cellular-ue-detector-design.md
and docs/debugging/2026-12-17_nne60-oob-lte-drx.md.

``PulseFinder`` finds the bursts ("pulses") in the per-row band level;
``TrainTracker`` groups one UE's pulses on a DRX grid into a train. Times are
on the stream sample clock (seconds), not wall time.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    from numpy.typing import NDArray

# Pulse length gate: one or two subframes, plus row quantisation.
PULSE_MIN_MS = 0.6
PULSE_MAX_MS = 2.2
# The floor: seeded from the median of the first SEED_S of rows (so a pulse
# early on is still found), then a slow moving average over rows not in a
# pulse.
SEED_S = 0.1
FLOOR_TAU_S = 2.0


def row_levels_db(grid_db: NDArray[Any]) -> NDArray[np.float64]:
    """Each PSD row's band level: the median over bins of the linear power, in
    dB. The median rises only when more than half the band rises, so a strong
    narrowband burst leaves it alone while a full-band pulse lifts it."""
    lin = np.median(10.0 ** (np.asarray(grid_db, dtype=np.float64) / 10.0), axis=1)
    return np.asarray(10.0 * np.log10(np.maximum(lin, 1e-30)))


@dataclass
class Pulse:
    """One full-band pulse, on the stream clock."""

    start_s: float
    end_s: float
    level_db: float  # the highest row level in the pulse
    rise_db: float  # that level over the floor

    @property
    def duration_ms(self) -> float:
        return (self.end_s - self.start_s) * 1e3


class PulseFinder:
    """Finds full-band pulses in the per-row band level, chunk by chunk.

    A pulse is a run of rows at least ``rise_db`` over the floor, lasting
    PULSE_MIN_MS to PULSE_MAX_MS. A run that reaches the end of a chunk stays
    open into the next one."""

    def __init__(self, rise_db: float) -> None:
        self.rise_db = float(rise_db)
        self.reset()

    def reset(self) -> None:
        """A capture break: drop the open pulse and the floor (re-seeded)."""
        self._floor: float | None = None
        self._seed: list[tuple[NDArray[np.float64], float, float]] = []
        self._seed_s = 0.0
        self._open: tuple[float, int, float] | None = None  # start_s, rows, peak level
        # The first row after a reset: a run already high there began before
        # the break, so its start is unknown and it is not a pulse.
        self._fresh = True
        self._cut = False

    def feed(self, levels_db: NDArray[Any], t0_s: float, row_s: float) -> list[Pulse]:
        """Take one chunk's row levels (dB), its first row's stream time and
        the row length; return the pulses that ended in it."""
        levels = np.asarray(levels_db, dtype=np.float64)
        if self._floor is None:
            self._seed.append((levels, t0_s, row_s))
            self._seed_s += len(levels) * row_s
            if self._seed_s < SEED_S:
                return []
            self._floor = float(np.median(np.concatenate([s[0] for s in self._seed])))
            seeded, self._seed = self._seed, []
            out: list[Pulse] = []
            for lv, t0, rs in seeded:
                out += self._scan(lv, t0, rs)
            return out
        return self._scan(levels, t0_s, row_s)

    def _scan(self, levels: NDArray[np.float64], t0_s: float, row_s: float) -> list[Pulse]:
        assert self._floor is not None
        floor = self._floor
        above = levels >= floor + self.rise_db
        out: list[Pulse] = []
        i = 0
        n = len(levels)
        if self._fresh and n:
            self._fresh = False
            self._cut = bool(above[0])
        while i < n:
            if self._open is None:
                nxt = np.flatnonzero(above[i:])
                if len(nxt) == 0:
                    break
                i += int(nxt[0])
                self._open = (t0_s + i * row_s, 0, -math.inf)
            # Extend the open pulse over consecutive rows above.
            stop = np.flatnonzero(~above[i:])
            j = n if len(stop) == 0 else i + int(stop[0])
            start_s, rows, peak = self._open
            peak = max(peak, float(levels[i:j].max())) if j > i else peak
            self._open = (start_s, rows + (j - i), peak)
            if j == n:
                break  # still open at the chunk's end
            start_s, rows, peak = self._open
            self._open = None
            dur_ms = rows * row_s * 1e3
            if self._cut:
                self._cut = False
            elif PULSE_MIN_MS <= dur_ms <= PULSE_MAX_MS:
                out.append(Pulse(start_s, start_s + rows * row_s, peak, peak - floor))
            i = j
        # A run open past PULSE_MAX_MS can never pass: drop it now.
        if self._open is not None and self._open[1] * row_s * 1e3 > PULSE_MAX_MS:
            self._open = None
            self._cut = False
        quiet = levels[~above]
        if len(quiet):
            a = 1.0 - math.exp(-len(levels) * row_s / FLOOR_TAU_S)
            self._floor = floor + a * (float(np.median(quiet)) - floor)
        return out
