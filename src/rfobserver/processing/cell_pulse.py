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
# A step in the band level (a strong wideband signal switching on, a gain
# change) can leave no row under floor + rise, and the moving average then
# never moves: after this long with no quiet row, the floor is re-taken from
# the median of the latest chunk.
REFLOOR_S = 0.25


def row_levels_db(grid_db: NDArray[Any]) -> NDArray[np.float64]:
    """Each PSD row's band level: the median over bins, in dB. The median rises
    only when more than half the band rises, so a strong narrowband burst
    leaves it alone while a full-band pulse lifts it. Taken on the dB values
    directly: the median commutes with the (monotonic) dB scale, so no
    per-element conversion to linear power is needed (with an even number of
    bins it averages the two middle values in dB, a negligible difference)."""
    return np.asarray(np.median(np.asarray(grid_db, dtype=np.float64), axis=1))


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
        self._loud_s = 0.0  # time since the last row under floor + rise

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
        # A run open past PULSE_MAX_MS can never pass: drop it now, and the
        # rest of it in the next chunk too (cut), or its tail would look like
        # a short pulse.
        if self._open is not None and self._open[1] * row_s * 1e3 > PULSE_MAX_MS:
            self._open = None
            self._cut = True
        quiet = levels[~above]
        if len(quiet):
            self._loud_s = 0.0
            a = 1.0 - math.exp(-len(levels) * row_s / FLOOR_TAU_S)
            self._floor = floor + a * (float(np.median(quiet)) - floor)
        else:
            self._loud_s += len(levels) * row_s
            if self._loud_s >= REFLOOR_S and n:
                # The level stepped up: start the floor over from here. A run
                # still high at the chunk's end began before the new floor.
                self._floor = float(np.median(levels))
                self._loud_s = 0.0
                self._open = None
                self._cut = bool(levels[-1] >= self._floor + self.rise_db)
        return out


# DRX cycles a UE can be given, ms: the union of longDRX-CycleStartOffset and
# shortDRX-Cycle in TS 36.331 DRX-Config (10 ms and up; shorter short cycles
# are not distinguishable from activity).
ALLOWED_CYCLES_MS: tuple[int, ...] = (
    10, 20, 32, 40, 64, 80, 128, 160, 256, 320, 512, 640, 1024, 1280, 2048, 2560,
)  # fmt: skip
# Grids under this need twice the pulses: random impulses hit a 10 or 20 ms
# grid far more often than an 80 ms one.
SHORT_GRID_MS = 64
# How long a lone pulse waits for a partner: three of the longest cycle.
LONE_WAIT_S = 3 * ALLOWED_CYCLES_MS[-1] / 1000.0
# A train ends after max(3 x its largest cycle, this) of silence.
MIN_SILENCE_S = 2.0
MAX_CANDIDATES = 64


@dataclass
class Train:
    """One UE's pulses on a DRX grid (one written segment of them)."""

    pulses: list[Pulse]
    grid_ms: int
    cycles_ms: list[int]
    segment: int = 0

    @property
    def start_s(self) -> float:
        return self.pulses[0].start_s

    @property
    def end_s(self) -> float:
        return self.pulses[-1].end_s


class _Group:
    """A candidate or confirmed train while it is open."""

    __slots__ = ("anchor_s", "grid_ms", "cycles", "pulses", "last_s", "confirmed", "segment",
                 "seg_start_s", "total", "direct")  # fmt: skip

    def __init__(self, p: Pulse) -> None:
        self.anchor_s = p.start_s
        self.grid_ms: int | None = None
        self.cycles: set[int] = set()
        self.pulses = [p]
        self.last_s = p.start_s
        self.confirmed = False
        self.segment = 0
        self.seg_start_s = p.start_s
        self.total = 1  # pulses in the whole train, every segment
        # Gaps that are themselves one allowed cycle (not k > 1 of the grid):
        # a train needs several, which random impulses rarely make.
        self.direct = 0


def _fits(gap_ms: float, cycle_ms: int, tol_ms: float) -> bool:
    k = round(gap_ms / cycle_ms)
    return k >= 1 and abs(gap_ms - k * cycle_ms) <= tol_ms


class TrainTracker:
    """Groups pulses into DRX trains by timing.

    A candidate takes a pulse when every offset from its first pulse is a
    whole number of some allowed cycle, within ``tol_ms``; its grid is the
    largest such cycle. It is a confirmed train at ``min_pulses`` pulses
    (twice that on a grid under SHORT_GRID_MS) with ``min_pulses - 1`` (or
    twice) gaps that are each one allowed cycle. A confirmed train's grid is
    fixed and each new pulse is checked against the gap from the previous one,
    so drift between the UE's clock and the sample clock (a few ppm) never
    adds up. Confirmed trains are returned when they fall silent, and in
    ``segment_s`` pieces while they last."""

    def __init__(self, *, tol_ms: float, min_pulses: int, segment_s: float) -> None:
        self.tol_ms = float(tol_ms)
        self.min_pulses = int(min_pulses)
        self.segment_s = float(segment_s)
        self._groups: list[_Group] = []
        self.stats: dict[str, int] = {
            "pulses": 0,
            "candidates": 0,
            "dropped_candidates": 0,
            "trains": 0,
            "open_trains": 0,
        }

    def _grid_for(self, g: _Group, p: Pulse) -> int | None:
        """The grid ``g`` would have with ``p`` added, or None if it does not fit."""
        new_ms = (p.start_s - g.anchor_s) * 1e3
        if g.confirmed:
            # A confirmed train's grid is fixed: only the gap from its last
            # pulse is checked (O(1), and immune to clock drift).
            assert g.grid_ms is not None
            gap_ms = (p.start_s - g.last_s) * 1e3
            return g.grid_ms if _fits(gap_ms, g.grid_ms, self.tol_ms) else None
        # A candidate has at most 2 x min_pulses pulses: re-fit the grid.
        offsets = [(q.start_s - g.anchor_s) * 1e3 for q in g.pulses[1:]] + [new_ms]
        for c in sorted(ALLOWED_CYCLES_MS, reverse=True):
            if g.grid_ms is not None and c > g.grid_ms:
                continue
            if all(_fits(x, c, self.tol_ms) for x in offsets):
                return c
        return None

    def _needed(self, grid_ms: int) -> int:
        return self.min_pulses * (2 if grid_ms < SHORT_GRID_MS else 1)

    def _direct(self, g: _Group, p: Pulse) -> bool:
        """Whether the gap from ``g``'s last pulse to ``p`` is one allowed cycle."""
        gap_ms = (p.start_s - g.last_s) * 1e3
        return any(abs(gap_ms - c) <= self.tol_ms for c in ALLOWED_CYCLES_MS)

    def _add(self, g: _Group, p: Pulse, grid: int) -> list[Train]:
        out: list[Train] = []
        if g.confirmed and p.start_s - g.seg_start_s >= self.segment_s:
            out.append(self._train(g))
            g.segment += 1
            g.pulses = []
            g.seg_start_s = p.start_s
            # Offsets stay relative to the anchor; keep it as the first pulse.
        gap_ms = (p.start_s - g.last_s) * 1e3
        for c in ALLOWED_CYCLES_MS:
            if abs(gap_ms - c) <= self.tol_ms:
                g.cycles.add(c)
                g.direct += 1
                break
        g.grid_ms = grid
        g.pulses.append(p)
        g.last_s = p.start_s
        g.total += 1
        need = self._needed(grid)
        if not g.confirmed and g.total >= need and g.direct >= need - 1:
            g.confirmed = True
        return out

    def _train(self, g: _Group) -> Train:
        assert g.grid_ms is not None
        self.stats["trains"] += 1
        return Train(list(g.pulses), g.grid_ms, sorted(g.cycles), g.segment)

    def _silence_s(self, g: _Group) -> float:
        if g.grid_ms is None:
            return LONE_WAIT_S
        biggest = max([*g.cycles, g.grid_ms])
        return max(3 * biggest / 1000.0, MIN_SILENCE_S)

    def feed(self, pulses: list[Pulse], now_s: float) -> list[Train]:
        """Take pulses (in time order) seen up to ``now_s``; return the trains
        that ended or finished a segment."""
        out: list[Train] = []
        for p in pulses:
            self.stats["pulses"] += 1
            out += self._expire(p.start_s)
            # A confirmed train wins a pulse, then a group whose gap to it is
            # one cycle, then the larger grid: random candidates (many, with
            # loose k x cycle fits) must not take a real train's pulses.
            best: tuple[tuple[int, int, int], int, _Group] | None = None
            for g in self._groups:
                grid = self._grid_for(g, p)
                if grid is None:
                    continue
                key = (int(g.confirmed), int(self._direct(g, p)), grid)
                if best is None or key > best[0]:
                    best = (key, grid, g)
            if best is not None:
                out += self._add(best[2], p, best[1])
                continue
            self._groups.append(_Group(p))
            self.stats["candidates"] += 1
            unconfirmed = [g for g in self._groups if not g.confirmed]
            if len(unconfirmed) > MAX_CANDIDATES:
                self._groups.remove(unconfirmed[0])
                self.stats["dropped_candidates"] += 1
        out += self._expire(now_s)
        self.stats["open_trains"] = sum(1 for g in self._groups if g.confirmed)
        return out

    def _expire(self, now_s: float) -> list[Train]:
        out: list[Train] = []
        keep: list[_Group] = []
        for g in self._groups:
            if now_s - g.last_s <= self._silence_s(g):
                keep.append(g)
            elif g.confirmed:
                if g.pulses:
                    out.append(self._train(g))
            else:
                self.stats["dropped_candidates"] += 1
        self._groups = keep
        return out

    def flush(self) -> list[Train]:
        """A break or stop: return the confirmed trains, drop the candidates."""
        out = [self._train(g) for g in self._groups if g.confirmed and g.pulses]
        self.stats["dropped_candidates"] += sum(1 for g in self._groups if not g.confirmed)
        self._groups = []
        self.stats["open_trains"] = 0
        return out
