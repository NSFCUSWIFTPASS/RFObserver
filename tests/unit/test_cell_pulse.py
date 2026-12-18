"""Cellular UE detection, pure parts: full-band pulses from the per-row band
level (PulseFinder) and their grouping into DRX trains (TrainTracker).

The NNE60 fixture is the per-row level of a real 2 s HCRO capture with ten
1 ms out-of-band LTE/NR uplink pulses (docs/debugging/2026-12-17_nne60-oob-lte-drx.md).
"""

from __future__ import annotations

from pathlib import Path

import numpy as np

from rfobserver.processing.cell_pulse import PulseFinder, row_levels_db

FIXTURE = (
    Path(__file__).resolve().parents[1] / "fixtures" / "cell" / "nne60_20261217T200308_rowlevel.npz"
)
# Pulse starts measured on the IQ at 1 us (the debugging note's table), ms.
NNE60_STARTS_MS = [
    2.2867, 65.2872, 145.2874, 225.2875, 305.2872,
    625.2867, 945.2864, 1265.2862, 1585.2857, 1905.2565,
]  # fmt: skip
CHUNK = 197
ROW = 0.0002


def _nne60():
    d = np.load(FIXTURE)
    return d["levels"].astype(np.float64), float(d["row_s"])


def _feed(finder: PulseFinder, levels: np.ndarray, row_s: float, chunk: int = CHUNK):
    out = []
    for i in range(0, len(levels), chunk):
        out += finder.feed(levels[i : i + chunk], i * row_s, row_s)
    return out


def test_finds_the_ten_nne60_pulses():
    levels, row_s = _nne60()
    pulses = _feed(PulseFinder(rise_db=6.0), levels, row_s)
    assert len(pulses) == 10
    for p, want in zip(pulses, NNE60_STARTS_MS, strict=True):
        assert abs(p.start_s * 1e3 - want) <= 0.25, (p.start_s * 1e3, want)
        assert 0.6 <= p.duration_ms <= 2.2
        assert p.rise_db >= 10


def _flat(n: int, level: float = -100.0) -> np.ndarray:
    return np.full(n, level)


def test_pulse_across_a_chunk_boundary_is_one_pulse():
    levels = _flat(5000)
    levels[997:1002] = -85.0  # 5 rows = 1.0 ms, straddling the 1000-row boundary
    finder = PulseFinder(rise_db=6.0)
    pulses = finder.feed(levels[:1000], 0.0, ROW) + finder.feed(levels[1000:], 1000 * ROW, ROW)
    assert len(pulses) == 1
    assert abs(pulses[0].duration_ms - 1.0) <= 0.2
    assert abs(pulses[0].start_s - 997 * ROW) < 1e-9


def test_narrowband_burst_makes_no_pulse():
    rng = np.random.default_rng(1)
    grid = -100.0 + 10 * np.log10(rng.exponential(size=(5000, 2048)))
    grid[2000:2005, :614] += 30.0  # 30% of the bins, 1 ms
    pulses = PulseFinder(rise_db=6.0).feed(row_levels_db(grid), 0.0, ROW)
    assert pulses == []


def test_full_band_burst_in_a_grid_makes_a_pulse():
    rng = np.random.default_rng(2)
    grid = -100.0 + 10 * np.log10(rng.exponential(size=(5000, 2048)))
    grid[2000:2005, :] += 15.0
    pulses = PulseFinder(rise_db=6.0).feed(row_levels_db(grid), 0.0, ROW)
    assert len(pulses) == 1


def test_too_long_or_too_short_is_not_a_pulse():
    levels = _flat(10000)
    levels[3000:3002] = -85.0  # 0.4 ms
    levels[6000:6015] = -85.0  # 3.0 ms
    assert PulseFinder(rise_db=6.0).feed(levels, 0.0, ROW) == []


def test_reset_drops_an_open_pulse():
    levels = _flat(4000)
    levels[1998:2003] = -85.0
    finder = PulseFinder(rise_db=6.0)
    out = finder.feed(levels[:2000], 0.0, ROW)
    finder.reset()
    out += finder.feed(levels[2000:], 2000 * ROW, ROW)
    assert out == []


# -- TrainTracker --


def _tracker(**kw):
    from rfobserver.processing.cell_pulse import TrainTracker

    args = {"tol_ms": 0.4, "min_pulses": 4, "segment_s": 600.0}
    args.update(kw)
    return TrainTracker(**args)


def _p(t_s: float, dur_s: float = 0.001):
    from rfobserver.processing.cell_pulse import Pulse

    return Pulse(t_s, t_s + dur_s, -80.0, 15.0)


def test_nne60_pulses_make_one_train_on_80_ms():
    levels, row_s = _nne60()
    pulses = _feed(PulseFinder(rise_db=6.0), levels, row_s)
    tracker = _tracker()
    out = tracker.feed(pulses, len(levels) * row_s)
    out += tracker.flush()
    assert len(out) == 1
    train = out[0]
    assert train.grid_ms == 80
    assert train.cycles_ms == [80, 320]
    assert len(train.pulses) == 9  # pulse 1 (63 ms early) is not on the grid


def test_random_impulses_make_no_train():
    rng = np.random.default_rng(1)
    times = np.sort(rng.uniform(0, 600, 500))
    tracker = _tracker()
    out = []
    for t in times:
        out += tracker.feed([_p(float(t))], float(t) + 0.002)
    out += tracker.flush()
    assert out == []


def test_two_interleaved_ues_make_two_trains():
    a = [i * 0.320 for i in range(20)]
    b = [0.117 + i * 0.640 for i in range(20)]
    tracker = _tracker()
    out = []
    for t in sorted(a + b):
        out += tracker.feed([_p(t)], t + 0.002)
    out += tracker.flush()
    assert sorted(t.grid_ms for t in out) == [320, 640]


def test_short_grid_needs_twice_the_pulses():
    for n, want in ((6, 0), (8, 1)):
        tracker = _tracker()
        out = []
        for i in range(n):
            t = 1.0 + i * 0.020
            out += tracker.feed([_p(t)], t + 0.002)
        out += tracker.flush()
        assert len(out) == want, n


def test_train_ends_after_three_cycles_of_silence():
    tracker = _tracker()
    last = 0.0
    for i in range(10):
        last = i * 0.320
        assert tracker.feed([_p(last)], last + 0.002) == []
    assert tracker.feed([], last + 1.9) == []
    done = tracker.feed([], last + 2.1)
    assert len(done) == 1 and len(done[0].pulses) == 10


def test_hour_long_train_is_written_in_segments():
    tracker = _tracker(segment_s=600.0)
    period = 0.320
    out = []
    t_next = 0.0
    n = 0
    for sec in range(1, 3601):
        batch = []
        while t_next < sec and t_next < 3600:
            batch.append(_p(t_next))
            t_next = (n + 1) * period
            n += 1
        out += tracker.feed(batch, float(sec))
    out += tracker.flush()
    assert [t.segment for t in out] == [0, 1, 2, 3, 4, 5]
    for a, b in zip(out, out[1:], strict=False):
        assert b.start_s > a.end_s and b.start_s - a.end_s < 0.33
    assert abs(sum(len(t.pulses) for t in out) - 11250) <= 1
