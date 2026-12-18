"""Make the cellular UE detector's test fixture from the NNE60 IQ capture.

Usage:
    PYTHONPATH= .venv/bin/python tests/fixtures/cell/make_nne60_fixture.py <capture.sc16>

The capture is the 2 s HCRO NNE60 (hcro-jet-001) grab of 2026-12-17 20:03:08
UTC (schedule 9ee8bf5f2c7e, 26 MS/s at 915 MHz, gain 35 dB); see
docs/debugging/2026-12-17_nne60-oob-lte-drx.md. It holds ten 1 ms full-band
LTE/NR uplink pulses. The fixture keeps only the per-row band level (the median
over bins of the pipeline's PSD grid: 2048 bins, 0.2 ms rows), about 10k
values, so the test does not need the 208 MB capture.
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np

from rfobserver.processing.spectral import PSDGridConfig, compute_psd_grid

RATE = 26_000_000
OUT = Path(__file__).with_name("nne60_20261217T200308_rowlevel.npz")


def row_levels_db(grid_db: np.ndarray) -> np.ndarray:
    try:
        from rfobserver.processing.cell_pulse import row_levels_db as real
    except ImportError:
        lin = np.median(10.0 ** (np.asarray(grid_db, dtype=np.float64) / 10.0), axis=1)
        return 10.0 * np.log10(np.maximum(lin, 1e-30))
    return real(grid_db)


def main(path: str) -> None:
    raw = np.fromfile(path, dtype=np.int16).astype(np.float32)
    iq = (raw[0::2] + 1j * raw[1::2]).astype(np.complex64) / 32768.0
    levels = []
    row_s = None
    step = 5120 * 500  # whole 0.2 ms slices (5120 samples), so rows stay contiguous
    cfg = PSDGridConfig(num_bins=2048, time_resolution_ms=0.2)
    for i in range(0, len(iq), step):
        res = compute_psd_grid(iq[i : i + step], RATE, cfg)
        levels.append(row_levels_db(res.grid))
        if row_s is None and len(res.time_axis) > 1:
            row_s = float(res.time_axis[1] - res.time_axis[0])
    lv = np.concatenate(levels).astype(np.float32)
    np.savez_compressed(OUT, levels=lv, row_s=np.float64(row_s))
    print(f"{len(lv)} rows of {row_s * 1e3:.4f} ms -> {OUT} ({OUT.stat().st_size} bytes)")


if __name__ == "__main__":
    main(sys.argv[1])
