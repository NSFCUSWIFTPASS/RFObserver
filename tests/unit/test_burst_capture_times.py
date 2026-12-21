"""Burst times are when the signal arrived, however late detection runs."""

from __future__ import annotations

import time
from types import SimpleNamespace

import numpy as np
import pytest

from rfobserver.pipeline.streaming import _STOP
from rfobserver.processing.spectral import PSDGridResult
from tests.unit.test_recording_gaps import _proc


@pytest.mark.parametrize("lag", [0.4, 1.4])
def test_a_burst_is_stamped_with_its_capture_time(tmp_path, monkeypatch, lag):
    proc = _proc(tmp_path)
    proc._running = True
    s, ss = proc._settings, proc._slice_samples
    tres = ss / float(s.BANDWIDTH)
    rows = s.BURST_EVAL_INTERVAL_ROWS
    rng = np.random.default_rng(0)
    out = []
    proc._loop = object()
    monkeypatch.setattr(
        proc, "_burst_handoff", SimpleNamespace(submit=lambda _l, item: out.extend(item[0]))
    )
    span = 2 * rows * tres
    t0 = time.time() - span - lag  # the last row arrived ``lag`` ago
    for i in range(2):
        grid = rng.normal(-110, 0.5, (rows, s.NUM_FFT_BINS)).astype(np.float32)
        if i == 0:
            grid[300:700, 10:14] = -50.0
        psd = PSDGridResult(
            grid=grid,
            time_axis=np.arange(rows) * tres,
            freq_axis=np.fft.fftshift(np.fft.fftfreq(s.NUM_FFT_BINS, 1.0 / s.BANDWIDTH)),
            ffts_per_slice=1,
            total_ffts=rows,
        )
        proc._burst_queue.put((psd, 915e6, i, i * rows * ss, t0 + i * rows * tres))
    proc._burst_queue.put(_STOP)
    proc._burst_detection_loop()
    assert len(out) == 1
    assert out[0].start_time.timestamp() == pytest.approx(t0 + 300 * tres, abs=0.002)
    assert out[0].stop_time.timestamp() == pytest.approx(t0 + 700 * tres, abs=0.002)
