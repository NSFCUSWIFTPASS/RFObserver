"""Every chunk carries the frequency it was received at.

PSD results, recordings, grids and the burst detector used to read the centre
frequency from settings (at a config-generation change, or when a recording
finished), so a chunk queued before a reconfigure but dispatched after it, or a
recording that spans a retune, was labelled with the new frequency.
"""

from __future__ import annotations

import asyncio
import json
import threading
from typing import TYPE_CHECKING, Any

import numpy as np

from rfobserver.pipeline import streaming
from rfobserver.pipeline.streaming import _STOP
from rfobserver.processing.spectral import PSDGridConfig, compute_psd_grid
from tests.unit.test_recording_gaps import _proc

if TYPE_CHECKING:
    from pathlib import Path

    import pytest


def test_dispatch_labels_from_chunk_not_settings(tmp_path: Path) -> None:
    proc = _proc(tmp_path)
    proc._running = True
    results: list[Any] = []
    handled = threading.Event()

    def record(cr: Any) -> None:
        results.append(cr)
        handled.set()

    proc._handle_chunk_result = record  # type: ignore[method-assign]

    rng = np.random.default_rng(0)
    buf = rng.integers(-(2**31), 2**31, proc._chunk_samples, dtype=np.int64).astype(np.int32)
    proc._chunk_queue.put((buf, 0.0, 0, None, 915_000_000))
    # A reconfigure lands after the chunk was queued at 915 MHz.
    proc._settings.FREQUENCY_START = 2_450_000_000
    proc._settings.FREQUENCY_END = 2_450_000_000
    proc._config_generation += 1

    t = threading.Thread(target=proc._dispatch_loop, daemon=True)
    t.start()
    try:
        assert handled.wait(5.0), "chunk was never handled"
    finally:
        proc._running = False
        proc._chunk_queue.put(_STOP)
        t.join(5.0)
    assert results[0].center_freq_hz == 915_000_000


class _FakeDB:
    def __init__(self) -> None:
        self.iq_captures: list[dict[str, Any]] = []

    def insert_iq_capture(self, **kw: Any) -> None:
        self.iq_captures.append(kw)


class _FakeLoop:
    def call_soon_threadsafe(self, fn: Any, *args: Any) -> None:
        fn(*args)


def test_recording_meta_uses_recording_center(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = _proc(tmp_path, RECORDING_RAM_BUFFER=True, RECORDING_MAX_SEC=1.0, TRIGGER_PRE_SEC=0.001)
    db = _FakeDB()
    proc._db = db  # type: ignore[assignment]
    proc._loop = _FakeLoop()  # type: ignore[assignment]
    # Run nothing on the fake loop: drop any coroutine (the sidecar job) unrun.
    monkeypatch.setattr(
        streaming.asyncio,
        "ensure_future",
        lambda x: x.close() if asyncio.iscoroutine(x) else x,
    )

    # Not the construction value (915 MHz): a start that did not snapshot the
    # centre would leave the construction value in place.
    proc._tuned_hz = 941_000_000
    proc._pre_trigger_buf.write(np.ones(1000, dtype=np.int32))
    proc.start_recording()
    assert proc._recording_state == "recording"
    proc._check_trigger_and_record(np.ones(4096, dtype=np.int32), [], 1000)
    # A retune and a settings change before the finalize: neither may leak in.
    proc._tuned_hz = 960_000_000
    proc._settings.FREQUENCY_START = 2_450_000_000
    proc.stop_recording()

    metas = [p for p in proc._storage.manual_dir.glob("*.json") if not p.name.endswith(".psd.json")]
    assert len(metas) == 1
    assert json.loads(metas[0].read_text())["center_freq_hz"] == 941_000_000
    assert len(db.iq_captures) == 1
    assert db.iq_captures[0]["sdr_center_freq_hz"] == 941e6


def _grid(proc: Any) -> Any:
    rng = np.random.default_rng(0)
    n = proc._chunk_samples
    iq = ((rng.standard_normal(n) + 1j * rng.standard_normal(n)) * 0.01).astype(np.complex64)
    cfg = PSDGridConfig(
        num_bins=proc._settings.NUM_FFT_BINS,
        time_resolution_ms=proc._settings.PSD_TIME_RESOLUTION_MS,
    )
    return compute_psd_grid(iq, proc._settings.BANDWIDTH, config=cfg)


def test_burst_detector_resets_on_centre_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = _proc(tmp_path)
    proc._running = True
    built: list[float] = []
    real = streaming.RollingBurstDetector

    def counting(*args: Any, **kw: Any) -> Any:
        built.append(kw["center_freq_hz"])
        return real(*args, **kw)

    monkeypatch.setattr(streaming, "RollingBurstDetector", counting)

    grid = _grid(proc)
    rows = int(grid.grid.shape[0])
    proc._burst_queue.put((grid, 915_000_000, 1, 0, None))
    proc._burst_queue.put((grid, 941_000_000, 2, rows * proc._slice_samples, None))
    proc._burst_queue.put(_STOP)

    t = threading.Thread(target=proc._burst_detection_loop, daemon=True)
    t.start()
    t.join(10.0)
    proc._running = False
    assert not t.is_alive()
    assert built == [915e6, 941e6]
