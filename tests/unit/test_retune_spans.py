"""Nothing spans a retune: recordings, pre-roll, isolation cuts and schedule
runs all end (or are clipped) at the ring boundary a retune marks.

The live tests run threads on a MockReceiver, as in
tests/unit/test_streaming_retune.py: every wait is bounded and the processor is
stopped in teardown.
"""

from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import numpy as np
import pytest

from rfobserver.capture.buffer import CircularBuffer
from rfobserver.capture.mock_receiver import MockReceiver
from rfobserver.capture.receiver import ReceiverConfig
from rfobserver.config import AppSettings
from rfobserver.models import BurstFingerprint
from rfobserver.pipeline import isolation as iso_mod
from rfobserver.pipeline.isolation import (
    BurstCandidate,
    IsolationBatch,
    IsolationStage,
    RingSource,
)
from rfobserver.pipeline.streaming import StreamingProcessor
from rfobserver.processing.isolate import GUARD_SEC
from rfobserver.storage.database import SensorDatabase
from rfobserver.storage.local import LocalStorage

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

F0 = 915_000_000
F1 = 941_000_000


def _settings(tmp_path: Path, **overrides: object) -> AppSettings:
    storage = tmp_path / "storage"
    storage.mkdir(exist_ok=True)
    base: dict[str, Any] = dict(
        FREQUENCY_START=F0,
        FREQUENCY_END=F0,
        BANDWIDTH=1_000_000,
        DURATION_SEC=0.5,
        GAIN=35,
        NUM_FFT_BINS=256,
        PSD_TIME_RESOLUTION_MS=0.5,
        STREAMING_CHUNK_SLICES=10,
        MOCK_RECEIVER=True,
        STORAGE_PATH=str(storage),
        DB_PATH=str(tmp_path / "test.db"),
        ARCHIVE_MAX_GB=0.01,
        _env_file=None,
    )
    base.update(overrides)
    return AppSettings(**base)


def _processor(settings: AppSettings, db: Any) -> StreamingProcessor:
    rx = MockReceiver(
        receiver_config=ReceiverConfig(
            gain_db=settings.GAIN,
            bandwidth_hz=settings.BANDWIDTH,
            duration_sec=settings.DURATION_SEC,
        )
    )
    rx.initialize()
    storage = LocalStorage(storage_path=settings.STORAGE_PATH, max_gb=settings.ARCHIVE_MAX_GB)
    return StreamingProcessor(receiver=rx, database=db, local_storage=storage, settings=settings)


async def _wait_for(cond: Any, timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.01)


async def _wait_for_chunks(proc: StreamingProcessor, n: int, timeout: float = 5.0) -> None:
    target = proc._capture_count + n
    await _wait_for(lambda: proc._capture_count >= target, timeout, f"{n} chunks")


class _FakeEngine:
    """Stands in for the ScheduleEngine; records what the pipeline calls."""

    def __init__(self) -> None:
        self.stops: list[str] = []

    def stop(self, reason: str) -> None:
        self.stops.append(reason)

    def on_chunk(self, *args: Any, **kwargs: Any) -> None:
        pass

    def on_grid(self, *args: Any, **kwargs: Any) -> None:
        pass


@pytest.fixture
async def live(tmp_path: Path) -> AsyncIterator[StreamingProcessor]:
    settings = _settings(tmp_path)
    db = SensorDatabase(settings.DB_PATH)
    await db.connect()
    proc = _processor(settings, db)
    run_task = asyncio.create_task(proc.run())
    try:
        await _wait_for_chunks(proc, 3)
        yield proc
    finally:
        proc.stop()
        try:
            await asyncio.wait_for(run_task, timeout=5.0)
        except (asyncio.TimeoutError, TimeoutError):
            run_task.cancel()
        await db.close()


async def test_recording_ended_at_retune(live: StreamingProcessor) -> None:
    proc = live
    proc.start_recording()
    assert proc._recording_state == "recording"
    await _wait_for_chunks(proc, 2)

    await asyncio.wait_for(proc.retune(F1), 5.0)
    await _wait_for(lambda: proc._recording_state == "idle", 10.0, "the recording to finalize")

    metas = [p for p in proc._storage.manual_dir.glob("*.json") if not p.name.endswith(".psd.json")]
    assert len(metas) == 1
    meta = json.loads(metas[0].read_text())
    assert meta["stopped_reason"] == "retune"
    assert meta["center_freq_hz"] == F0


async def test_schedule_run_stopped_retuned(live: StreamingProcessor) -> None:
    proc = live
    engine = _FakeEngine()
    proc._sched_engine = engine  # type: ignore[assignment]
    await asyncio.wait_for(proc.retune(F1), 5.0)
    assert engine.stops == ["retuned"]


async def test_same_frequency_retune_keeps_schedule_and_recording(
    live: StreamingProcessor,
) -> None:
    proc = live
    engine = _FakeEngine()
    proc._sched_engine = engine  # type: ignore[assignment]
    proc.start_recording()
    await asyncio.wait_for(proc.retune(F0), 5.0)
    assert engine.stops == []
    assert proc._recording_state == "recording"
    proc.stop_recording()


@pytest.mark.parametrize("ram", [True, False], ids=["ram", "disk"])
def test_preroll_clipped_at_boundary(tmp_path: Path, ram: bool) -> None:
    # TRIGGER_PRE_SEC covers 5000 samples at 1 MS/s; the ring holds exactly that.
    settings = _settings(
        tmp_path, TRIGGER_PRE_SEC=0.005, RECORDING_RAM_BUFFER=ram, RECORDING_MAX_SEC=1.0
    )
    proc = _processor(settings, SensorDatabase(settings.DB_PATH))
    ring = proc._pre_trigger_buf
    ring.write(np.arange(0, 4000, dtype=np.int32))
    boundary = ring.mark_boundary()
    assert boundary == 4000
    ring.write(np.arange(4000, 5000, dtype=np.int32))

    drained: list[int] = []
    real_drain = proc._grid_prebuf.drain

    def spy_drain(from_sample: int) -> Any:
        drained.append(from_sample)
        return real_drain(from_sample=from_sample)

    proc._grid_prebuf.drain = spy_drain  # type: ignore[method-assign]
    anchored: list[tuple[int, int, int]] = []
    real_anchor = proc._anchor_recording

    def spy_anchor(
        ring: CircularBuffer, pre_start: int, written: int, pre_len: int, t_read: float
    ) -> None:
        anchored.append((pre_start, written, pre_len))
        real_anchor(ring, pre_start, written, pre_len, t_read)

    proc._anchor_recording = spy_anchor  # type: ignore[method-assign]

    proc.start_recording()
    assert proc._recording_state == "recording"
    assert drained == [boundary]
    assert anchored == [(boundary, 1000, 1000)]
    assert proc._recording_bytes == 1000 * 4
    if ram:
        assert proc._recording_buf is not None
        assert proc._recording_buf[: proc._recording_buf_pos].tolist() == list(range(4000, 5000))
    proc.stop_recording()
    if not ram:
        [sc16] = list(proc._storage.manual_dir.glob("*.sc16"))
        assert np.fromfile(sc16, dtype=np.int32).tolist() == list(range(4000, 5000))


# -- Isolation cuts ----------------------------------------------------------

FS = 1_000_000.0


def _iso_settings() -> AppSettings:
    return AppSettings(
        ISOLATION_ENABLED=True,
        ISOLATION_SNR_DB=13.0,
        ISOLATION_MAX_PER_SEC=10,
        ISOLATION_MAX_BURST_SEC=0.5,
        ISOLATION_QUEUE_MAX=2,
        ISOLATION_COPY_DB=0.0,
        _env_file=None,
    )


def _cand(i: int, start: int, stop: int) -> BurstCandidate:
    now = datetime.now(timezone.utc)
    b = BurstFingerprint(
        burst_id=f"b{i}",
        start_time=now,
        stop_time=now,
        center_freq_hz=915e6,
        peak_freq_hz=915.1e6,
        bandwidth_hz=250e3,
        peak_power_db=-20.0,
        start_sample=start,
        stop_sample=stop,
    )
    return BurstCandidate(b, 30.0)


def test_isolation_cut_clipped_at_boundary_on_both_sides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    guard = int(GUARD_SEC * FS)
    assert guard > 0
    ring = CircularBuffer(400_000, dtype=np.int32)
    ring.write(np.zeros(200_000, dtype=np.int32))
    boundary = ring.mark_boundary()
    ring.write(np.zeros(200_000, dtype=np.int32))

    # After the boundary, within one guard of it: the lookback would cross.
    after = _cand(0, boundary + guard // 2, boundary + guard // 2 + 10_000)
    # Before the boundary, within one guard of it: the post padding would cross.
    before = _cand(1, boundary - guard // 2 - 10_000, boundary - guard // 2)

    reads: list[tuple[int, int]] = []
    real_read = ring.read_range

    def spy_read(start: int, end: int) -> Any:
        reads.append((start, end))
        return real_read(start, end)

    ring.read_range = spy_read  # type: ignore[method-assign]
    # The isolated burst's start_sample (the file offset base) follows the cut.
    starts: dict[str, tuple[int | None, int]] = {}
    real_isolate = iso_mod.isolate_samples

    def spy_isolate(burst: BurstFingerprint, data: Any, **kw: Any) -> Any:
        starts[burst.burst_id] = (kw["start_sample"], len(data))
        return real_isolate(burst, data, **kw)

    monkeypatch.setattr(iso_mod, "isolate_samples", spy_isolate)
    st = IsolationStage(
        _iso_settings(),
        archive=None,
        module_feed=None,
        attribution_handoff=None,
    )
    out = st.process_batch(IsolationBatch([after, before], 915e6, FS, RingSource(ring)))
    assert sorted(out) == [("b0", "isolated"), ("b1", "isolated")]

    after_stop = after.burst.stop_sample
    before_start = before.burst.start_sample
    assert after_stop is not None and before_start is not None
    assert sorted(reads) == sorted(
        [(boundary, after_stop + guard), (before_start - guard, boundary)]
    )
    assert starts["b0"] == (boundary, after_stop + guard - boundary)
    assert starts["b1"] == (before_start - guard, boundary - (before_start - guard))
