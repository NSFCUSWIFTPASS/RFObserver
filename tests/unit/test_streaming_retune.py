"""StreamingProcessor.retune(): a frequency-only change retunes the running
stream (stop, tune, LO lock, start) without re-opening the SDR.

Live threads on a MockReceiver, as in tests/integration/test_config_live.py.
Every test is bounded by timeouts and stops the processor in teardown.
"""

from __future__ import annotations

import asyncio
import threading
import time
from typing import TYPE_CHECKING, Any

import numpy as np
import pytest

from rfobserver.capture.mock_receiver import MockReceiver
from rfobserver.capture.receiver import ReceiverConfig
from rfobserver.capture.tuning import RetuneResult
from rfobserver.config import AppSettings
from rfobserver.pipeline import streaming
from rfobserver.pipeline.streaming import StreamingProcessor
from rfobserver.storage.database import SensorDatabase
from rfobserver.storage.local import LocalStorage

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

F0 = 915_000_000
F1 = 941_000_000


def _settings(tmp_path: Path) -> AppSettings:
    storage = tmp_path / "storage"
    storage.mkdir(exist_ok=True)
    return AppSettings(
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


def _processor(settings: AppSettings, db: Any) -> StreamingProcessor:
    rx_config = ReceiverConfig(
        gain_db=settings.GAIN,
        bandwidth_hz=settings.BANDWIDTH,
        duration_sec=settings.DURATION_SEC,
    )
    receiver = MockReceiver(receiver_config=rx_config)
    receiver.initialize()
    storage = LocalStorage(storage_path=settings.STORAGE_PATH, max_gb=settings.ARCHIVE_MAX_GB)
    return StreamingProcessor(
        receiver=receiver, database=db, local_storage=storage, settings=settings
    )


async def _wait_for(cond: Any, timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.01)


async def _wait_for_chunks(proc: StreamingProcessor, n: int, timeout: float = 5.0) -> None:
    target = proc._capture_count + n
    await _wait_for(lambda: proc._capture_count >= target, timeout, f"{n} chunks")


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


async def test_retune_does_not_reopen(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = live
    rx = proc._receiver
    calls: list[str] = []
    monkeypatch.setattr(rx, "initialize", lambda: calls.append("initialize"))
    monkeypatch.setattr(proc, "_reconfigure_receiver", lambda: calls.append("reconfigure"))
    gen = proc._config_generation

    res = await asyncio.wait_for(proc.retune(F1), 5.0)

    assert calls == []
    assert isinstance(res, RetuneResult)
    assert res.applied == "radio"
    assert res.requested_hz == F1
    assert res.center_freq_hz == float(F1)
    assert res.error is None
    assert res.stall_ms is not None and res.stall_ms >= 0
    assert res.valid_from_utc is not None and res.valid_from_utc.endswith("+00:00")
    assert res.stream_position is not None
    assert res.stream_position in proc._pre_trigger_buf._boundaries
    assert proc._config_generation == gen
    assert proc._tuned_hz == F1
    # The stream keeps running at the new frequency.
    await _wait_for_chunks(proc, 3)
    assert proc._tuned_hz == F1
    assert res.to_dict()["applied"] == "radio"


async def test_retune_interrupts_the_current_read(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A retune ends the running recv_chunk through its stop callable; the
    short chunk's samples (old tuning) reach the ring but not the PSD queue."""
    proc = live
    rx = proc._receiver
    real_recv = rx.recv_chunk
    marker = np.int32(0x12345678)
    armed = threading.Event()
    entered = threading.Event()
    seen: dict[str, Any] = {}

    def recv(buf: Any, *, stop: Any = None) -> int:
        if not armed.is_set():
            return real_recv(buf, stop=stop)
        armed.clear()
        seen["stop"] = stop
        entered.set()
        deadline = time.monotonic() + 5.0
        while stop is not None and not stop() and time.monotonic() < deadline:
            time.sleep(0.001)
        seen["stopped"] = stop is not None and stop()
        n = len(buf) // 3
        buf[:n] = marker
        return n

    def has_marker(data: Any) -> bool:
        return len(data) > 0 and bool(np.all(data[: len(data) // 3 or 1] == marker))

    ring_writes: list[int] = []
    real_write = proc._pre_trigger_buf.write

    def write(data: Any) -> None:
        if has_marker(data):
            ring_writes.append(len(data))
        real_write(data)

    queued: list[bool] = []
    q = proc._chunk_queue
    real_put, real_put_nowait = q.put, q.put_nowait

    def put(item: Any, *a: Any, **k: Any) -> None:
        queued.append(has_marker(item[0]))
        real_put(item, *a, **k)

    def put_nowait(item: Any) -> None:
        queued.append(has_marker(item[0]))
        real_put_nowait(item)

    pooled: list[bool] = []
    pool = proc._buf_pool
    real_pool_put = pool.put_nowait

    def pool_put(item: Any) -> None:
        pooled.append(has_marker(item))
        real_pool_put(item)

    monkeypatch.setattr(rx, "recv_chunk", recv)
    monkeypatch.setattr(pool, "put_nowait", pool_put)
    monkeypatch.setattr(proc._pre_trigger_buf, "write", write)
    monkeypatch.setattr(q, "put", put)
    monkeypatch.setattr(q, "put_nowait", put_nowait)

    armed.set()
    await _wait_for(entered.is_set, 5.0, "the receiver to enter recv_chunk")
    res = await asyncio.wait_for(proc.retune(F1), 5.0)

    assert seen["stop"] is not None, "the loop passes a stop callable"
    assert seen["stopped"] is True, "the retune turns stop True during the read"
    assert res.applied == "radio" and res.error is None
    assert ring_writes == [proc._chunk_samples // 3]
    assert pooled.count(True) == 1, "the interrupted buffer goes back to the pool"
    await _wait_for_chunks(proc, 3)
    assert queued and not any(queued), "the interrupted chunk is not enqueued"


async def test_results_switch_frequency_at_boundary(live: StreamingProcessor) -> None:
    proc = live
    seen: list[tuple[float, int, float]] = []
    orig = proc._handle_chunk_result

    def record(cr: Any) -> None:
        seen.append((cr.capture_time, cr.chunk_start, cr.center_freq_hz))
        orig(cr)

    proc._handle_chunk_result = record  # type: ignore[method-assign]
    await asyncio.sleep(0.25)
    res = await asyncio.wait_for(proc.retune(F1), 5.0)
    await asyncio.sleep(0.25)
    await _wait_for(lambda: any(f == F1 for _, _, f in seen), 5.0, "a result at F1")

    freqs = {f for _, _, f in seen}
    assert freqs == {F0, F1}
    old = [x for x in seen if x[2] == F0]
    new = [x for x in seen if x[2] == F1]
    assert max(t for t, _, _ in old) < min(t for t, _, _ in new)
    assert res.stream_position is not None
    assert max(p for _, p, _ in old) < res.stream_position
    assert min(p for _, p, _ in new) >= res.stream_position


async def test_retune_to_same_frequency_completes(live: StreamingProcessor) -> None:
    proc = live
    t0 = time.monotonic()
    res = await asyncio.wait_for(proc.retune(F0), 1.0)
    assert time.monotonic() - t0 < 1.0
    assert res.applied == "radio"
    assert res.requested_hz == F0
    assert res.center_freq_hz == float(F0)
    assert proc._tuned_hz == F0


async def test_rapid_retunes_last_wins_no_leak(live: StreamingProcessor) -> None:
    proc = live
    targets = [F1 + i * 1_000_000 for i in range(10)]
    results = await asyncio.wait_for(asyncio.gather(*(proc.retune(f) for f in targets)), 10.0)

    assert len(results) == 10
    final = proc._tuned_hz
    assert final in targets
    # The last request always gets the last target.
    assert results[-1].center_freq_hz == float(targets[-1]) == float(final)
    completed = {r.center_freq_hz for r in results}
    for r in results:
        assert r.applied == "radio"
        assert r.center_freq_hz in {float(f) for f in targets}
    assert float(final) in completed
    assert proc._tune_waiters == []
    assert len(proc._pre_trigger_buf._boundaries) <= 11


async def test_retune_failure_restores_previous(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = live
    rx = proc._receiver
    real = rx.start_streaming

    def flaky(freq: int) -> None:
        if freq == 2_450_000_000:
            raise RuntimeError("cannot tune 2450 MHz")
        real(freq)

    monkeypatch.setattr(rx, "start_streaming", flaky)
    gen = proc._config_generation
    res = await asyncio.wait_for(proc.retune(2_450_000_000), 5.0)

    assert res.applied == "radio"
    assert res.error is not None and "2450" in res.error
    assert res.requested_hz == 2_450_000_000
    assert res.center_freq_hz == float(F0)
    assert proc._tuned_hz == F0
    assert proc._config_generation == gen
    assert proc._recv_thread is not None and proc._recv_thread.is_alive()
    await _wait_for_chunks(proc, 3)
    assert proc._tuned_hz == F0


async def test_retune_double_failure_falls_back_to_reconfigure(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = live
    rx = proc._receiver
    real = rx.start_streaming
    fails = {"n": 0}

    def flaky(freq: int) -> None:
        # The tune fails, and so does the restore; the reconfigure's start works.
        if fails["n"] < 2:
            fails["n"] += 1
            raise RuntimeError("tune failed")
        real(freq)

    monkeypatch.setattr(rx, "start_streaming", flaky)
    gen = proc._config_generation
    # As the route does before calling retune().
    object.__setattr__(proc._settings, "FREQUENCY_START", F1)
    object.__setattr__(proc._settings, "FREQUENCY_END", F1)
    res = await asyncio.wait_for(proc.retune(F1), 5.0)

    assert res.applied == "reconfigure"
    assert res.error is not None
    assert proc._settings.FREQUENCY_START == F0
    assert proc._settings.FREQUENCY_END == F0
    assert proc._config_generation == gen + 1
    await _wait_for_chunks(proc, 3)
    assert proc._tuned_hz == F0


async def test_reconfigure_during_retune_wins(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = live
    rx = proc._receiver
    real_stop = rx.stop_streaming

    def slow_stop() -> None:
        # Holds the receiver thread in the stop, whichever path it takes, so
        # the reconfigure below always lands while the retune is pending.
        time.sleep(0.2)
        real_stop()

    monkeypatch.setattr(rx, "stop_streaming", slow_stop)
    task = asyncio.create_task(proc.retune(F1))
    await asyncio.sleep(0)  # retune() posts its target and starts waiting
    proc.reconfigure()
    res = await asyncio.wait_for(task, 5.0)

    assert res.applied == "reconfigure"
    assert res.requested_hz == F1
    assert res.error is None
    # The reconfigure tunes to the settings frequency.
    assert res.center_freq_hz == float(F0)
    assert proc._tune_waiters == []
    await _wait_for_chunks(proc, 3)


async def test_retune_without_receiver_thread_is_settings_only(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    proc = _processor(settings, None)
    res = await asyncio.wait_for(proc.retune(F1), 1.0)
    assert res == RetuneResult(
        applied="settings",
        requested_hz=F1,
        center_freq_hz=None,
        lo_locked=None,
        lo_lock_ms=None,
        stall_ms=None,
        valid_from_utc=None,
        stream_position=None,
    )
    assert proc._tune_waiters == []


async def test_tuning_status_counts(live: StreamingProcessor) -> None:
    proc = live
    st = proc.tuning_status()
    assert st["retunes_total"] == 0
    assert st["full_reconfigures_total"] == 0
    assert st["last_retune"] is None
    assert st["last_retune_utc"] is None
    assert st["center_freq_hz"] == F0

    await asyncio.wait_for(proc.retune(F1), 5.0)
    proc.reconfigure()
    await _wait_for(lambda: proc._full_reconfigures_total == 1, 5.0, "the reconfigure")

    st = proc.tuning_status()
    assert st["retunes_total"] == 1
    assert st["full_reconfigures_total"] == 1
    assert st["last_retune"]["requested_hz"] == F1
    assert st["last_retune_utc"] is not None


async def test_retune_timeout_raises_and_leaves_no_waiter(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = live
    rx = proc._receiver
    real_stop = rx.stop_streaming

    def slow_stop() -> None:
        time.sleep(0.5)
        real_stop()

    monkeypatch.setattr(rx, "stop_streaming", slow_stop)
    with pytest.raises(TimeoutError):
        await proc.retune(F1, timeout_sec=0.1)
    assert proc._tune_waiters == []
    # The receiver still completes the tune (and resolves nothing it cannot).
    await _wait_for(lambda: proc._tuned_hz == F1, 5.0, "the late tune")
    await _wait_for_chunks(proc, 3)


F2 = 960_000_000


def _spy_persist(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> list[int]:
    """Record each .env persist (its FREQUENCY_START) instead of writing one."""
    from rfobserver.web.routes import config as config_routes

    monkeypatch.chdir(tmp_path)
    persisted: list[int] = []
    monkeypatch.setattr(
        config_routes, "_persist_settings", lambda s: persisted.append(int(s.FREQUENCY_START))
    )
    return persisted


def _target(proc: StreamingProcessor, freq: int) -> None:
    """As the route does before calling retune()."""
    object.__setattr__(proc._settings, "FREQUENCY_START", freq)
    object.__setattr__(proc._settings, "FREQUENCY_END", freq)


async def test_retune_error_before_the_tune_answers_with_an_error(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A wedged stop raises before the tune: the waiter gets an error result
    at once (not a timeout), and settings point back at the old frequency."""
    proc = live
    persisted = _spy_persist(monkeypatch, tmp_path)

    def wedged() -> None:
        raise RuntimeError("usb wedged")

    monkeypatch.setattr(proc._receiver, "stop_streaming", wedged)
    _target(proc, F1)
    t0 = time.monotonic()
    res = await asyncio.wait_for(proc.retune(F1, timeout_sec=3.0), 3.0)

    assert time.monotonic() - t0 < 1.0
    assert res.applied == "settings"
    assert res.error == "usb wedged"
    assert res.requested_hz == F1
    assert res.center_freq_hz is None and res.stream_position is None
    assert proc._settings.FREQUENCY_START == F0
    assert proc._settings.FREQUENCY_END == F0
    # The waiter got the result, so its route persists; the loop does not.
    assert persisted == []


async def test_retune_timeout_then_failure_reverts_settings(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The caller times out (its route keeps the target), then the tune fails
    and the old frequency is restored: the loop points settings and .env back
    at the frequency the radio is at."""
    proc = live
    persisted = _spy_persist(monkeypatch, tmp_path)
    rx = proc._receiver
    real_stop, real_start = rx.stop_streaming, rx.start_streaming

    def slow_stop() -> None:
        time.sleep(0.4)
        real_stop()

    def flaky(freq: int) -> None:
        if freq == F1:
            raise RuntimeError("cannot tune")
        real_start(freq)

    monkeypatch.setattr(rx, "stop_streaming", slow_stop)
    monkeypatch.setattr(rx, "start_streaming", flaky)
    _target(proc, F1)
    with pytest.raises(TimeoutError):
        await proc.retune(F1, timeout_sec=0.1)
    await _wait_for(lambda: proc._settings.FREQUENCY_START == F0, 5.0, "the revert")

    assert proc._settings.FREQUENCY_END == F0
    assert proc._tuned_hz == F0
    await _wait_for(lambda: persisted == [F0], 5.0, "the loop's persist")


async def test_failed_hop_does_not_revert_a_newer_target(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Settings that name another frequency than the failed target (a later
    request) are left alone."""
    proc = live
    persisted = _spy_persist(monkeypatch, tmp_path)
    rx = proc._receiver
    real_start = rx.start_streaming

    def flaky(freq: int) -> None:
        if freq == F1:
            _target(proc, F2)  # a later request lands during the tune
            raise RuntimeError("cannot tune")
        real_start(freq)

    monkeypatch.setattr(rx, "start_streaming", flaky)
    _target(proc, F1)
    res = await asyncio.wait_for(proc.retune(F1), 5.0)

    assert res.error is not None
    assert proc._settings.FREQUENCY_START == F2
    assert persisted == []


async def test_manual_recording_started_in_the_stall_ends(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A manual start inside the retune stall snapshots the old centre; it is
    ended at the boundary so no recording mixes tunings."""
    proc = live
    rx = proc._receiver
    real_start = rx.start_streaming
    started: list[str] = []

    def start_then_tune(freq: int) -> None:
        if freq == F1:
            proc.start_recording()
            started.append(proc._recording_state)
        real_start(freq)

    monkeypatch.setattr(rx, "start_streaming", start_then_tune)
    res = await asyncio.wait_for(proc.retune(F1), 5.0)

    assert res.applied == "radio" and res.error is None
    assert started == ["recording"]
    assert proc._recording_center_hz == F0
    assert proc._recording_state != "recording"
    assert proc._stop_reason == "retune"


async def test_receiver_exit_resolves_waiters_when_the_stop_raises(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop_streaming that raises on exit still resolves pending retunes
    and still signals the dispatch thread."""
    proc = live
    from concurrent.futures import Future

    def wedged() -> None:
        raise RuntimeError("usb wedged")

    monkeypatch.setattr(proc._receiver, "stop_streaming", wedged)
    fut: Future[RetuneResult] = Future()
    with proc._tune_lock:
        # Pending, but not yet seen by the loop (no generation bump).
        proc._tune_waiters.append(fut)
    signalled: list[str] = []
    real_signal = streaming._signal_stop

    def spy(q: Any) -> None:
        if q is proc._chunk_queue:
            signalled.append(threading.current_thread().name)
        real_signal(q)

    monkeypatch.setattr(streaming, "_signal_stop", spy)
    proc.stop()
    assert proc._recv_thread is not None
    await asyncio.get_running_loop().run_in_executor(None, proc._recv_thread.join, 5.0)

    assert not proc._recv_thread.is_alive()
    assert fut.done() and fut.result().applied == "settings"
    assert proc._recv_thread.name in signalled, "the receiver thread signals dispatch"


async def test_retunes_total_counts_only_real_hops(
    live: StreamingProcessor, monkeypatch: pytest.MonkeyPatch
) -> None:
    proc = live
    rx = proc._receiver
    real_start = rx.start_streaming

    def flaky(freq: int) -> None:
        if freq == F2:
            raise RuntimeError("cannot tune")
        real_start(freq)

    monkeypatch.setattr(rx, "start_streaming", flaky)
    await asyncio.wait_for(proc.retune(F0), 5.0)  # already there
    assert proc.tuning_status()["retunes_total"] == 0
    res = await asyncio.wait_for(proc.retune(F2), 5.0)  # fails, restored
    assert res.error is not None
    assert proc.tuning_status()["retunes_total"] == 0
    await asyncio.wait_for(proc.retune(F1), 5.0)  # a real hop
    assert proc.tuning_status()["retunes_total"] == 1
