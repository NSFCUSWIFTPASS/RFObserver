"""Streaming capture -> process -> detect -> store -> publish pipeline.

Replaces the batch ``ContinuousProcessor`` when streaming mode is active.
Five threads coordinate via bounded queues:

* **Receiver thread** – calls ``recv_chunk()`` in a tight loop, feeds the
  pre-trigger circular buffer and power trigger, enqueues SC16 buffers.
* **Dispatch thread** – pulls chunks from the queue, submits them to a
  ``ThreadPoolExecutor`` (3 workers), collects results in order, and feeds
  PSD grids to the burst detection thread.
* **Processing workers** (3) – each runs ``_process_one_chunk`` (SC16→complex,
  PSD, IQ stats).  Pure functions with no shared mutable state.
* **Burst thread** – runs ``RollingBurstDetector`` on PSD grids received in
  sequence order from the dispatcher.
* **Event loop** – broadcasts PSD + stats to WebSocket, stores bursts to
  SQLite, periodically submits to ZMS.
"""

from __future__ import annotations

import asyncio
import bisect
import collections
import contextlib
import functools
import logging
import math
import os
import queue
import shutil
import threading
import time
from concurrent.futures import Future, InvalidStateError, ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import numpy as np

from rfobserver.capture.buffer import CircularBuffer, GridPreBuffer, trim_grid_rows
from rfobserver.capture.clock import CaptureClock
from rfobserver.capture.tuning import RetuneResult, TuneInfo
from rfobserver.pipeline.gc_timer import GcTimer
from rfobserver.pipeline.high_sensitivity import HighSensitivity, HSError
from rfobserver.processing import psd_cuda
from rfobserver.processing.burst import BurstDetectionConfig
from rfobserver.processing.detection import interference_flag
from rfobserver.processing.iq_utils import (
    IQMoments,
    convert_sc16_to_complex,
    finalize_moments,
    moments_from_iq,
)
from rfobserver.processing.rolling_burst import RollingBurstDetector
from rfobserver.processing.spectral import (
    PSDGridConfig,
    compute_psd_grid,
    compute_summary_psd,
)
from rfobserver.schedules.model import run_start_ms, runs_between
from rfobserver.storage.governor import (
    HARD_FLOOR_FRACTION,
    describe_write_error,
    is_disk_full_error,
    resolve_floor,
)
from rfobserver.storage.priority import BackgroundPower, MeanPower, classify
from rfobserver.zms.annotations import AnnotationSender
from rfobserver.zms.client import SubmitResult

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterable, Sequence
    from pathlib import Path

    from rfobserver.capture.receiver import IReceiver
    from rfobserver.config import AppSettings
    from rfobserver.models import BurstFingerprint, IQStatistics, ProcessedDataEnvelope, PSDData
    from rfobserver.pipeline.attribution import AttributionResult, AttributionWorker
    from rfobserver.pipeline.beacon import ProgressBeacon
    from rfobserver.pipeline.cell_detector import CellDetector
    from rfobserver.pipeline.isolation import IsolationStage
    from rfobserver.pipeline.tone_detector import ToneDetector
    from rfobserver.processing.spectral import PSDGridResult
    from rfobserver.schedules.book import ScheduleBook
    from rfobserver.schedules.engine import ScheduleEngine
    from rfobserver.schedules.writer import FinishedRun, ScheduledWriter
    from rfobserver.storage.collection import CollectionStats
    from rfobserver.storage.database import SensorDatabase
    from rfobserver.storage.governor import StorageGovernor
    from rfobserver.storage.local import LocalStorage
    from rfobserver.web.websocket import LiveBroadcast
    from rfobserver.zms.annotations import Window
    from rfobserver.zms.monitor import ZmsMonitor

logger = logging.getLogger(__name__)

# Sentinel used to signal threads to shut down.
# Must not be None (timeout returns None, causing false shutdown).
_STOP = object()

# A recording's .json lists at most this many gaps; lost_samples and
# overflow_events keep counting past it (gaps_truncated says so).
_MAX_RECORDED_GAPS = 1000

# Chunks waiting for a PSD worker. After a pause they arrive all at once, up to
# what the receiver process holds (capture/process_receiver.py RING_SEC, 13 chunks).
_CHUNK_QUEUE_LEN = 16

# Receiver-iteration thresholds for a "RECV STALL" log line: the thread's own
# work after recv(), and recv() running longer than one chunk of IQ by this
# much (GIL or CPU wait). Both well inside UHD's ~160 ms receive buffer, so a
# logged stall is an early warning, not necessarily an overflow.
RECV_STALL_WORK_MS = 25.0
RECV_STALL_EXTRA_MS = 60.0
# Receive gaps remembered at stream positions, for mapping into a pre-roll.
# More than this many overflow gaps inside one pre-roll would undercount
# lost_samples (the oldest fall out of the log); that is not realistic, and
# more than _MAX_RECORDED_GAPS mapped gaps already sets gaps_truncated.
_STREAM_GAP_LOG_LEN = 4096

# Bounds on how long finalize waits for the in-flight PSD grids covering the
# tail of a recording. The IQ is written synchronously in the receive loop but
# grids emerge several chunks later, so at stop time the last chunks of IQ have
# no rows yet. The wait ends the moment the grids catch up, which is the normal
# case and costs roughly one pipeline latency.
#
# The bound is deliberately NOT derived from RECORDING_MAX_SEC. How long the
# tail takes to arrive is a property of the pipeline, not of how long the
# recording ran, and scaling the wait to the recording length breaks exactly
# the case that needs it most: on nano-super (3 workers, ~920 ms median
# latency) a RECORDING_MAX_SEC of 0.5 s truncated the .psd 205 ms short of the
# IQ. _FLOOR covers a slow box's latency; _CEILING keeps the wait inside the
# 15 s budget _request_end_recording allows a manual stop, and a longer
# RECORDING_MAX_SEC may raise the floor but never past it.
_GRID_TAIL_DRAIN_FLOOR_SEC = 3.0

# How often the dispatch loop re-checks for finished work while chunks are in
# flight. Finished results are collected at the top of the loop, and the loop
# otherwise blocks in _chunk_queue.get(), which returns early only for a NEW
# chunk: with a long timeout every chunk waited a full chunk period (~205 ms)
# for its successor before its PSD was handed on. A new chunk still wakes the
# get() immediately, so this bounds only the added delay on finished work.
_RESULT_POLL_SEC = 0.005
_GRID_TAIL_DRAIN_CEILING_SEC = 10.0

# Finalize waits for the disk writer to drain its queue and exit for as long
# as it keeps making progress. It gives up (abandons the writer, a hung
# volume) when one write or close has been blocked this long, or after
# _WRITER_MAX_WAIT_SEC in all. A slow volume used to be abandoned after a
# fixed 10 s even while it was still writing (hcro-jet-001, 2026-11-06: the
# metadata said 10.4 MB, the file reached 14.5 MB after it).
_WRITER_JOIN_TIMEOUT_SEC = 10.0
_WRITER_MAX_WAIT_SEC = 60.0
# A single write or close blocked this long is logged, so a stall names its
# step (a write, or the close that flushes the buffered tail).
_WRITER_SLOW_OP_SEC = 1.0


def _writer_timeout_error(reason: str, op: str, blocked_sec: float) -> str:
    """The write_error recorded for a capture whose writer finalize abandoned."""
    return (
        f"writer timeout: the file writer {reason} (blocked in {op} for "
        f"{blocked_sec:.1f} s); the .sc16 may be incomplete or keep growing after "
        "this metadata was written"
    )


class _WriterProgress:
    """What one recording's writer thread is doing, read by finalize: the
    operation it is in ("write", "close", or "idle" while it waits on its
    queue) and since when."""

    def __init__(self) -> None:
        self.op = "idle"
        self.since = time.monotonic()

    def begin(self, op: str) -> None:
        self.since = time.monotonic()
        self.op = op

    def end(self) -> float:
        """Back to idle; returns how long the operation took."""
        took = time.monotonic() - self.since
        self.op = "idle"
        self.since = time.monotonic()
        return took

    def blocked_sec(self) -> float:
        """How long the current write or close has been blocked (0 when idle)."""
        return 0.0 if self.op == "idle" else time.monotonic() - self.since


class _AbandonedCapture:
    """A capture whose writer finalize gave up on, for the fix-up when that
    writer exits: where the capture is, and what its metadata said."""

    def __init__(self, path: Path, at: float, error: str | None) -> None:
        self.path = path
        self.at = at
        self.error = error


# How often a writer waiting on an empty queue checks whether a newer
# recording has superseded it.
_WRITER_POLL_SEC = 0.5


def _preroll_gaps(
    stream_gaps: Iterable[tuple[int, int]], start: int, end: int, written: int
) -> list[list[int]]:
    """Map stream-position gaps into a pre-roll that covers stream [start, end).

    A gap at stream position s means samples were lost right before s. Only
    gaps strictly inside the pre-roll that was actually written to the file
    (the first ``written`` samples) become file gaps ``[s - start, lost]``;
    one at ``start`` precedes the file.
    """
    return [[s - start, lost] for s, lost in stream_gaps if start < s < end and s - start < written]


class _AvgWindowClock:
    """Real time span of the averaged window being accumulated.

    A window starts when its first result arrives, or, in steady state, at the
    instant the previous window closed, so consecutive windows tile the
    timeline. It ends when it is closed. The stored start and duration are this
    real span, not ``DURATION_SEC``: a window closes on the first result past
    ``DURATION_SEC`` and the results that arrive during the awaited persist
    belong to the next window, so the nominal length under-reports it. Both
    clocks are read at every boundary: monotonic for the duration, wall for the
    start, so a wall-clock step never accumulates into later windows.

    A window opened by a close claims the time up to its first result only if
    that result follows promptly: when the consumer waited longer than
    ``max_gap_sec`` for it (a stall, a retune, a receiver restart) the window
    restarts at the arrival, so it never spans an outage. The wait is measured
    from when the consumer was ready, not from the previous arrival, since
    results queue up while the consumer does its awaited per-window work. The
    consumer loop also resets the clock when the queue goes idle (0.5 s) with
    nothing pending.
    """

    __slots__ = ("_max_gap", "_start_mono", "_start_wall", "_last_mono", "_has_results")

    def __init__(self, max_gap_sec: float) -> None:
        self._max_gap = max_gap_sec
        self._start_mono: float | None = None
        self._start_wall: datetime | None = None
        self._last_mono = 0.0
        self._has_results = False

    def mark_result(self, waited_sec: float) -> None:
        """A result was accumulated after the consumer waited ``waited_sec``
        for it: start the window if idle, note the arrival."""
        now = time.monotonic()
        if self._start_mono is not None and not self._has_results and waited_sec > self._max_gap:
            self.reset()
        if self._start_mono is None:
            self._start_mono = now
            self._start_wall = datetime.now(timezone.utc)
        self._last_mono = now
        self._has_results = True

    def elapsed(self) -> float:
        return 0.0 if self._start_mono is None else time.monotonic() - self._start_mono

    def close(self, *, at_last_result: bool = False) -> tuple[datetime, float]:
        """End the window and return its (start, duration_sec).

        Default: it ends now and the next window starts here (tiling).
        ``at_last_result``: it ends at its last result's arrival (idle flush,
        retune) and the next window starts when the next result arrives.
        """
        assert self._start_mono is not None and self._start_wall is not None
        start_wall = self._start_wall
        if at_last_result:
            duration = self._last_mono - self._start_mono
            self.reset()
        else:
            end_mono = time.monotonic()
            end_wall = datetime.now(timezone.utc)
            duration = end_mono - self._start_mono
            self._start_mono = end_mono
            self._start_wall = end_wall
            self._has_results = False
        return start_wall, max(0.0, duration)

    def reset(self) -> None:
        self._start_mono = None
        self._start_wall = None
        self._has_results = False


class _StreamResult:
    """Container for results produced by the processing workers."""

    __slots__ = (
        "summary_psd",
        "iq_stats",
        "iq_moments",
        "bursts",
        "psd_grid",
        "center_freq_hz",
        "capture_num",
        "process_ms",
        "latency_ms",
        "capture_time",
        "chunk_start",
    )

    def __init__(
        self,
        summary_psd: PSDData,
        iq_stats: IQStatistics,
        bursts: list[BurstFingerprint],
        psd_grid: PSDGridResult,
        center_freq_hz: int,
        capture_num: int,
        process_ms: float,
        latency_ms: float,
        iq_moments: IQMoments,
        capture_time: float | None = None,
        chunk_start: int | None = None,
    ) -> None:
        self.summary_psd = summary_psd
        # Host-clock time (epoch s) of the chunk's first sample (capture/clock.py).
        self.capture_time = capture_time
        # The chunk's first stream sample (the ring's total_written before it).
        self.chunk_start = chunk_start
        self.iq_stats = iq_stats
        self.iq_moments = iq_moments
        self.bursts = bursts
        self.psd_grid = psd_grid
        self.center_freq_hz = center_freq_hz
        self.capture_num = capture_num
        self.process_ms = process_ms
        self.latency_ms = latency_ms


class _ChunkTimes:
    """Recent chunks' first stream sample and its capture time (host clock),
    to give any recent sample its capture time. A stream sample counter that
    goes back (a restart) starts over."""

    KEEP = 4096

    def __init__(self) -> None:
        self._starts: list[int] = []
        self._times: list[float] = []

    def add(self, chunk_start: int, capture_time: float) -> None:
        if self._starts and chunk_start <= self._starts[-1]:
            if chunk_start == self._starts[-1]:
                return
            self._starts.clear()
            self._times.clear()
        self._starts.append(chunk_start)
        self._times.append(capture_time)
        if len(self._starts) > 2 * self.KEEP:
            del self._starts[: self.KEEP]
            del self._times[: self.KEEP]

    def time_ms(self, sample: int, rate: float, *, end: bool = False) -> float | None:
        """Capture time (epoch ms) of stream sample ``sample``, from the chunk
        holding it; None if it predates the kept chunks. ``end``: the sample
        is an exclusive end, timed from the chunk it ends (chunks need not be
        back to back in time, so a chunk boundary belongs to the chunk before
        it)."""
        i = (bisect.bisect_left if end else bisect.bisect_right)(self._starts, sample) - 1
        if i < 0 or rate <= 0:
            return None
        return (self._times[i] + (sample - self._starts[i]) / rate) * 1000.0


class _ChunkResult:
    """Intermediate result from a processing worker (before burst detection)."""

    __slots__ = (
        "psd_grid",
        "iq_stats",
        "iq_moments",
        "summary_psd",
        "center_freq_hz",
        "capture_num",
        "recv_time",
        "chunk_start",
        "process_ms",
        "sc16_buf",
        "capture_time",
    )

    def __init__(
        self,
        psd_grid: PSDGridResult,
        iq_stats: IQStatistics,
        summary_psd: PSDData,
        center_freq_hz: int,
        capture_num: int,
        recv_time: float,
        chunk_start: int,
        process_ms: float,
        sc16_buf: np.ndarray[Any, np.dtype[Any]],
        iq_moments: IQMoments,
        capture_time: float | None = None,
    ) -> None:
        self.capture_time = capture_time
        self.psd_grid = psd_grid
        self.iq_stats = iq_stats
        self.iq_moments = iq_moments
        self.summary_psd = summary_psd
        self.center_freq_hz = center_freq_hz
        self.capture_num = capture_num
        self.recv_time = recv_time
        self.chunk_start = chunk_start
        self.process_ms = process_ms
        self.sc16_buf = sc16_buf


def _put_nowait_drop_full(q: asyncio.Queue[Any], item: Any) -> None:
    """Loop-thread callback: put if there's room, drop on overflow."""
    with contextlib.suppress(asyncio.QueueFull):
        q.put_nowait(item)


class _LoopHandoff:
    """Thread-to-loop handoff into an asyncio.Queue that stays bounded.

    call_soon_threadsafe alone queues one loop callback per item; while the
    loop is blocked those callbacks, and the results they hold, pile up without
    limit because the queue's own bound only applies once a callback runs
    (measured: RSS +30 MB/s during a 60 s loop wedge on nano-super). This caps
    callbacks in flight at the queue's maxsize and drops at the producer
    beyond that, which is the same drop-on-overflow outcome as before.
    """

    def __init__(self, q: asyncio.Queue[Any]) -> None:
        if q.maxsize <= 0:
            raise ValueError("_LoopHandoff needs a bounded queue")
        self._q = q
        self._limit = q.maxsize
        self._pending = 0
        self._lock = threading.Lock()
        self.dropped = 0

    def submit(self, loop: asyncio.AbstractEventLoop, item: Any) -> bool:
        with self._lock:
            if self._pending >= self._limit:
                self.dropped += 1
                return False
            self._pending += 1
        try:
            loop.call_soon_threadsafe(self._deliver, item)
        except RuntimeError:  # loop closed during shutdown
            with self._lock:
                self._pending -= 1
            return False
        return True

    def _deliver(self, item: Any) -> None:
        with self._lock:
            self._pending -= 1
        _put_nowait_drop_full(self._q, item)


# The consumer loop's per-window DB writes (averaged window, tone check) run on
# one background task. The bound is in writes (one per window, two with the
# tone check on): about 64 s of windows at DURATION_SEC=0.5 with the tone check
# on, about 128 s with it off (the default) or at 1.0 s with it on. Past it a
# write is dropped rather than blocking the loop. The drain bound keeps a stop inside the watchdog's
# default 5 s stop timeout (WATCHDOG_STOP_TIMEOUT_SEC).
_DB_WRITE_QUEUE_MAX = 256
_DB_WRITE_DRAIN_SEC = 3.0
_DB_WRITE_DROP_LOG_SEC = 60.0


class _OrderedDbWriter:
    """Runs DB writes on one background task, in submission order.

    The consumer loop used to await its per-window inserts inline. aiosqlite
    runs every statement on the writer connection through one thread, so an
    insert that waits behind other statements (the minute rollup, a slow disk)
    stalled the averaging loop: results were dropped at the bounded result
    queue and windows averaged fewer chunks. ``submit`` never waits: when the
    queue is full the write is dropped, counted in ``dropped``, and a WARNING
    is logged at most once per ``_DB_WRITE_DROP_LOG_SEC``.

    Each job handles and logs its own errors (disk-full reporting included);
    the worker also logs anything that escapes, per item, and carries on.

    ``oldest_pending_start`` is the window start of the oldest write not yet
    finished (in flight or queued), so the minute rollup can hold back until
    a backlog has landed.
    """

    def __init__(self, maxsize: int = _DB_WRITE_QUEUE_MAX) -> None:
        self._q: asyncio.Queue[Callable[[], Awaitable[None]]] = asyncio.Queue(maxsize=maxsize)
        # Window starts of the unfinished writes, in submission (= write) order.
        self._pending_starts: collections.deque[datetime] = collections.deque()
        self._task: asyncio.Task[None] | None = None
        self._busy = False
        self.dropped = 0
        self._warned_at: float | None = None
        self._dropped_at_warn = 0

    @property
    def idle(self) -> bool:
        """No worker task is running."""
        return self._task is None or self._task.done()

    @property
    def oldest_pending_start(self) -> datetime | None:
        """Window start of the oldest unfinished write, None when empty."""
        return self._pending_starts[0] if self._pending_starts else None

    def submit(self, job: Callable[[], Awaitable[None]], *, window_start: datetime) -> bool:
        """Queue ``job`` (called with no arguments on the worker) for the
        window starting at ``window_start``. Must run on the event loop.
        Returns False when it was dropped (queue full)."""
        try:
            self._q.put_nowait(job)
        except asyncio.QueueFull:
            self.dropped += 1
            now = time.monotonic()
            if self._warned_at is None or now - self._warned_at >= _DB_WRITE_DROP_LOG_SEC:
                logger.warning(
                    "DB write queue full (%d pending): dropped %d write(s) since the last"
                    " warning, %d in total",
                    self._q.qsize(),
                    self.dropped - self._dropped_at_warn,
                    self.dropped,
                )
                self._warned_at = now
                self._dropped_at_warn = self.dropped
            return False
        self._pending_starts.append(window_start)
        if self.idle:
            self._task = asyncio.get_running_loop().create_task(self._run(), name="db-writer")
        return True

    async def _run(self) -> None:
        while True:
            job = await self._q.get()
            self._busy = True
            try:
                await job()
            except Exception:
                logger.exception("Background DB write failed")
            finally:
                self._busy = False
                self._pending_starts.popleft()
                self._q.task_done()

    async def drain(self, timeout: float) -> int:
        """Wait up to ``timeout`` s for the queued writes, then stop the
        worker. Returns how many writes were discarded (0 if all finished)."""
        discarded = 0
        try:
            if not self.idle:
                try:
                    await asyncio.wait_for(self._q.join(), timeout=timeout)
                except (TimeoutError, asyncio.TimeoutError):  # noqa: UP041
                    discarded = self._q.qsize() + (1 if self._busy else 0)
                    logger.warning(
                        "DB writer did not drain within %.1f s: discarded %d write(s)",
                        timeout,
                        discarded,
                    )
        finally:
            task, self._task = self._task, None
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            while not self._q.empty():
                self._q.get_nowait()
                self._q.task_done()
            self._pending_starts.clear()
        return discarded


def _settings_only(freq_hz: int) -> RetuneResult:
    """A retune with no running receiver loop: only the settings change."""
    return RetuneResult(
        applied="settings",
        requested_hz=int(freq_hz),
        center_freq_hz=None,
        lo_locked=None,
        lo_lock_ms=None,
        stall_ms=None,
        valid_from_utc=None,
        stream_position=None,
    )


def _signal_stop(q: queue.Queue[Any]) -> None:
    """Enqueue the ``_STOP`` sentinel without ever blocking.

    On shutdown ``_running`` is already False, so the consumer thread has
    stopped draining ``q``. In lossless mode a producer can leave ``q`` full,
    which would make a plain blocking ``put(_STOP)`` wedge forever. Drop pending
    items to make room, then signal — and freeing a slot also unblocks any
    producer parked in a blocking ``put`` so it can observe ``_running`` and
    exit.
    """
    while True:
        try:
            q.put_nowait(_STOP)
            return
        except queue.Full:
            try:
                q.get_nowait()
            except queue.Empty:
                return


def _mem_available_bytes() -> int | None:
    """Available RAM in bytes from /proc/meminfo, or None if unreadable."""
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        return None
    return None


def _effective_max_recording_sec(settings: Any, mem_available_bytes: int | None) -> float:
    """Auto-stop duration for a recording.

    Disk mode streams IQ+grids to disk, so RAM is not the limit — only the
    configured RECORDING_MAX_SEC (or unlimited). RAM mode holds IQ+grids in RAM,
    so cap the duration to a fraction of available RAM. Returns math.inf for
    "no limit". Falls back to 30 s (or the configured max) if RAM is unknown.
    """
    configured = float(settings.RECORDING_MAX_SEC) if settings.RECORDING_MAX_SEC > 0 else math.inf
    if not settings.RECORDING_RAM_BUFFER:
        return configured
    if mem_available_bytes is None:
        return min(configured, 30.0)
    grid_bps = (1000.0 / settings.PSD_TIME_RESOLUTION_MS) * settings.NUM_FFT_BINS * 4
    iq_bps = settings.BANDWIDTH * 4
    ram_bps = grid_bps + iq_bps
    ram_max = (mem_available_bytes * settings.RECORDING_MEM_FRACTION) / ram_bps
    return min(configured, float(ram_max))


def peak_bin_snr(
    burst: BurstFingerprint,
    noise_per_bin: Any,
    freq_axis: np.ndarray[Any, np.dtype[Any]],
    center_freq_hz: float,
    fallback_noise_db: float,
) -> float:
    """dB of the burst's peak over the noise floor at its peak bin (the
    detector's per-bin floor; the scalar floor when that is unavailable)."""
    if noise_per_bin is None or len(freq_axis) == 0:
        return float(burst.peak_power_db - fallback_noise_db)
    idx = int(np.argmin(np.abs(np.asarray(freq_axis) - (burst.peak_freq_hz - center_freq_hz))))
    return float(burst.peak_power_db - float(np.asarray(noise_per_bin)[idx]))


def _set_peak_snr(
    rolling_detector: RollingBurstDetector,
    psd_grid: PSDGridResult,
    bursts: list[BurstFingerprint],
) -> None:
    """Set peak_snr_db on each burst from the evaluation that completed it."""
    det = rolling_detector.last_detection
    noise = det.noise_floor_per_bin if det is not None else None
    fallback = det.noise_floor_db if det is not None else -200.0
    center = float(rolling_detector._center_freq_hz)
    for b in bursts:
        b.peak_snr_db = peak_bin_snr(b, noise, psd_grid.freq_axis, center, fallback)


# Wait after a high-sensitivity run ends before its summary, so its last
# bursts and tones are in the database.
_HS_SUMMARY_DELAY_SEC = 3.0

# How often the isolation counters are logged (only when they changed).
_ISOLATION_LOG_INTERVAL_SEC = 60.0
# Complex64 copies of one ISOLATION_MAX_BURST_SEC burst the RAM guard budgets
# for the isolation stage's working set. processing/channelize.py reads the
# burst a few blocks at a time: the measured peak for a 0.5 s burst at 26 Msps
# was 1.4 copies (the complex64 IQ plus its FFT blocks) over the int32 read.
_ISOLATION_WORKING_SET_FACTOR = 3

_TONE_STOP_TIMEOUT_SEC = 15.0


class StreamingProcessor:
    """Streaming pipeline: continuous recv → parallel PSD → rolling burst detection."""

    def __init__(
        self,
        receiver: IReceiver,
        database: SensorDatabase,
        local_storage: LocalStorage,
        settings: AppSettings,
        broadcast: LiveBroadcast | None = None,
        zms_monitor: ZmsMonitor | None = None,
        drop_on_overflow: bool = True,
        replay_mode: bool = False,
        beacon: ProgressBeacon | None = None,
        storage_governor: StorageGovernor | None = None,
        replay_source: str | None = None,
        collection: CollectionStats | None = None,
        schedules: ScheduleBook | None = None,
    ) -> None:
        self._receiver = receiver
        self._db = database
        self._storage = local_storage
        self._settings = settings
        self._broadcast = broadcast
        self._zms_monitor = zms_monitor
        self._beacon = beacon
        self._governor = storage_governor
        # IQ recorded and live RF time, per hour (storage/collection.py).
        self._collection = collection
        # Scheduled captures (rfobserver.schedules): never during a replay.
        self._schedules = None if replay_mode else schedules
        self._sched_engine: ScheduleEngine | None = None
        self._sched_errors = 0
        self._sched_writer: ScheduledWriter | None = None
        if self._schedules is not None:
            from rfobserver.schedules.engine import ScheduleEngine
            from rfobserver.schedules.writer import ScheduledWriter

            self._sched_writer = ScheduledWriter(on_finished=self._scheduled_finished)
            self._sched_engine = ScheduleEngine(
                self._schedules,
                self._sched_writer,
                directory=lambda: self._storage.manual_dir,
                refusal=self._recording_refusal,
                capture_meta=self._scheduled_capture_meta,
                grace_ms=int(settings.TRIGGER_PRE_SEC * 1000),
            )
        self._running = False
        # Live capture must never block the receiver thread, so chunks are
        # dropped when processing falls behind (the default). Offline replay of
        # a bounded buffer (e.g. integration tests, file playback) can opt into
        # lossless mode, where the producer and dispatch loop instead block
        # until there is room — every chunk is processed, deterministically.
        self._drop_on_overflow = drop_on_overflow
        # When True, this processor drives only the live WS overlay from a
        # replayed capture: every persistence/egress side effect (DB insert,
        # ZMS submit, IQ recording) is suppressed so replay
        # never pollutes the DB or emits upstream. The live _broadcast path
        # is untouched by this flag.
        self._replay_mode = replay_mode
        # Opt-in: even under replay_mode, an explicit manual record can be
        # allowed to write a real .sc16 (the replayed capture becomes a real
        # capture on disk). Off by default; set via set_replay_recording().
        self._replay_record = False

        total_cores = os.cpu_count() or 4
        self._num_proc_workers = max(1, total_cores - 3)
        self._fft_workers = 1

        # Guards the stream gap log (and its swap with the pre-trigger ring in
        # _recompute_chunk_params): the receiver thread appends, the recording
        # fire site (receiver thread or a web worker) snapshots it.
        self._stream_gaps_lock = threading.Lock()

        # Whether isolation is on for this run: a snapshot of the switches,
        # re-taken at run() and cleared if isolation cannot run (RAM guard
        # trip mid-run, build failure). The ring is sized from it, so flipping
        # the switches mid-run changes nothing until the next start.
        self._isolation_on = self._isolation_wanted()
        self._isolation_disabled_reason: str | None = None
        # The tone detector, likewise a snapshot per run.
        self._tone_on = self._tone_wanted()
        self._tone_disabled_reason: str | None = None
        self._tone_detector: ToneDetector | None = None
        # Cellular UE detector (pipeline/cell_detector.py): out-of-band LTE/NR
        # uplink pulse trains, written as Cellular-UE detections.
        self._cell_detector: CellDetector | None = None
        self._cell_off_reason: str | None = None
        # High-sensitivity mode (pipeline/high_sensitivity.py): an in-memory
        # overlay on the burst threshold and isolation budget, with a tone
        # detector of its own when the routine one is off.
        self.high_sensitivity = HighSensitivity(settings)
        self.high_sensitivity.listeners.append(self._on_hs_event)
        # The run whose tone detector is running (None: none, or the routine one).
        self._hs_tone_owner: str | None = None
        self._hs_tone_lock: asyncio.Lock | None = None
        # Counters at each run's start, for its summary.
        self._hs_snap: dict[str, dict[str, Any]] = {}
        # Flagged schedule runs already handled (run id -> end, epoch s).
        self._hs_sched_seen: dict[str, float] = {}
        # High-sensitivity-only schedule runs in progress (run id -> schedule
        # id, run, start ms): their outcome is reported when the run ends.
        self._hs_only_runs: dict[str, tuple[str, int, int]] = {}

        # Compute chunk sizing from current settings
        self._recompute_chunk_params()

        # Each chunk's capture time on the host clock, from the device time
        # of its first sample (capture/clock.py). Receiver thread only.
        self._capture_clock = CaptureClock()

        # Inter-thread queues (these survive reconfiguration)
        self._chunk_queue: queue.Queue[Any] = queue.Queue(maxsize=_CHUNK_QUEUE_LEN)
        self._burst_queue: queue.Queue[Any] = queue.Queue(maxsize=16)
        # Grids handed to the burst thread and grids it has finished with
        # (fed, and any completed bursts submitted): lets an offline replay
        # wait until detection has caught up with the stream.
        self._burst_grids_in = 0
        self._burst_grids_done = 0
        self._dropped_chunks = 0
        # What ended the receiver thread, if it failed; run() raises it.
        self._receiver_error: Exception | None = None
        # Receiver-thread stalls (see _note_recv_timing): counted always,
        # logged at most once a second.
        self._recv_stalls = 0
        self._last_stall_log = 0.0
        self._gc_timer = GcTimer()
        self._result_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=8)
        self._result_handoff = _LoopHandoff(self._result_queue)
        # Per-window DB writes, off the consumer loop (see _OrderedDbWriter).
        self._db_writer = _OrderedDbWriter()
        self._loop: asyncio.AbstractEventLoop | None = None

        # Recording state machine: "idle" | "armed" | "recording" | "finalizing".
        # "finalizing" bridges an auto-stop and the (off-thread) finalize job so
        # continuous mode cannot re-arm — and a new begin cannot clobber the
        # fields the finalize job is still reading — while it runs.
        self._recording_state: str = "idle"
        # Serializes begin/end decisions (receiver thread vs web workers).
        self._rec_lock = threading.Lock()
        self._recording_file: str | None = None
        self._recording_bytes: int = 0
        self._recording_start: float = 0.0
        self._recording_dropped: int = 0
        # Gaps in the current recording: [file_sample_index, lost_samples] (see
        # _write_recording_metadata), their total, and the UHD overflows among them.
        self._recording_gaps: list[list[int]] = []
        self._recording_lost = 0
        self._recording_overflows = 0
        self._recording_gaps_truncated = False
        # Why the current (or last) recording ended; written to the .json.
        self._stop_reason: str | None = None
        # Set by the writer thread (or the RAM flush) on a failed write; the
        # receiver thread ends the recording on seeing it.
        self._writer_error: str | None = None
        # Set by the writer's own disk check when free space drops below half
        # the floor mid-recording (the governor's 10 s tick is too slow).
        self._disk_floor_hit = False
        self._disk_usage: Callable[[Any], Any] = shutil.disk_usage
        # The last refusal logged, so a refusal that persists is logged once.
        # The API and UI show the current one (_recording_refusal).
        self._last_refusal: str | None = None
        # After a recording ends for disk_floor or write_error: (governor tick
        # count at that moment, reason). New starts are held until the governor
        # completes a tick that began after the stop, so continuous triggering cannot start and
        # abort capture after capture before the next storage check.
        self._storage_hold: tuple[int, str] | None = None
        # Stream-position continuity of the current recording (see
        # _write_recording_chunk): the pre-trigger ring its positions refer to,
        # and the stream position just after the file's last sample (None
        # until the file has a sample to continue from).
        self._recording_ring: CircularBuffer | None = None
        self._recording_next_pos: int | None = None
        # Absolute stream sample bounds of the current recording, and how far
        # the .psd companion has been filled within them. The PSD path lags the
        # IQ by the pipeline latency, so grid rows are placed against these
        # bounds rather than appended in arrival order.
        self._recording_start_sample: int | None = None
        self._recording_end_sample: int | None = None
        self._grid_first_sample: int | None = None
        self._grid_last_sample: int = 0
        self._grid_accepting: bool = False
        # Wall time of the file's first sample, taken at the pre-roll read.
        self._recording_wall_start: float | None = None
        self._trigger_initiated: bool = False  # True if trigger fired (vs manual)
        self._below_threshold_count = 0
        # Capture priority (storage/priority.py). The trigger's per-chunk power,
        # averaged over the current triggered recording; the background it is
        # compared with (median averaged-window power, fed from the loop); the
        # wall time until which new captures are promoted as part of an event;
        # and the decision for the capture being finalized: (reason, start and
        # stop epoch).
        self._rec_power = MeanPower()
        self._background = BackgroundPower()
        self._priority_until = -math.inf
        self._rec_priority: tuple[str | None, float, float] = (None, 0.0, 0.0)
        # Set by a manual stop: the trigger stays armed but does not fire again
        # until power has dropped below the threshold once, so stopping a long
        # transmission does not immediately start a new capture of it.
        self._rearm_hold: bool = False

        # Disk-streaming write queue (default mode). Items are tagged:
        # ("iq", bytes-like) for the .sc16 stream, ("grid", bytes) for the
        # streamed .psd rows, None to stop the writer. A fresh queue per
        # recording: a writer abandoned by finalize (blocked on a hung volume)
        # keeps its own queue and can never consume the next recording's items
        # or sentinel.
        self._recording_queue: queue.Queue[Any] = queue.Queue(maxsize=64)
        self._writer_thread: threading.Thread | None = None
        # Bumped at every recording start. A writer only sets _writer_error or
        # _disk_floor_hit while its generation is current.
        self._writer_gen = 0
        # Orders a writer's generation check and its write of those flags
        # against the bump and reset at the next start.
        self._writer_gen_lock = threading.Lock()
        # A writer finalize gave up on, kept so the next start can warn.
        self._abandoned_writer: threading.Thread | None = None
        # Abandoned writers by generation, with the capture path finalize
        # reported; each logs its bytes on disk when it finally exits.
        # Guarded by _writer_gen_lock.
        self._abandoned_paths: dict[int, _AbandonedCapture] = {}
        # The current recording's writer progress (finalize reads it).
        self._writer_progress: _WriterProgress | None = None

        # Recording-control thread: runs the blocking finalization work
        # (writer drain, file close, metadata, disk-cap eviction) so the
        # receiver and dispatch threads never stall on disk I/O — that stall
        # showed up as black gaps in the PSD history at every capture stop.
        # When the pipeline isn't running (unit tests), _schedule_recctl
        # executes jobs inline on the caller instead.
        self._recctl_queue: queue.Queue[Any] = queue.Queue()
        self._recctl_thread: threading.Thread | None = None
        self._end_done = threading.Event()
        self._end_done.set()

        # RAM-buffered recording (when RECORDING_RAM_BUFFER=True)
        self._recording_buf: np.ndarray[Any, np.dtype[Any]] | None = None
        self._recording_buf_pos: int = 0

        # PSD grid accumulation during recording (for .npz companion file)
        self._recording_grids: list[np.ndarray[Any, np.dtype[Any]]] = []
        self._recording_freq_axis: np.ndarray[Any, np.dtype[Any]] | None = None
        self._recording_time_res: float = 0.0
        # Display calibration snapshotted when recording begins, baked into the
        # .npz so the capture viewer can show the same dBm/Hz the live view did.
        self._recording_cal_offset: float | None = None
        # The frequency the receiver is streaming at (set by the receiver
        # thread whenever it starts streaming), and the one a recording began
        # at: its metadata, DB row and grid label come from the data, not from
        # settings when it finishes.
        _freqs = self._build_frequency_list()
        self._tuned_hz: int = int(_freqs[0] if _freqs else settings.FREQUENCY_START)
        self._recording_center_hz: int = self._tuned_hz
        # New raw-grid streaming state. Disk mode hands rows to the writer
        # thread via the tagged queue (bounded RAM); RAM mode still uses
        # _recording_grids but is bounded by the RAM-derived _effective_max_sec
        # auto-stop.
        self._grid_raw_path: Any = None
        self._grid_rows: int = 0
        self._grid_dropped: int = 0  # rows dropped when the writer queue was full
        self._grid_min: float = float("inf")
        self._grid_max: float = float("-inf")
        self._effective_max_sec: float = float("inf")
        # Directory the current recording writes into: auto/ for triggered +
        # continuous captures (FIFO-evicted), manual/ for manual + replay records
        # (never evicted). Chosen per-recording in _begin_recording.
        self._recording_dir = local_storage.manual_dir

        self._capture_count = 0

        # Active bursts for WebSocket overlay (written by burst thread, read by consumer)
        self._active_bursts: list[dict[str, object]] = []
        # Per-bin noise floor that the rolling detector currently sees, in dB.
        # Updated by the burst thread after each feed(); read by the consumer
        # for the broadcast payload so the UI can draw the *actual* threshold
        # the detector uses (a per-bin curve, not a horizontal line).
        self._noise_floor_per_bin: list[float] | None = None

        # Burst results from burst thread -> event loop. Payload is
        # (completed_bursts, sdr_center_freq_hz) so each detection can be
        # stamped with the actual tuned center, correct even mid-sweep.
        self._burst_result_queue: asyncio.Queue[
            tuple[list[BurstFingerprint], int, str | None] | None
        ] = asyncio.Queue(maxsize=32)
        self._burst_handoff = _LoopHandoff(self._burst_result_queue)

        # Module manager — attached externally by pipeline/app.py (optional)
        self._module_manager: Any = None

        # Burst isolation + rtl_433 attribution (built in run() when enabled).
        # replay_source names the replayed capture so isolated bursts and
        # attribution results go to replay-only outputs, never the DB.
        self._replay_source = replay_source
        self._isolation: IsolationStage | None = None
        self._attrib_worker: AttributionWorker | None = None
        self._attrib_task: asyncio.Task[None] | None = None
        self._rtl_status: str | None = None
        # Burst annotations on the OpenZMS observations (zms/annotations.py),
        # fed while _annotations_active().
        self._annotations = AnnotationSender(settings, self._post_annotations)
        self._annotation_task: asyncio.Task[None] | None = None
        # Newest decoded attributions, for the live overlay labels.
        self._labels: collections.deque[dict[str, Any]] = collections.deque(maxlen=50)
        # Recent chunks' capture times, to time a burst by its stream samples.
        # Completed bursts' spans are kept by id for their attribution labels.
        self._chunk_times = _ChunkTimes()
        self._burst_capture_ms: collections.OrderedDict[str, tuple[float, float]] = (
            collections.OrderedDict()
        )
        self._burst_capture_lock = threading.Lock()
        self._isolation_log_at = 0.0
        self._isolation_logged: dict[str, int] = {}

        # Reconfiguration generation counter — each thread tracks its own
        # last-seen generation and reconfigures when it changes.
        self._config_generation = 0
        # Fast retune (retune()): a frequency-only change retunes the running
        # stream without re-opening the SDR. The receiver thread takes the
        # latest target when _tune_generation changes and resolves every
        # waiter it took with one RetuneResult. Guarded by _tune_lock.
        self._tune_lock = threading.Lock()
        self._tune_generation = 0
        self._tune_target: int | None = None
        self._tune_waiters: list[Future[RetuneResult]] = []
        self._retunes_total = 0
        self._full_reconfigures_total = 0
        self._last_retune: RetuneResult | None = None
        self._last_retune_utc: str | None = None

        # Lossless replay with isolation: the burst thread publishes the stream
        # position just past the last grid it has finished (stamped with its
        # config generation), and the receiver keeps at most _lead_limit
        # samples ahead of it, so no burst leaves the ring before the stage
        # reads it. None (live, paced replay, isolation off) means no limit.
        self._burst_done_cv = threading.Condition()
        self._burst_done_gen = 0
        self._burst_done_end = 0
        self._lead_limit: int | None = None
        self._recv_thread: threading.Thread | None = None
        self._dispatch_thread: threading.Thread | None = None
        self._burst_thread: threading.Thread | None = None

    def _isolation_wanted(self) -> bool:
        s = self._settings
        return bool(s.ISOLATION_ENABLED or s.ATTRIBUTION_ENABLED)

    def _tone_wanted(self) -> bool:
        return bool(self._settings.TONE_DETECTOR_ENABLED) and not self._replay_mode

    def _halt_isolation(self) -> None:
        """A running stage whose ring no longer fits (a mid-run reconfigure):
        stop it (on the calling thread; it joins the worker) and keep it off
        for the rest of the run. Its counters stay visible in the status."""
        stage = getattr(self, "_isolation", None)
        if stage is None:
            return
        self._isolation_on = False
        self._lead_limit = None
        try:
            stage.stop()
        except Exception:
            logger.exception("Isolation stage stop failed")

    def _recompute_chunk_params(self) -> None:
        """(Re)compute chunk sizing, buffer pool, and pre-trigger buffer from settings."""
        s = self._settings

        nperseg = s.NUM_FFT_BINS
        overlap = 0.5
        hop = int(nperseg * (1 - overlap))
        slice_samples = int(s.BANDWIDTH * s.PSD_TIME_RESOLUTION_MS / 1000.0)
        if slice_samples < nperseg:
            slice_samples = nperseg
        ffts_per_slice = max(1, (slice_samples - nperseg) // hop + 1)
        actual_slice_samples = nperseg + (ffts_per_slice - 1) * hop

        chunk_slices = s.STREAMING_CHUNK_SLICES
        self._chunk_samples = chunk_slices * actual_slice_samples
        self._chunk_duration = self._chunk_samples / s.BANDWIDTH
        # Samples per PSD grid row: the unit mapping a grid row index to an
        # absolute stream sample position, so recorded rows can be placed by
        # position rather than by arrival order.
        self._slice_samples = actual_slice_samples

        # Buffer pool: 12 pre-allocated SC16 (int32) buffers.
        # Fill a local pool first, then swap — otherwise concurrent put_nowait
        # from in-flight dispatch results can race the fill and deadlock the
        # receiver thread on its own put().
        new_pool: queue.Queue[np.ndarray[Any, np.dtype[Any]]] = queue.Queue(maxsize=12)
        for _ in range(12):
            new_pool.put_nowait(np.zeros(self._chunk_samples, dtype=np.int32))
        self._buf_pool = new_pool

        # The ring is the pre-trigger buffer and, when isolation is on, also the
        # lookback isolation reads bursts from after detection completes. A
        # recording still pre-rolls only TRIGGER_PRE_SEC (read_tail in
        # _begin_recording). If the grown ring would not fit, isolation is
        # disabled rather than risking OOM on the Jetson. The guard also counts
        # the stage's working set for one burst of ISOLATION_MAX_BURST_SEC
        # (the ring copy, complex64 IQ and the FFT blocks;
        # _ISOLATION_WORKING_SET_FACTOR complex64 copies bounds them), plus
        # the raw ring copies one batch takes before its DSP (at most
        # ISOLATION_MAX_PER_SEC bursts, capped at SNAPSHOT_MAX_BYTES).
        ring_sec = float(s.TRIGGER_PRE_SEC)
        if self._isolation_on:
            from rfobserver.pipeline.isolation import SNAPSHOT_MAX_BYTES

            self._isolation_disabled_reason = None
            want = max(ring_sec, float(s.ISOLATION_LOOKBACK_SEC))
            ring_bytes = int(want * s.BANDWIDTH) * 4
            max_burst_samples = int(float(s.ISOLATION_MAX_BURST_SEC) * s.BANDWIDTH)
            work_bytes = _ISOLATION_WORKING_SET_FACTOR * max_burst_samples * 8
            work_bytes += min(
                SNAPSHOT_MAX_BYTES, int(s.ISOLATION_MAX_PER_SEC) * max_burst_samples * 4
            )
            avail = _mem_available_bytes()
            frac = float(s.ISOLATION_RAM_FRACTION)
            if avail is not None and ring_bytes + work_bytes > frac * avail:
                self._isolation_disabled_reason = (
                    f"isolation ring of {ring_bytes / 1e6:.0f} MB plus a working set of "
                    f"{work_bytes / 1e6:.0f} MB exceeds {frac * 100:.0f}% of available "
                    f"RAM ({avail / 1e6:.0f} MB, ISOLATION_RAM_FRACTION); isolation disabled"
                )
                logger.error(self._isolation_disabled_reason)
                self._halt_isolation()
            else:
                ring_sec = want
        self._ring_sec = ring_sec
        pre_trigger_samples = int(ring_sec * s.BANDWIDTH)

        # Pre-trigger circular buffer (int32 = SC16). Its total_written is the
        # stream position; a new ring restarts positions at 0, so the gap log
        # logged against them restarts with it. Swapped together under the lock
        # so a recording start never pairs one ring with the other's gaps.
        with self._stream_gaps_lock:
            self._pre_trigger_buf = CircularBuffer(max(1, pre_trigger_samples), dtype=np.int32)
            self._stream_gaps: collections.deque[tuple[int, int]] = collections.deque(
                maxlen=_STREAM_GAP_LOG_LEN
            )

        # Parallel pre-trigger PSD-grid buffer: the same TRIGGER_PRE_SEC window
        # of already-computed grids, so a recording's .psd covers the pre-roll
        # IQ. Recreated here (not cleared) so a reconfigured bin count can never
        # mix grid widths.
        self._grid_prebuf = GridPreBuffer(s.TRIGGER_PRE_SEC)

        logger.info(
            "StreamingProcessor: chunk=%d samples (%.1f ms), %d PSD workers "
            "(fft_workers=%d each), pre-trigger=%.2fs (%d samples)",
            self._chunk_samples,
            self._chunk_duration * 1000,
            self._num_proc_workers,
            self._fft_workers,
            ring_sec,
            pre_trigger_samples,
        )

    # -- Public API --

    async def run(self) -> None:
        """Start the streaming pipeline."""
        self._running = True
        self._loop = asyncio.get_running_loop()
        # Off the start path: a database write here delays the threads.
        self._hs_close_task = self._loop.create_task(
            self._hs_close_left_open(started_before=time.time())
        )
        if self._beacon is not None:
            self._beacon.mark()
        # Snapshot the isolation switches for this run (see __init__).
        want = self._isolation_wanted()
        if want != self._isolation_on:
            self._isolation_on = want
            self._recompute_chunk_params()
        self._tone_on = self._tone_wanted()

        recv_thread = threading.Thread(target=self._receiver_loop, name="recv", daemon=True)
        dispatch_thread = threading.Thread(target=self._dispatch_loop, name="dispatch", daemon=True)
        burst_thread = threading.Thread(
            target=self._burst_detection_loop, name="burst", daemon=True
        )
        recctl_thread = threading.Thread(target=self._recctl_loop, name="recctl", daemon=True)
        self._recctl_thread = recctl_thread
        self._recv_thread = recv_thread
        self._dispatch_thread = dispatch_thread
        self._burst_thread = burst_thread

        self._start_isolation()
        self._start_tone_detector()
        self._start_cell_detector()
        if not self._replay_mode:
            self._annotation_task = self._loop.create_task(self._annotations.run())

        if self._sched_writer is not None:
            self._sched_writer.start()
        recv_thread.start()
        dispatch_thread.start()
        burst_thread.start()
        recctl_thread.start()

        try:
            await self._result_consumer_loop()
        finally:
            self._running = False
            try:
                # Stop any active recording, waiting for the finalize job so the
                # capture files are properly closed before threads exit.
                if self._recording_state == "recording":
                    self._request_end_recording(wait=True, reason="shutdown")
                elif self._recording_state == "finalizing":
                    self._end_done.wait(timeout=15)
                self._recording_state = "idle"
                # Unblock threads (drain-safe: a full queue in lossless mode must not
                # wedge shutdown now that the consumers have stopped).
                _signal_stop(self._chunk_queue)
                _signal_stop(self._burst_queue)
                recv_thread.join(timeout=5)
                dispatch_thread.join(timeout=5)
                burst_thread.join(timeout=5)
                if self._sched_engine is not None:
                    # The receiver loop ended its runs; close any left.
                    self._sched_engine.stop("stopped")
                if self._sched_writer is not None:
                    self._sched_writer.stop(_WRITER_JOIN_TIMEOUT_SEC)
                # The burst thread (the stage's producer) has stopped; now the
                # stage (its stop() joins a worker thread, so off the loop), then
                # the attribution worker.
                await self._stop_isolation()
                if self._annotation_task is not None:
                    self._annotation_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await self._annotation_task
                    self._annotation_task = None
                self.high_sensitivity.end_now("stopped")
                await self._stop_tone_detector()
                await self._stop_cell_detector()
                self._recctl_queue.put(None)
                recctl_thread.join(timeout=5)
                self._recctl_thread = None
                # Final drain: the burst thread may have enqueued completed bursts
                # (via call_soon_threadsafe) after the consumer loop's last drain --
                # i.e. a burst finishing right at shutdown. Let those scheduled
                # enqueues run, then persist them so they aren't silently dropped.
                try:
                    await asyncio.sleep(0)
                    await self._drain_burst_results()
                except Exception:
                    logger.exception("Final burst-result drain failed during shutdown")
            finally:
                # Last, so a cancel landing during it (the supervisor's stop
                # timeout) cannot skip the thread shutdown above, and in a
                # finally so it still runs if that shutdown was cancelled. The
                # blocking joins above hold the loop, so the writer makes no
                # progress during them; it drains here, bounded.
                try:
                    await self._db_writer.drain(_DB_WRITE_DRAIN_SEC)
                except Exception:
                    logger.exception("DB write drain failed during shutdown")

    def stop(self) -> None:
        self._running = False

    @property
    def db_writes_dropped(self) -> int:
        """Per-window DB writes dropped because the background writer's queue
        was full (see _OrderedDbWriter)."""
        return self._db_writer.dropped

    @property
    def oldest_pending_write_start(self) -> datetime | None:
        """Window start of the oldest per-window DB write not yet finished,
        None when the writer is empty. The minute rollup holds back to it."""
        return self._db_writer.oldest_pending_start

    # -- Burst isolation / attribution --

    def _start_isolation(self) -> None:
        """Build and start the isolation stage (and rtl_433 worker) if enabled."""
        if not self._isolation_on:
            return
        if self._isolation_disabled_reason is not None:
            # The RAM guard refused it: off for this run.
            self._isolation_on = False
            return
        from rfobserver.pipeline.isolation import build_isolation

        assert self._loop is not None
        mm = self._module_manager
        replay_source = None
        if self._replay_mode:
            replay_source = self._replay_source or "replay"
        try:
            self._isolation, self._attrib_worker, self._rtl_status = build_isolation(
                self._settings,
                database=self._db,
                storage_path=str(self._storage.storage_path),
                loop=self._loop,
                module_feed=(lambda iq, rate, meta: mm.feed_bursts(iq, rate, meta))
                if mm is not None
                else None,
                refuse_saving=lambda: (
                    self._governor is not None and self._governor.state.refuse_recording
                ),
                replay_source=replay_source,
                on_label=self._add_label,
                max_per_sec=self.high_sensitivity.isolation_max_per_sec,
                on_burst_outcome=None if self._replay_mode else self._report_burst_outcome,
            )
        except Exception as exc:
            # Isolation is an add-on: the pipeline runs without it. Say why in
            # the health block and the config card.
            logger.exception("Burst isolation could not start; continuing without it")
            self._isolation = self._attrib_worker = None
            self._isolation_on = False
            self._isolation_disabled_reason = f"isolation could not start: {exc}"
            return
        if self._isolation is not None:
            self._isolation.start()
        if self._attrib_worker is not None:
            self._attrib_task = asyncio.create_task(self._attrib_worker.run())
        self._lead_limit = self._compute_lead_limit()

    def _compute_lead_limit(self) -> int | None:
        """How far (samples) the receiver may run ahead of the burst thread in
        lossless mode with isolation on; None when no limit applies.

        A burst completes at the evaluation after its last row, so when the
        burst thread has finished the grid ending at done_end, a burst it
        hands over can start as early as done_end - (eval interval + 3 margin
        rows) - ISOLATION_MAX_BURST_SEC - the guard band. The ring must still
        hold that sample when the stage reads it, and the burst thread only
        publishes done_end once the stage is idle.
        """
        if self._drop_on_overflow or self._isolation is None:
            return None
        if self._isolation_disabled_reason is not None:
            return None
        from rfobserver.processing.isolate import GUARD_SEC

        s = self._settings
        fs = float(s.BANDWIDTH)
        guard = int(GUARD_SEC * fs)
        reserve = (
            (int(s.BURST_EVAL_INTERVAL_ROWS) + 3) * self._slice_samples
            + int(float(s.ISOLATION_MAX_BURST_SEC) * fs)
            + 2 * guard
        )
        limit = self._pre_trigger_buf.capacity - reserve
        floor = 2 * self._chunk_samples
        if limit < floor:
            logger.warning(
                "Isolation ring (%d samples) leaves a lead of %d samples over the burst "
                "thread; clamped to 2 chunks, so bursts may expire (raise "
                "ISOLATION_LOOKBACK_SEC)",
                self._pre_trigger_buf.capacity,
                limit,
            )
            limit = floor
        return limit

    def _publish_burst_done(self, gen: int, end: int) -> None:
        """Burst thread: every grid up to stream position ``end`` is done."""
        with self._burst_done_cv:
            self._burst_done_gen = gen
            self._burst_done_end = end
            self._burst_done_cv.notify_all()

    def _wait_for_burst_lead(self, n: int, my_gen: int, my_tune_gen: int | None = None) -> None:
        """Receiver thread, lossless only: before writing ``n`` more samples,
        wait (50 ms steps) until the burst thread is within the lead limit.
        Stops waiting on shutdown, a reconfigure, a retune (``_tune_generation``
        differs from ``my_tune_gen``, by default its value on entry), or a dead
        burst thread."""
        if self._lead_limit is None:
            return
        if my_tune_gen is None:
            my_tune_gen = self._tune_generation
        ring = self._pre_trigger_buf
        with self._burst_done_cv:
            while (
                self._running
                and self._config_generation == my_gen
                and self._tune_generation == my_tune_gen
            ):
                limit = self._lead_limit
                if limit is None:
                    return
                done = self._burst_done_end if self._burst_done_gen == my_gen else 0
                if ring.total_written + n - done <= limit:
                    return
                bt = self._burst_thread
                if bt is None or not bt.is_alive():
                    logger.error(
                        "Lossless replay: the burst thread has died; no longer holding "
                        "the receiver back for isolation"
                    )
                    self._lead_limit = None
                    return
                self._burst_done_cv.wait(0.05)

    def dead_pipeline_threads(self) -> list[str]:
        """Names of the started recv / dispatch / burst threads that have exited."""
        threads = (self._recv_thread, self._dispatch_thread, self._burst_thread)
        started = [t for t in threads if t is not None and t.ident is not None]
        return [t.name for t in started if not t.is_alive()]

    async def _stop_isolation(self) -> None:
        """Stop the stage, then the attribution worker. Call only after the
        burst thread (the stage's producer) has stopped."""
        if self._isolation is not None:
            try:
                await asyncio.to_thread(self._isolation.stop)
            except Exception:
                logger.exception("Isolation stage stop failed")
        if self._attrib_worker is not None:
            self._attrib_worker.stop()
        if self._attrib_task is not None:
            # Its queue.get() only unblocks on cancel; stop() alone is not enough.
            self._attrib_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._attrib_task
            self._attrib_task = None

    # Completed bursts whose capture-clock times are kept, for their labels.
    _BURST_CAPTURE_KEEP = 2000

    def _capture_span_ms(self, b: BurstFingerprint) -> tuple[float, float] | None:
        """A completed burst's capture-clock [start, stop) in ms, None if unknown
        (burst thread)."""
        if b.start_sample is None or b.stop_sample is None:
            return None
        rate = float(self._settings.BANDWIDTH)
        start = self._chunk_times.time_ms(b.start_sample, rate)
        stop = self._chunk_times.time_ms(b.stop_sample, rate, end=True)
        if start is None or stop is None:
            return None
        return start, stop

    def _stamp_capture_times(self, bursts: list[BurstFingerprint]) -> None:
        """Set completed bursts' start/stop times to when the signal arrived
        (burst thread). The detector's times include its processing delay."""
        for b in bursts:
            span = self._capture_span_ms(b)
            if span is None:
                continue
            start, stop = span
            b.start_time = datetime.fromtimestamp(start / 1000.0, tz=timezone.utc)
            b.stop_time = datetime.fromtimestamp(stop / 1000.0, tz=timezone.utc)

    def _note_capture_times(self, bursts: list[BurstFingerprint]) -> None:
        """Remember completed bursts' capture-clock [start, stop) in ms (burst
        thread), for their attribution labels later (the loop)."""
        with self._burst_capture_lock:
            for b in bursts:
                span = self._capture_span_ms(b)
                if span is not None:
                    self._burst_capture_ms[b.burst_id] = span
            while len(self._burst_capture_ms) > self._BURST_CAPTURE_KEEP:
                self._burst_capture_ms.popitem(last=False)

    # -- OpenZMS burst annotations --

    def _annotations_active(self) -> bool:
        """Bursts go to OpenZMS as annotations: switched on, a monitor
        attached, and not a replay (which submits no observations)."""
        return (
            not self._replay_mode
            and self._zms_monitor is not None
            and bool(self._settings.ZMS_ANNOTATIONS_ENABLED)
        )

    async def _post_annotations(
        self, observation_id: str, annotations: list[dict[str, Any]]
    ) -> SubmitResult:
        zms = self._zms_monitor
        if zms is None:
            return SubmitResult(False, error="ZMS monitor detached")
        return await zms.post_annotations(observation_id, annotations)

    def _report_burst_outcome(self, burst_id: str, status: str, reason: str | None) -> None:
        """Isolation / attribution outcome callback, from any thread."""
        loop = self._loop
        if loop is None or not self._annotations_active():
            return
        with contextlib.suppress(RuntimeError):  # the loop has closed
            loop.call_soon_threadsafe(self._annotations.burst_outcome, burst_id, status, reason)

    async def _save_observation_id(
        self, start_time: datetime, center_hz: float, observation_id: str
    ) -> None:
        try:
            await self._db.set_avg_window_observation_id(
                start_time=start_time, sdr_center_freq_hz=center_hz, observation_id=observation_id
            )
        except Exception:
            logger.exception("Saving the ZMS observation id failed")

    def _add_label(self, r: AttributionResult) -> None:
        """Attribution sink (runs on the loop): keep decoded labels for the
        overlay, and hand every result to the annotation sender."""
        if self._annotations_active():
            self._annotations.attribution_result(r)
        burst_id = r.item.burst_id
        with self._burst_capture_lock:
            span = self._burst_capture_ms.pop(burst_id, None)
        if r.outcome != "decoded":
            return
        meta = r.item.meta
        label: dict[str, Any] = {
            "id": burst_id,
            "freq_low_hz": meta.get("freq_low_hz"),
            "freq_high_hz": meta.get("freq_high_hz"),
            "start_time_ms": meta.get("start_time_ms"),
            "stop_time_ms": meta.get("stop_time_ms"),
            "model": r.model,
            "protocol_id": r.protocol_id,
        }
        if span is not None:
            label["capture_start_ms"], label["capture_stop_ms"] = span
        self._labels.append(label)

    def _isolation_counts(self) -> dict[str, int]:
        """Stage counters plus attr_dropped (attribution queue evictions)."""
        if self._isolation is None:
            return {}
        counts = self._isolation.stats.snapshot()
        if self._attrib_worker is not None:
            counts["attr_dropped"] = self._attrib_worker.queue.dropped
        return counts

    def isolation_status(self) -> dict[str, Any]:
        return {
            "enabled": self._isolation is not None and self._isolation_disabled_reason is None,
            "attribution": self._attrib_worker is not None,
            "rtl433": self._rtl_status,
            "ring_sec": self._ring_sec,
            "disabled_reason": self._isolation_disabled_reason,
            "counts": self._isolation_counts(),
        }

    # -- Tone detector --

    def _start_tone_detector(self, *, force: bool = False) -> None:
        """Start the tone detector when it is switched on (or ``force``d, for a
        high-sensitivity run)."""
        self._tone_detector = None
        self._tone_disabled_reason = None
        if not (self._tone_on or force):
            return
        from rfobserver.pipeline.tone_detector import ToneDetector
        from rfobserver.processing.tone_detect import parse_tone_freqs

        s = self._settings
        try:
            freqs = parse_tone_freqs(s.TONE_DETECTOR_FREQS)
        except ValueError:
            freqs = []
            self._tone_disabled_reason = (
                f"TONE_DETECTOR_FREQS is not a list of Hz: {s.TONE_DETECTOR_FREQS!r}"
            )
        if not freqs:
            self._tone_disabled_reason = self._tone_disabled_reason or "no frequencies set"
            logger.error("Tone detector off: %s", self._tone_disabled_reason)
            return
        self._tone_detector = ToneDetector(
            self._db,
            freqs=freqs,
            threshold_db=float(s.TONE_DETECTOR_THRESHOLD_DB),
            meta=self._tone_meta,
            hs_run=self.high_sensitivity.run_at,
        )
        logger.info("Tone detector watching %s Hz", ", ".join(f"{f:.0f}" for f in freqs))

    async def _stop_tone_detector(self) -> None:
        """Write the tones still open."""
        det = self._tone_detector
        if det is None:
            return
        try:
            await asyncio.wait_for(det.stop(), timeout=_TONE_STOP_TIMEOUT_SEC)
        except (TimeoutError, asyncio.TimeoutError):  # noqa: UP041
            logger.warning("Tone detector did not finish writing in time")
        except Exception:
            logger.exception("Tone detector stop failed")

    # -- High-sensitivity mode --

    def _hs_burst_config(self, config: BurstDetectionConfig) -> BurstDetectionConfig:
        """``config`` with the threshold now in force (the same object when it
        already has it). Called by the burst thread once per grid."""
        threshold = self.high_sensitivity.burst_threshold_db()
        if config.threshold_high_db == threshold:
            return config
        return replace(config, threshold_high_db=threshold)

    def _hs_run_id(self) -> str | None:
        run = self.high_sensitivity.current()
        return run.id if run is not None else None

    def _on_hs_event(self, event: str, run: Any) -> None:
        """Controller listener (any thread): hand the tone detector's start
        or stop to the event loop."""
        if event == "end":
            self._hs_only_end(run)
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        # Counters are read here, as the run starts or ends, not when the
        # loop gets to it (the next run may already have started).
        counters = self._hs_counters()
        if event == "start":
            loop.call_soon_threadsafe(self._hs_on_start, run, counters)
        elif event == "end":
            loop.call_soon_threadsafe(self._hs_on_end, run, counters)
        loop.call_soon_threadsafe(lambda: loop.create_task(self._hs_tone_apply()))

    def _hs_schedule_tick(self, now: float) -> None:
        """Start high-sensitivity mode for a flagged schedule's run that is
        due: a capture's within HS_LEAD_SEC, ending with the capture; a
        high-sensitivity-only run (capture false) for its window itself, its
        outcome reported to the book. A run that finds another one on is
        skipped (logged; the capture records the run in force; an HS-only run
        is reported missed). Called on the event loop once per result."""
        book = self._schedules
        if book is None:
            return
        lead_ms = round(self._settings.HS_LEAD_SEC * 1000)
        now_ms = round(now * 1000)
        self._hs_sched_seen = {k: e for k, e in self._hs_sched_seen.items() if e > now}
        for s in book.snapshot()[1]:
            if not s.high_sensitivity:
                continue
            lead = lead_ms if s.capture else 0
            for k in runs_between(s, now_ms - s.duration_ms - lead + 1, now_ms + lead + 1, 2):
                start_ms = run_start_ms(s, k)
                # On past the capture's end by the lead too: the pipeline
                # processes it behind the radio.
                end = (start_ms + s.duration_ms + lead) / 1000
                # Unique even when a schedule is deleted and made again.
                run_id = f"{s.id}-{k}-{start_ms}"
                if run_id in self._hs_sched_seen or not start_ms - lead <= now_ms < end * 1000:
                    continue
                self._hs_sched_seen[run_id] = end
                if not s.capture:
                    self._hs_only_runs[run_id] = (s.id, k, start_ms)
                try:
                    self.high_sensitivity.start(
                        end - now,
                        run_id=run_id,
                        threshold_db=s.hs_threshold_db,
                        source="schedule",
                    )
                except HSError as exc:
                    logger.warning("High sensitivity for schedule run %s skipped: %s", run_id, exc)
                    if not s.capture:
                        del self._hs_only_runs[run_id]
                        book.report_run(
                            s.id,
                            k,
                            "missed",
                            start_ms=start_ms,
                            reason="hs_busy",
                            info={"detail": str(exc)},
                        )
                    continue
                if not s.capture:
                    book.report_run(s.id, k, "running", start_ms=start_ms, info={"hs_run": run_id})

    def _hs_only_end(self, run: Any) -> None:
        """A high-sensitivity-only schedule run ended: done when it ran its
        window, else partial with the reason (retune, stopped, deleted)."""
        entry = self._hs_only_runs.pop(run.id, None)
        book = self._schedules
        if entry is None or book is None:
            return
        sid, k, start_ms = entry
        reason = None if run.end_reason == "expired" else run.end_reason
        book.report_run(
            sid,
            k,
            "done" if reason is None else "partial",
            start_ms=start_ms,
            reason=reason,
            info={"hs_run": run.id},
        )

    def _hs_counters(self) -> dict[str, Any]:
        rx = self._receiver
        iso = self._isolation
        return {
            "overflow_events": int(getattr(rx, "overflow_events", 0) or 0),
            "overflow_lost_samples": int(getattr(rx, "overflow_lost_samples", 0) or 0),
            "recv_stalls": int(self._recv_stalls),
            "isolation": iso.stats.snapshot() if iso is not None else {},
        }

    def _hs_on_start(self, run: Any, counters: dict[str, Any]) -> None:
        self._hs_snap[run.id] = counters
        assert self._loop is not None
        self._loop.create_task(self._hs_save(run, None))

    def _hs_on_end(self, run: Any, counters: dict[str, Any]) -> None:
        """The summary follows once the run's late rows are in."""
        assert self._loop is not None
        self._loop.create_task(self._hs_finish(run, counters))

    async def _hs_finish(self, run: Any, end: dict[str, Any]) -> None:
        # Late rows (the burst thread's last batches, tones still being
        # written) land first.
        await asyncio.sleep(_HS_SUMMARY_DELAY_SEC)
        try:
            summary = await self.hs_summary(run, end)
        except Exception:
            logger.exception("High-sensitivity summary for %s failed", run.id)
            summary = None
        await self._hs_save(run, summary)
        self._hs_snap.pop(run.id, None)

    async def hs_summary(self, run: Any, end: dict[str, Any] | None = None) -> dict[str, Any]:
        """The run's counts and the counter changes from its start to ``end``
        (the counters as it ended; now when not given)."""
        now = end if end is not None else self._hs_counters()
        before = self._hs_snap.get(run.id) or now
        counts = await self._db.hs_run_counts(run.id)
        iso_keys = ("received", "picked", "gated_out", "copies")
        return {
            "id": run.id,
            "source": run.source,
            "start": run.start,
            "end": run.end,
            "ended": run.ended,
            "end_reason": run.end_reason,
            "threshold_db": run.threshold_db,
            **counts,
            "overflow_events": now["overflow_events"] - before["overflow_events"],
            "overflow_lost_samples": (
                now["overflow_lost_samples"] - before["overflow_lost_samples"]
            ),
            "recv_stalls": now["recv_stalls"] - before["recv_stalls"],
            "isolation": {
                k: now["isolation"].get(k, 0) - before["isolation"].get(k, 0) for k in iso_keys
            },
        }

    async def _hs_save(self, run: Any, summary: dict[str, Any] | None) -> None:
        try:
            await self._db.hs_run_save(
                {
                    "id": run.id,
                    "source": run.source,
                    "start": run.start,
                    "end": run.end,
                    "ended": run.ended,
                    "end_reason": run.end_reason,
                    "threshold_db": run.threshold_db,
                    "summary": summary,
                }
            )
        except Exception:
            logger.exception("Saving high-sensitivity run %s failed", run.id)

    async def _hs_close_left_open(self, started_before: float) -> None:
        """A run is never resumed: close any a restart left open (started
        before this pipeline did, so a run started since is left alone)."""
        try:
            n = await self._db.hs_run_close_open(
                "restart", started_before, started_before=started_before
            )
        except Exception:
            logger.exception("Closing high-sensitivity runs left open failed")
            return
        if n:
            logger.info("Closed %d high-sensitivity run(s) left open by a restart", n)

    async def _hs_tone_apply(self) -> None:
        """Bring the tone detector in line with the run now on: one is
        running while a run is (the routine one, or one a run started), and
        one a run started stops when no run is on. Serialised, and it reads
        the state when it runs, so runs ending and starting back to back keep
        their detector."""
        if self._hs_tone_lock is None:
            self._hs_tone_lock = asyncio.Lock()
        async with self._hs_tone_lock:
            run = self.high_sensitivity.current()
            if run is not None:
                if self._tone_detector is None:
                    self._start_tone_detector(force=True)
                    if self._tone_detector is not None:
                        self._hs_tone_owner = run.id
                elif self._hs_tone_owner is not None:
                    self._hs_tone_owner = run.id  # the next run carries it on
            elif self._hs_tone_owner is not None:
                self._hs_tone_owner = None
                await self._stop_tone_detector()
                self._tone_detector = None

    def _start_cell_detector(self) -> None:
        """Start the cellular UE detector when it is switched on (not in
        replay: a replay's stream positions are not the original's)."""
        self._cell_detector = None
        s = self._settings
        if not s.CELL_DETECTOR_ENABLED or self._replay_mode:
            self._cell_off_reason = "replay" if self._replay_mode else "switched off"
            return
        self._cell_off_reason = None
        from rfobserver.pipeline.cell_detector import CellDetector

        self._cell_detector = CellDetector(
            self._db,
            rise_db=float(s.CELL_PULSE_RISE_DB),
            tol_ms=float(s.CELL_GRID_TOL_MS),
            min_pulses=int(s.CELL_MIN_PULSES),
            segment_s=float(s.CELL_SEGMENT_SEC),
            meta=self._tone_meta,
            # The mock receiver has no device clock (see capture/clock.py).
            check_clock=not s.MOCK_RECEIVER,
            lost=self._samples_lost,
        )
        logger.info("Cellular UE detector on")

    def _samples_lost(self, a: int, b: int) -> int:
        """Samples the receiver lost at stream positions [a, b) (its gap log)."""
        with self._stream_gaps_lock:
            return sum(lost for pos, lost in self._stream_gaps if a <= pos < b)

    async def _stop_cell_detector(self) -> None:
        """Write the trains still open."""
        det = self._cell_detector
        if det is None:
            return
        try:
            await asyncio.wait_for(det.stop(), timeout=_TONE_STOP_TIMEOUT_SEC)
        except (TimeoutError, asyncio.TimeoutError):  # noqa: UP041
            logger.warning("Cellular UE detector did not finish writing in time")
        except Exception:
            logger.exception("Cellular UE detector stop failed")

    def cell_detector_status(self) -> dict[str, Any]:
        det = self._cell_detector
        if det is None:
            return {"enabled": False, "disabled_reason": self._cell_off_reason, "counts": None}
        return {
            "enabled": det.disabled_reason is None,
            "disabled_reason": det.disabled_reason,
            "counts": det.stats,
        }

    def _tone_meta(self) -> dict[str, Any]:
        rx_config = getattr(self._receiver, "config", None)
        return {
            "sample_rate_hz": float(
                getattr(rx_config, "bandwidth_hz", None) or self._settings.BANDWIDTH
            ),
            "gain_db": float(getattr(rx_config, "gain_db", None) or self._settings.GAIN),
            "device_serial": getattr(self._receiver, "serial", None),
        }

    def tone_detector_status(self) -> dict[str, Any]:
        det = self._tone_detector
        return {
            "enabled": det is not None,
            "disabled_reason": self._tone_disabled_reason,
            "freqs": {f"{f:.0f}": st for f, st in det.status_freqs().items()} if det else None,
            "counts": dict(det.stats) if det is not None else None,
        }

    def _maybe_log_isolation(self) -> None:
        """Log the isolation counters once a minute when they changed."""
        if self._isolation is None:
            return
        now = time.monotonic()
        if now - self._isolation_log_at < _ISOLATION_LOG_INTERVAL_SEC:
            return
        self._isolation_log_at = now
        counts = self._isolation_counts()
        if counts and counts != self._isolation_logged:
            self._isolation_logged = counts
            logger.info("Isolation: %s", counts)

    def reconfigure(self) -> None:
        """Signal all threads to pick up changed settings.

        Called by the config route after updating ``AppSettings`` in place.
        The receiver thread will stop streaming, recompute chunk params,
        rebuild buffers, and resume.  The dispatch and burst threads will
        rebuild their PSD / burst configs on the next iteration.
        """
        self._config_generation += 1
        logger.info("Reconfiguration requested (gen=%d)", self._config_generation)
        self.high_sensitivity.end_now("retune")

    async def retune(self, freq_hz: int, timeout_sec: float = 5.0) -> RetuneResult:
        """Retune the running stream to ``freq_hz`` without re-opening the SDR.

        The receiver thread stops the stream, tunes, waits for LO lock and
        restarts; this returns at LO lock. A retune posted while another is
        pending replaces its target, and both callers get the final result. A
        full reconfigure that lands meanwhile wins (``applied="reconfigure"``).
        Without a running receiver thread nothing is tuned and the result is
        ``applied="settings"``. Raises ``TimeoutError`` after ``timeout_sec``.
        """
        freq_hz = int(freq_hz)
        recv = self._recv_thread
        if not self._running or recv is None or not recv.is_alive():
            return _settings_only(freq_hz)
        self.high_sensitivity.end_now("retune")
        fut: Future[RetuneResult] = Future()
        with self._tune_lock:
            self._tune_target = freq_hz
            self._tune_waiters.append(fut)
            self._tune_generation += 1
            gen = self._tune_generation
        logger.info("Retune to %d Hz requested (tune gen=%d)", freq_hz, gen)
        if not recv.is_alive():
            # The loop exited after the check above; its exit may have drained
            # the waiters before this one was added.
            with self._tune_lock, contextlib.suppress(ValueError):
                self._tune_waiters.remove(fut)
            return fut.result() if fut.done() else _settings_only(freq_hz)
        try:
            return await asyncio.wait_for(asyncio.wrap_future(fut), timeout_sec)
        except asyncio.TimeoutError:
            with self._tune_lock, contextlib.suppress(ValueError):
                self._tune_waiters.remove(fut)
            raise TimeoutError(
                f"retune to {freq_hz} Hz did not complete in {timeout_sec}s"
            ) from None

    def tuning_status(self) -> dict[str, Any]:
        """What the radio is tuned to, and the retune counters (for /health)."""
        last = self._last_retune
        return {
            "center_freq_hz": self._tuned_hz,
            "last_retune_utc": self._last_retune_utc,
            "last_retune": last.to_dict() if last is not None else None,
            "retunes_total": self._retunes_total,
            "full_reconfigures_total": self._full_reconfigures_total,
        }

    def _resolve_tune_waiters(self, waiters: list[Future[RetuneResult]], res: RetuneResult) -> int:
        """Receiver thread: complete the retunes it took with one result.
        Returns how many waiters took it (a waiter that timed out is
        cancelled and does not)."""
        if res.applied != "settings":
            self._last_retune = res
            self._last_retune_utc = datetime.now(timezone.utc).isoformat()
        delivered = 0
        for fut in waiters:
            with contextlib.suppress(InvalidStateError):
                fut.set_result(res)
                delivered += 1
        return delivered

    def _revert_failed_tune(self, target: int, radio_hz: int | None) -> bool:
        """Receiver thread: after a failed tune, point the settings back at the
        frequency the radio is at, unless they no longer name ``target`` (a
        later request changed them). Returns True when they were changed."""
        s = self._settings
        if radio_hz is None or int(s.FREQUENCY_START) != int(target):
            return False
        object.__setattr__(s, "FREQUENCY_START", int(radio_hz))
        object.__setattr__(s, "FREQUENCY_END", int(radio_hz))
        return True

    def _finish_failed_tune(
        self,
        waiters: list[Future[RetuneResult]],
        res: RetuneResult,
        target: int,
        radio_hz: int | None,
    ) -> None:
        """Receiver thread: revert the settings, then answer the waiters. The
        revert comes first so any route that persists afterwards (its 502, or
        its 504 after a late timeout) writes the reverted values. When no
        waiter took the result, no route will persist the revert, so .env is
        written here (never under replay: settings hold the capture's tuning)."""
        reverted = self._revert_failed_tune(target, radio_hz)
        delivered = self._resolve_tune_waiters(waiters, res)
        if reverted and delivered == 0 and not self._replay_mode:
            self._persist_reverted_settings()

    def _persist_reverted_settings(self) -> None:
        """Receiver thread: write .env with the route's helper (imported here:
        the web layer imports the pipeline)."""
        try:
            from rfobserver.web.routes.config import _persist_settings

            _persist_settings(self._settings)
        except Exception:
            logger.exception("Persisting the reverted frequency failed")

    def _tune_valid_from_utc(self, tune: TuneInfo | None) -> str | None:
        """Receiver thread: the LO-lock time as ISO-8601 UTC, on the capture
        clock (the device time at lock through the same offset estimate the
        chunk capture times use; the host time at lock without a device clock)."""
        if tune is None:
            return None
        t = self._capture_clock.chunk_start(
            tune.locked_device_time, 0, float(self._settings.BANDWIDTH), tune.locked_host_time
        )
        return datetime.fromtimestamp(t, tz=timezone.utc).isoformat()

    def _tune_result(
        self,
        applied: str,
        requested_hz: int,
        stall_ms: float | None,
        stream_position: int | None,
        valid_from_utc: str | None,
        error: str | None = None,
    ) -> RetuneResult:
        """Receiver thread: a RetuneResult from the receiver's last tune."""
        tune: TuneInfo | None = getattr(self._receiver, "last_tune", None)
        return RetuneResult(
            applied=applied,
            requested_hz=int(requested_hz),
            center_freq_hz=tune.center_freq_hz if tune is not None else None,
            lo_locked=tune.lo_locked if tune is not None else None,
            lo_lock_ms=tune.lo_lock_ms if tune is not None else None,
            stall_ms=stall_ms,
            valid_from_utc=valid_from_utc,
            stream_position=stream_position,
            error=error,
        )

    def set_replay_recording(self, on: bool) -> None:
        """Opt in/out of recording during replay (manual record only)."""
        self._replay_record = bool(on)

    def _recording_refusal(self) -> str | None:
        """Why a recording may not start now, or None. Storage step >= 3:
        free space is below the floor and nothing RFObserver can delete
        would raise it. Also held after a disk_floor/write_error stop until
        the governor's next tick."""
        g = self._governor
        if g is None:
            return None
        st = g.state
        if st.refuse_recording:
            h = st.to_health()
            return (
                f"Recording refused: free space {h['free_gb']} GB is below the "
                f"{h['floor_gb']} GB floor (storage step {st.step}, {h['step_text']})"
            )
        # Held until the second tick to complete after the stop: ticks run one
        # at a time from one loop, so the first may have sampled before the
        # stop, but the second began after it.
        hold = self._storage_hold
        if hold is not None and g.ticks <= hold[0] + 1:
            return (
                f"Recording held: the last capture stopped for {hold[1]}; "
                "waiting for the next storage check"
            )
        return None

    def _note_refusal(self, reason: str) -> None:
        if reason != self._last_refusal:
            logger.warning(reason)
        self._last_refusal = reason

    def _refused(self) -> bool:
        """True (and noted) when storage refuses a recording right now;
        otherwise clears any stale refusal and returns False."""
        reason = self._recording_refusal()
        if reason is not None:
            self._note_refusal(reason)
            return True
        self._last_refusal = None
        return False

    def start_recording(self) -> None:
        """Start recording IQ data immediately (manual mode)."""
        if self._replay_mode and not self._replay_record:
            return
        if self._refused():
            return
        with self._rec_lock:
            # "finalizing" means a finalize job still reads the recording
            # fields; beginning now would clobber them.
            if self._recording_state in ("recording", "finalizing"):
                return
            self._trigger_initiated = False
            self._begin_recording()

    @property
    def trigger_armed(self) -> bool:
        """Whether the power trigger may start captures. Persisted as
        TRIGGER_CONTINUOUS: armed stays armed after each capture until
        disarmed, and a capture in progress does not change it."""
        return bool(self._settings.TRIGGER_CONTINUOUS)

    def arm_trigger(self) -> None:
        """Arm the power trigger: a capture starts whenever power exceeds the
        threshold, and the trigger re-arms after each one."""
        self._settings.TRIGGER_CONTINUOUS = True
        if self._replay_mode or self._refused():
            # Stays armed: waiting starts after the replay, or once storage
            # accepts recordings again.
            return
        with self._rec_lock:
            if self._recording_state == "idle":
                self._recording_state = "armed"
        logger.info("Trigger armed (threshold=%.1f dB)", self._settings.TRIGGER_THRESHOLD_DB)

    def disarm_trigger(self) -> None:
        """Disarm the power trigger. A capture in progress keeps running."""
        self._settings.TRIGGER_CONTINUOUS = False
        with self._rec_lock:
            if self._recording_state == "armed":
                self._recording_state = "idle"
            self._rearm_hold = False
        logger.info("Trigger disarmed")

    def stop_recording(self) -> None:
        """Stop the capture in progress (manual or triggered). The arm state is
        unchanged; while armed, the trigger waits for power to drop below the
        threshold before it can fire again.

        Finalization runs on the recording-control thread; a manual stop waits
        for it so the call keeps its synchronous API semantics (the web route
        already wraps this in asyncio.to_thread).
        """
        if self._recording_state == "recording":
            self._rearm_hold = True
            self._request_end_recording(wait=True, reason="manual")
        elif self._recording_state == "finalizing":
            self._end_done.wait(timeout=15)
        else:
            return
        with self._rec_lock:
            if self._recording_state != "recording":
                self._recording_state = "armed" if self._can_wait_armed() else "idle"
        self._trigger_initiated = False
        logger.info("Recording stopped")

    def _can_wait_armed(self) -> bool:
        return self.trigger_armed and not self._replay_mode

    def _schedule_recctl(self, fn: Callable[[], None]) -> None:
        """Run ``fn`` on the recording-control thread; inline when the pipeline
        isn't running (unit tests drive begin/end directly)."""
        t = self._recctl_thread
        if t is not None and t.is_alive():
            self._recctl_queue.put(fn)
        else:
            fn()

    def _recctl_loop(self) -> None:
        """Recording-control thread: serializes finalize jobs off the hot path."""
        while True:
            fn = self._recctl_queue.get()
            if fn is None:
                return
            try:
                fn()
            except Exception:
                logger.exception("Recording-control job failed")

    def _request_end_recording(self, wait: bool, reason: str = "manual") -> None:
        """Flip recording -> finalizing and hand finalization to the control
        thread. ``wait`` (manual stop, shutdown) blocks until the job finishes;
        the receiver thread always passes wait=False and never stalls."""
        with self._rec_lock:
            if self._recording_state != "recording":
                return
            self._stop_reason = reason
            # Stops chunk writes (_check_trigger_and_record), which gate on the
            # exact "recording" state. Grid appends deliberately continue: they
            # gate on _grid_accepting so the rows covering the tail of the IQ,
            # still in the worker pool at this point, can land before the file
            # is closed.
            # Freeze the IQ end position before the flip: grid rows are
            # trimmed against it, and grids still in flight keep arriving
            # after this point (that is the tail _await_tail_grids waits for).
            self._recording_end_sample = self._recording_next_pos
            self._recording_state = "finalizing"
            self._end_done.clear()
        self._schedule_recctl(self._end_recording)
        if wait:
            self._end_done.wait(timeout=15)

    def recording_status(self) -> dict[str, object]:
        """Return current recording state for the API."""
        duration = 0.0
        if self._recording_state == "recording" and self._recording_start > 0:
            duration = time.monotonic() - self._recording_start
        return {
            "state": self._recording_state,
            "armed": self.trigger_armed,
            # The capture in progress was started by the trigger (vs manually).
            "triggered": self._trigger_initiated,
            # Armed, but held after a manual stop until power drops below the
            # threshold.
            "hold": self._rearm_hold,
            "file": self._recording_file,
            "bytes": self._recording_bytes,
            "duration_sec": round(duration, 1),
            "dropped_chunks": self._recording_dropped,
            # The refusal in force now (not the last one logged), so the UI
            # notice clears as soon as storage recovers.
            "refused": self._recording_refusal(),
        }

    def _note_recv_timing(
        self,
        t_start: float,
        t_recv: float,
        t_ring: float,
        t_modules: float,
        t_trigger: float,
        t_end: float,
        gc_ms: float,
    ) -> None:
        """Flag a receiver iteration that risks a UHD overflow.

        UHD buffers ~160 ms at 26 Msps (num_recv_frames=1024), so the thread
        must be back in recv() quickly. Two ways it is not: its own work after
        recv() (ring write, modules, trigger/recording, queue) takes long, or
        recv() itself returns far later than a chunk's worth of IQ, which
        means the thread was waiting for the GIL or the CPU. Either is logged
        with the breakdown so an overflow can be tied to its cause. *gc_ms* is
        how much of the iteration Python's garbage collector was running.
        """
        chunk_ms = self._chunk_duration * 1000.0
        recv_ms = (t_recv - t_start) * 1000.0
        work_ms = (t_end - t_recv) * 1000.0
        if work_ms <= RECV_STALL_WORK_MS and recv_ms <= chunk_ms + RECV_STALL_EXTRA_MS:
            return
        self._recv_stalls += 1
        if t_end - self._last_stall_log < 1.0:
            return
        self._last_stall_log = t_end
        logger.warning(
            "RECV STALL: recv=%.1fms (chunk %.1fms) gc=%.1fms work=%.1fms "
            "[ring=%.1f modules=%.1f trigger/record=%.1f queue=%.1f] recording=%s stalls=%d",
            recv_ms,
            chunk_ms,
            gc_ms,
            work_ms,
            (t_ring - t_recv) * 1000.0,
            (t_modules - t_ring) * 1000.0,
            (t_trigger - t_modules) * 1000.0,
            (t_end - t_trigger) * 1000.0,
            self._recording_state,
            self._recv_stalls,
        )

    def receive_loss(self) -> dict[str, int]:
        """Cumulative UHD overflow loss since this receiver was built."""
        return {
            "overflow_events": int(getattr(self._receiver, "overflow_events", 0)),
            "overflow_lost_samples": int(getattr(self._receiver, "overflow_lost_samples", 0)),
        }

    # Backward-compat aliases for existing /api/trigger endpoints
    def manual_trigger(self) -> None:
        self.start_recording()

    def stop_trigger(self) -> None:
        self.stop_recording()

    # -- Receiver thread --

    def _receiver_loop(self) -> None:
        """Runs on a dedicated thread.  Calls recv_chunk() and feeds queues.

        Streaming state is kept across dwell iterations: we only call
        ``start_streaming`` / ``stop_streaming`` when the target frequency
        actually changes (or on reconfig / shutdown). In single-frequency
        mode the radio streams continuously instead of cycling stop→start
        every ``DURATION_SEC``.
        """
        s = self._settings
        recv_count = 0
        my_gen = self._config_generation
        my_tune_gen = self._tune_generation
        current_streaming_freq: int | None = None
        # The frequency a retune moved the stream to. It stands in for the
        # settings' frequency list (which retune() does not re-read) until the
        # next full reconfigure, which tunes from settings again.
        retuned_freq: int | None = None
        # Where and since when the current tuning is valid: the ring position
        # and the LO-lock time (UTC) of the last start.
        tune_pos: int | None = None
        tune_valid_from: str | None = None
        # Retunes a full reconfigure took over; completed at its first LO lock.
        reconf_waiters: list[Future[RetuneResult]] | None = None
        reconf_target = 0

        def _stop_read() -> bool:
            """True when a stop, reconfigure or retune should end the read."""
            return (
                not self._running
                or self._config_generation != my_gen
                or self._tune_generation != my_tune_gen
            )

        def _note_start() -> None:
            nonlocal tune_pos, tune_valid_from
            tune_pos = self._pre_trigger_buf.total_written
            tune_valid_from = self._tune_valid_from_utc(getattr(self._receiver, "last_tune", None))

        def _ensure_streaming(target_freq: int) -> None:
            nonlocal current_streaming_freq
            if current_streaming_freq == target_freq:
                return
            if current_streaming_freq is not None:
                self._receiver.stop_streaming()
            self._receiver.start_streaming(target_freq)
            current_streaming_freq = target_freq
            self._tuned_hz = int(target_freq)
            _note_start()

        def _ensure_stopped() -> None:
            nonlocal current_streaming_freq
            if current_streaming_freq is not None:
                self._receiver.stop_streaming()
                current_streaming_freq = None

        def _take_tune() -> tuple[int, list[Future[RetuneResult]]]:
            """The latest retune target and every waiter posted so far."""
            nonlocal my_tune_gen
            with self._tune_lock:
                my_tune_gen = self._tune_generation
                waiters = self._tune_waiters
                self._tune_waiters = []
                target = self._tune_target
            return (int(target) if target is not None else self._tuned_hz), waiters

        def _do_retune() -> None:
            """Retune the running stream: stop (drains), tune, LO lock, start.
            Never re-opens the device or rebuilds the ring and buffers.

            The waiters taken here are always answered: anything raising
            before they are (a wedged stop, say) answers them with an error
            result and re-raises, so their routes revert and answer 502
            instead of timing out into a 504 that keeps the target."""
            t0 = time.monotonic()
            target, waiters = _take_tune()
            previous = current_streaming_freq
            # What _retune_to has done so far, for the handler below.
            state: dict[str, Any] = {"answered": False, "radio_hz": previous}
            try:
                _retune_to(target, waiters, t0, state)
            except BaseException as exc:
                if not state["answered"]:
                    logger.exception("Retune to %d Hz failed before the tune", target)
                    self._finish_failed_tune(
                        waiters,
                        RetuneResult(
                            applied="settings",
                            requested_hz=target,
                            center_freq_hz=None,
                            lo_locked=None,
                            lo_lock_ms=None,
                            stall_ms=None,
                            valid_from_utc=None,
                            stream_position=None,
                            error=str(exc) or type(exc).__name__,
                        ),
                        target,
                        state["radio_hz"],
                    )
                raise

        def _retune_to(
            target: int, waiters: list[Future[RetuneResult]], t0: float, state: dict[str, Any]
        ) -> None:
            nonlocal current_streaming_freq, retuned_freq

            def stall() -> float:
                return (time.monotonic() - t0) * 1000.0

            previous = current_streaming_freq
            if previous == target:
                # Already there: nothing spans a tuning change, nothing restarts.
                retuned_freq = target
                state["answered"] = True
                self._resolve_tune_waiters(
                    waiters, self._tune_result("radio", target, stall(), tune_pos, tune_valid_from)
                )
                return
            if self._sched_engine is not None:
                self._sched_engine.stop("retuned")
            self._request_end_recording(wait=False, reason="retune")
            _ensure_stopped()
            if self._config_generation != my_gen:
                # A full reconfigure landed meanwhile: it wins, and completes
                # these retunes once its stream reaches LO lock.
                with self._tune_lock:
                    self._tune_waiters[:0] = waiters
                state["answered"] = True
                return
            error: str | None = None
            try:
                self._receiver.start_streaming(target)
                tuned = target
            except Exception as exc:
                error = str(exc) or type(exc).__name__
                logger.exception("Retune to %d Hz failed; restoring %s Hz", target, previous)
                try:
                    if previous is None:
                        raise RuntimeError("no previous frequency to restore") from exc
                    self._receiver.start_streaming(previous)
                    tuned = previous
                except Exception:
                    logger.exception("Restoring the frequency failed; full reconfigure")
                    retuned_freq = None
                    self._config_generation += 1
                    state["answered"] = True
                    # Settings go back to the old frequency so the full
                    # reconfigure does not tune to the failed target.
                    self._finish_failed_tune(
                        waiters,
                        RetuneResult(
                            applied="reconfigure",
                            requested_hz=target,
                            center_freq_hz=None,
                            lo_locked=None,
                            lo_lock_ms=None,
                            stall_ms=stall(),
                            valid_from_utc=None,
                            stream_position=None,
                            error=error,
                        ),
                        target,
                        previous,
                    )
                    return
            state["radio_hz"] = tuned
            stall_ms = stall()
            current_streaming_freq = tuned
            retuned_freq = tuned
            self._tuned_hz = int(tuned)
            # No sample of the new tuning is in the ring yet, so the boundary
            # is the restart position.
            boundary = self._pre_trigger_buf.mark_boundary()
            _note_start()
            # A manual start inside the stall snapshotted the old centre: end
            # it here so no recording spans the tuning change.
            if self._recording_state == "recording" and self._recording_center_hz != self._tuned_hz:
                self._request_end_recording(wait=False, reason="retune")
            res = self._tune_result("radio", target, stall_ms, boundary, tune_valid_from, error)
            logger.info(
                "Retuned to %d Hz in %.1f ms (lo_lock_ms=%s, position=%d)%s",
                tuned,
                stall_ms,
                res.lo_lock_ms,
                boundary,
                f"; error: {error}" if error else "",
            )
            state["answered"] = True
            if error is None:
                self._retunes_total += 1
                self._resolve_tune_waiters(waiters, res)
            else:
                self._finish_failed_tune(waiters, res, target, tuned)

        self._gc_timer.start()
        try:
            while self._running:
                # Reconfig tears down and re-initializes the streamer, so we
                # must stop_streaming() first to issue stop_cont before the
                # streamer object is replaced.
                if self._config_generation != my_gen:
                    _ensure_stopped()
                    if self._sched_engine is not None:
                        self._sched_engine.stop("retuned")
                    my_gen = self._config_generation
                    self._full_reconfigures_total += 1
                    retuned_freq = None
                    # A pending retune is taken over: the reconfigure tunes to
                    # the settings frequency, which already holds its target.
                    target, waiters = _take_tune()
                    if waiters:
                        reconf_waiters = (reconf_waiters or []) + waiters
                        reconf_target = target
                    self._reconfigure_receiver()
                    self._recompute_chunk_params()
                    self._lead_limit = self._compute_lead_limit()
                    logger.info("Receiver loop reconfigured")

                if self._tune_generation != my_tune_gen:
                    _do_retune()
                    if self._config_generation != my_gen:
                        continue

                freqs = [retuned_freq] if retuned_freq is not None else self._build_frequency_list()
                logger.debug(
                    "Receiver loop: sweep %d freqs, running=%s",
                    len(freqs),
                    self._running,
                )

                for center_freq in freqs:
                    if not self._running:
                        logger.info("Receiver loop: stopping (running=False)")
                        return
                    if self._config_generation != my_gen:
                        logger.info("Receiver loop: breaking for reconfig")
                        break
                    if self._tune_generation != my_tune_gen:
                        break

                    # Only retune+restart when the frequency actually changes.
                    # Single-freq deployments stay continuously streaming.
                    _ensure_streaming(center_freq)
                    if reconf_waiters is not None:
                        self._resolve_tune_waiters(
                            reconf_waiters,
                            self._tune_result(
                                "reconfigure", reconf_target, None, tune_pos, tune_valid_from
                            ),
                        )
                        reconf_waiters = None

                    # Dwell at this frequency for DURATION_SEC
                    chunks_per_dwell = max(1, int(s.DURATION_SEC / self._chunk_duration))

                    for _ in range(chunks_per_dwell):
                        if (
                            not self._running
                            or self._config_generation != my_gen
                            or self._tune_generation != my_tune_gen
                        ):
                            break

                        # Get a buffer — never block the receiver thread
                        try:
                            buf = self._buf_pool.get_nowait()
                        except queue.Empty:
                            buf = np.zeros(self._chunk_samples, dtype=np.int32)

                        gc_before = self._gc_timer.total_ms()
                        recv_time = time.monotonic()
                        n = self._receiver.recv_chunk(buf, stop=_stop_read)
                        t_recv_done = time.monotonic()
                        self._count_live_chunk(n)
                        capture_time = self._capture_clock.chunk_start(
                            getattr(self._receiver, "last_device_time", None),
                            n,
                            float(s.BANDWIDTH),
                            time.time(),
                        )

                        # A read cut short by a retune, reconfigure or stop: its
                        # samples (old tuning) go to the ring, recordings and
                        # scheduled captures, but not to PSD and bursts, which
                        # assume whole chunks.
                        interrupted = n < len(buf) and _stop_read()
                        if n < len(buf) and not interrupted:
                            logger.warning("recv_chunk short: %d/%d samples", n, len(buf))

                        # Lossless replay with isolation: hold the ring write
                        # until the burst thread (and stage) are close enough
                        # behind that nothing isolation still needs is overwritten.
                        if not self._drop_on_overflow:
                            self._wait_for_burst_lead(n, my_gen, my_tune_gen)

                        # Log this chunk's receive gaps at stream positions
                        # BEFORE the ring write, so a pre-roll read that
                        # includes the chunk also sees its gaps. chunk_start
                        # also lets the recording check its own continuity.
                        chunk_gaps = [g for g in self._receiver.last_gaps if g[0] < n]
                        chunk_start = self._pre_trigger_buf.total_written
                        if chunk_gaps:
                            with self._stream_gaps_lock:
                                for off, lost in chunk_gaps:
                                    self._stream_gaps.append((chunk_start + off, lost))

                        # Store raw SC16 in pre-trigger buffer
                        self._pre_trigger_buf.write(buf[:n])
                        t_ring = time.monotonic()

                        # Scheduled captures cut their runs from the stream
                        # (enqueue only; never blocks this thread).
                        if self._sched_engine is not None:
                            try:
                                self._sched_engine.on_chunk(
                                    buf[:n],
                                    chunk_start,
                                    capture_time,
                                    chunk_gaps,
                                    float(center_freq),
                                    float(s.BANDWIDTH),
                                    self._pre_trigger_buf,
                                )
                            except Exception:
                                self._sched_errors += 1
                                if (
                                    self._sched_errors in (1, 100)
                                    or self._sched_errors % 10000 == 0
                                ):
                                    logger.exception(
                                        "Scheduled captures: chunk handling failed (%d)",
                                        self._sched_errors,
                                    )

                        # Feed upstream modules (GPU processing, non-blocking)
                        if self._module_manager is not None:
                            self._module_manager.feed_all(buf[:n], center_freq, s.BANDWIDTH)
                        t_modules = time.monotonic()

                        # Handle recording / trigger
                        self._check_trigger_and_record(buf[:n], chunk_gaps, chunk_start)
                        t_trigger = time.monotonic()

                        # Enqueue for processing — best-effort, drop if behind.
                        # In lossless mode block until the dispatch loop drains a
                        # slot so no chunk is ever dropped, but poll ``_running``
                        # on a short timeout so shutdown can't wedge the thread on
                        # a full queue.
                        if interrupted:
                            with contextlib.suppress(queue.Full):
                                self._buf_pool.put_nowait(buf)
                        elif self._drop_on_overflow:
                            try:
                                self._chunk_queue.put_nowait(
                                    (buf, recv_time, chunk_start, capture_time, center_freq)
                                )
                            except queue.Full:
                                self._dropped_chunks += 1
                                with contextlib.suppress(queue.Full):
                                    self._buf_pool.put_nowait(buf)
                        else:
                            while self._running:
                                try:
                                    self._chunk_queue.put(
                                        (buf, recv_time, chunk_start, capture_time, center_freq),
                                        timeout=0.1,
                                    )
                                    break
                                except queue.Full:
                                    continue
                            else:
                                with contextlib.suppress(queue.Full):
                                    self._buf_pool.put_nowait(buf)

                        self._note_recv_timing(
                            recv_time,
                            t_recv_done,
                            t_ring,
                            t_modules,
                            t_trigger,
                            time.monotonic(),
                            self._gc_timer.total_ms() - gc_before,
                        )
                        recv_count += 1
                        if recv_count % 50 == 0:
                            recv_ms = (t_recv_done - recv_time) * 1000
                            loss = self.receive_loss()
                            logger.info(
                                "TIMING recv#%d: recv=%.1fms dropped=%d (IQ=%.1fms) "
                                "handoff_dropped=%d/%d ovf=%d lost=%d stalls=%d",
                                recv_count,
                                recv_ms,
                                self._dropped_chunks,
                                self._chunk_duration * 1000,
                                self._result_handoff.dropped,
                                self._burst_handoff.dropped,
                                loss["overflow_events"],
                                loss["overflow_lost_samples"],
                                self._recv_stalls,
                            )

        except Exception as exc:
            logger.exception("Receiver loop crashed")
            self._receiver_error = exc
        finally:
            self._gc_timer.stop()
            # A wedged USB link can make either stop raise; the waiters below
            # must still be answered and the dispatch thread still signalled.
            try:
                if self._sched_engine is not None:
                    self._sched_engine.stop("stopped")
                _ensure_stopped()
            except Exception:
                logger.exception("Stopping the stream on exit failed")
            # Retunes still pending will never be tuned: only settings applied.
            with self._tune_lock:
                left = self._tune_waiters + (reconf_waiters or [])
                self._tune_waiters = []
                target = self._tune_target if self._tune_target is not None else self._tuned_hz
            if left:
                self._resolve_tune_waiters(left, _settings_only(target))
            logger.info("Receiver loop exiting (running=%s)", self._running)
            _signal_stop(self._chunk_queue)

    def _check_trigger_and_record(
        self,
        sc16_buf: np.ndarray[Any, np.dtype[Any]],
        gaps: Sequence[tuple[int, int]] = (),
        chunk_start: int | None = None,
    ) -> None:
        """Handle recording and trigger logic for each chunk.

        ``gaps`` are the chunk's receive gaps, ``(offset_in_chunk, lost)``;
        ``chunk_start`` is its stream position (see _write_recording_chunk).
        """
        if self._replay_mode and not self._replay_record:
            return
        state = self._recording_state

        if state == "recording":
            if self._writer_error is not None:
                self._request_end_recording(wait=False, reason="write_error")
                return
            if self._disk_floor_hit:
                self._request_end_recording(wait=False, reason="disk_floor")
                return
            self._write_recording_chunk(sc16_buf, gaps, chunk_start)

            # Auto-stop on the effective max duration (RAM-derived cap in RAM mode).
            if (time.monotonic() - self._recording_start) >= self._effective_max_sec:
                self._request_end_recording(wait=False, reason="max_duration")
                return

            # Auto-stop for trigger-initiated recordings when power drops
            if self._trigger_initiated:
                power_db = self._chunk_power_db(sc16_buf)
                self._rec_power.add_db(power_db)
                if not power_db > self._settings.TRIGGER_THRESHOLD_DB:
                    self._below_threshold_count += 1
                    if self._below_threshold_count >= self._settings.TRIGGER_HYSTERESIS:
                        self._request_end_recording(wait=False, reason="trigger_end")
                else:
                    self._below_threshold_count = 0
            return

        armed = self._can_wait_armed()
        with self._rec_lock:
            state = self._recording_state
            if state == "recording":
                # A manual start flipped the state while this thread waited for
                # the lock. Its pre-roll read may or may not include this chunk;
                # the continuity check in _write_recording_chunk sorts that out.
                # The auto-stop checks run on the next chunk.
                self._write_recording_chunk(sc16_buf, gaps, chunk_start)
                return
            if state == "idle" and armed:
                # An armed trigger waits whenever idle -- on sensor start, when
                # it is armed, and (since a capture's finalize job ends in the
                # idle state) as the re-arm after each capture. While that job
                # runs the state is "finalizing", so re-arming — and the next
                # capture — waits for finalization to complete.
                self._recording_state = "armed"
                state = "armed"
            elif state == "armed" and not armed:
                # Disarmed elsewhere (config page, or a replay started).
                self._recording_state = "idle"
                return
            if state != "armed":
                return

            power_db = self._chunk_power_db(sc16_buf)
            above = power_db > self._settings.TRIGGER_THRESHOLD_DB
            if self._rearm_hold:
                # After a manual stop: fire only on a new crossing.
                if not above:
                    self._rearm_hold = False
                return
            if above:
                # Stay armed on refusal: once space is back the next crossing fires.
                if self._refused():
                    return
                self._trigger_initiated = True
                self._begin_recording()
                # The chunk that fired is in the capture (pre-roll): count it.
                self._rec_power.add_db(power_db)
                # No explicit write of this chunk: the pre-trigger read inside
                # _begin_recording already includes it (it was ring-buffered
                # before this check), so recording it here too would duplicate it.
                # Its gaps were logged before the ring write, so the pre-roll
                # mapping covers them too.

    def _chunk_power_db(self, sc16_buf: np.ndarray[Any, np.dtype[Any]]) -> float:
        """Fast subsampled mean power of raw SC16 data, in dB.

        Returns power in dB re 50 ohm (|z|^2 / 50) — the same scale as
        ``iq_utils.calculate_iq_statistics`` and the iq2ram reference
        ``compute_mean_power_db``. That makes TRIGGER_THRESHOLD_DB compare
        directly against the power values the dashboard/history UI shows;
        without the /50 the threshold sat ~17 dB above the displayed power
        and the trigger fired while the observed power looked below it.
        """
        raw16 = sc16_buf.view(np.int16).reshape(-1, 2)
        step = max(1, len(raw16) // 4096)
        sub = raw16[::step].astype(np.float32) / 32768.0
        power_sq = sub[:, 0] ** 2 + sub[:, 1] ** 2
        return float(10.0 * np.log10(np.mean(power_sq) / 50.0 + 1e-30))

    def _write_recording_chunk(
        self,
        sc16_buf: np.ndarray[Any, np.dtype[Any]],
        gaps: Sequence[tuple[int, int]] = (),
        chunk_start: int | None = None,
    ) -> None:
        """Write a chunk to the active recording (RAM buffer or disk queue).

        ``gaps`` (``(offset_in_chunk, lost)``) land at the chunk's file
        position. A dropped chunk becomes one gap holding its own samples and
        the overflow losses inside it.

        ``chunk_start`` (the pre-trigger ring's ``total_written`` before this
        chunk) is checked against the stream position right after the file's
        last sample, which a manual start on another thread can leave out of
        step with this chunk: samples the file already holds (the start's
        pre-roll read included them) are trimmed, and samples that never
        reached it become one gap.
        """
        n = len(sc16_buf)
        ram_buf = self._recording_buf
        file_pos = self._recording_buf_pos if ram_buf is not None else self._recording_bytes // 4

        if chunk_start is not None:
            next_pos = self._recording_next_pos
            if self._pre_trigger_buf is not self._recording_ring:
                # Reconfigured: the new ring restarts positions at 0, so there
                # is nothing to compare with. Continue from this chunk.
                self._recording_ring = self._pre_trigger_buf
            elif next_pos is not None and chunk_start < next_pos:
                skip = next_pos - chunk_start
                if skip >= n:
                    return  # the whole chunk is already in the file
                sc16_buf = sc16_buf[skip:]
                # Gaps before `skip` are inside the pre-roll and were mapped
                # there; one at `skip` (stream next_pos) was not, so it stays.
                gaps = [(off - skip, lost) for off, lost in gaps if off >= skip]
                chunk_start += skip
                n = len(sc16_buf)
            elif next_pos is not None and chunk_start > next_pos:
                self._add_missing_stretch(file_pos, next_pos, chunk_start)

        if ram_buf is not None:
            # RAM-buffered mode
            end = file_pos + n
            written = end <= len(ram_buf)
            if written:
                ram_buf[file_pos:end] = sc16_buf
                self._recording_buf_pos = end
                self._recording_bytes = end * 4  # int32 = 4 bytes
            else:
                self._drop_recording_chunk(file_pos, n, gaps)
                logger.warning("RAM buffer full: dropped chunk")
        else:
            # Disk-streaming mode: convert to bytes on receiver thread
            # (.tobytes() is a fast C-level copy that plays well with GIL)
            try:
                self._recording_queue.put_nowait(("iq", sc16_buf.tobytes()))
                self._recording_bytes += n * 4
                written = True
            except queue.Full:
                written = False
                self._drop_recording_chunk(file_pos, n, gaps)
                logger.warning("Recording queue full: dropped chunk")
        # A dropped chunk is already a gap: the next chunk continues after it.
        if chunk_start is not None:
            self._recording_next_pos = chunk_start + n
            if self._recording_start_sample is None:
                # No pre-roll was written, so the file starts at this chunk.
                self._recording_start_sample = chunk_start
        if written:
            for off, lost in gaps:
                self._add_recording_gap(file_pos + off, lost, overflow=True)

    def _add_missing_stretch(self, file_pos: int, next_pos: int, chunk_start: int) -> None:
        """Account stream ``[next_pos, chunk_start)``, which never reached the
        file, as one gap at ``file_pos``.

        The overflow gaps logged inside it count as overflow events, but their
        lost samples are inside this single gap, as for a dropped chunk. A gap
        logged at ``chunk_start`` belongs to the next chunk's own gaps.
        """
        with self._stream_gaps_lock:
            logged = [lost for s, lost in self._stream_gaps if next_pos <= s < chunk_start]
        if file_pos > 0:
            self._recording_overflows += len(logged)
        self._add_recording_gap(file_pos, chunk_start - next_pos + sum(logged), overflow=False)

    def _drop_recording_chunk(self, file_pos: int, n: int, gaps: Sequence[tuple[int, int]]) -> None:
        """Account a chunk that never reached the file as one gap at ``file_pos``.

        Its UHD overflow gaps still count as overflow events, but their lost
        samples are inside this single gap, so they are not added twice.
        """
        self._recording_dropped += 1
        if file_pos > 0:
            self._recording_overflows += len(gaps)
        self._add_recording_gap(file_pos, n + sum(lost for _, lost in gaps), overflow=False)

    def _add_recording_gap(self, index: int, lost: int, *, overflow: bool) -> None:
        """Record samples missing from the file right before ``index`` (> 0).

        Gaps at the same index (a missing stretch or dropped chunk and the
        next chunk's own gap, or consecutive drops) merge into one entry.
        """
        if index <= 0 or lost <= 0:
            return
        self._recording_lost += lost
        if overflow:
            self._recording_overflows += 1
        # Indices never decrease, so only the last entry can match. Merging
        # adds no entry, so it never sets gaps_truncated.
        if self._recording_gaps and self._recording_gaps[-1][0] == index:
            self._recording_gaps[-1][1] += lost
        elif len(self._recording_gaps) < _MAX_RECORDED_GAPS:
            self._recording_gaps.append([index, lost])
        else:
            self._recording_gaps_truncated = True

    def _add_preroll_gaps(self, ring: CircularBuffer, start: int, end: int, written: int) -> None:
        """Map the logged receive gaps inside a pre-roll into the recording.

        The pre-roll holds stream ``[start, end)`` of ``ring``; the file got
        its first ``written`` samples. If the ring was replaced since the read
        (reconfiguration), the log belongs to the new ring and none apply.
        """
        with self._stream_gaps_lock:
            logged = list(self._stream_gaps) if self._pre_trigger_buf is ring else []
        for idx, lost in _preroll_gaps(logged, start, end, written):
            self._add_recording_gap(idx, lost, overflow=True)

    def _unique_capture_name(self, stem: str) -> str:
        """``<stem>.sc16``, or ``<stem>-2.sc16``, ``-3`` ... when a capture of
        that name exists in auto/ or manual/: two starts in one second would
        otherwise overwrite the first (and share its iq_captures row)."""
        dirs = (self._storage.auto_dir, self._storage.manual_dir)
        name = f"{stem}.sc16"
        n = 1
        while any((d / name).exists() for d in dirs):
            n += 1
            name = f"{stem}-{n}.sc16"
        return name

    def _begin_recording(self) -> None:
        """Start recording: allocate the RAM buffer or start the disk writer.

        Runs at the fire site (receiver thread for triggers, a web worker for
        manual starts) under ``_rec_lock``. Only cheap, non-blocking work stays
        here: in disk mode the capture files are opened inside the writer
        thread and the pre-trigger samples are queued by reference (no
        ``.tobytes()`` copy), so the receiver thread never stalls on capture
        start. RAM-buffered mode still allocates its (RAM-bounded) buffer
        synchronously.
        """
        # The trigger path (arm_trigger / _check_trigger_and_record) already
        # gates itself before ever calling this, so this gate in practice only
        # guards the manual start_recording() call chain -- and must let it
        # through once the user has opted in via set_replay_recording(True).
        if self._replay_mode and not self._replay_record:
            return
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        # Triggered/continuous captures -> auto/ (FIFO); manual/replay -> manual/.
        self._recording_dir = (
            self._storage.auto_dir if self._trigger_initiated else self._storage.manual_dir
        )
        self._recording_file = self._unique_capture_name(
            f"{self._receiver.serial}-{self._settings.HOSTNAME}-{ts}"
        )
        self._recording_bytes = 0
        self._recording_dropped = 0
        self._recording_gaps = []
        self._recording_lost = 0
        self._recording_overflows = 0
        self._recording_gaps_truncated = False
        self._stop_reason = None
        # Supersede any abandoned writer before clearing its outputs.
        with self._writer_gen_lock:
            self._writer_gen += 1
            self._writer_error = None
            self._disk_floor_hit = False
        self._recording_wall_start = None
        self._recording_start = time.monotonic()
        self._below_threshold_count = 0
        self._rec_power.reset()
        self._recording_grids = []
        self._recording_freq_axis = None
        self._recording_time_res = 0.0
        self._recording_cal_offset = self._settings.CAL_OFFSET_DB
        self._recording_center_hz = self._tuned_hz
        self._grid_rows = 0
        self._grid_dropped = 0
        self._grid_min = float("inf")
        self._grid_max = float("-inf")
        self._effective_max_sec = _effective_max_recording_sec(
            self._settings, _mem_available_bytes()
        )
        if self._effective_max_sec != float("inf"):
            logger.info("Recording auto-stop cap: %.1fs", self._effective_max_sec)
        from rfobserver.storage import psd_grid

        s = self._settings
        ring = self._pre_trigger_buf
        # The ring may be longer than TRIGGER_PRE_SEC (isolation lookback); the
        # pre-roll is only the newest TRIGGER_PRE_SEC of it.
        pre_data, pre_end = ring.read_tail_with_position(int(s.TRIGGER_PRE_SEC * s.BANDWIDTH))
        t_read = time.time()
        pre_start = pre_end - len(pre_data)
        # Nothing spans a retune: samples before the latest boundary in the
        # pre-roll were captured at the old tuning, so the file starts at it.
        b = ring.boundary_in(pre_start, pre_end)
        if b is not None:
            pre_data = pre_data[b - pre_start :]
            pre_start = b
        # Take only the buffered grid rows that actually cover this recording's
        # IQ. Grids reach the pre-buffer behind the chunk queue and worker pool,
        # so when that latency exceeds TRIGGER_PRE_SEC (the field default of
        # 0.2 s against ~820 ms of latency) every buffered grid predates
        # pre_start and this correctly yields nothing: the rows covering the
        # pre-roll have not been computed yet and arrive shortly after as live
        # grids. Selecting by arrival order instead put the .psd ~820 ms out of
        # step with its .sc16. See
        # docs/debugging/2026-09-22_trigger-psd-iq-misalignment.md.
        pre_roll = self._grid_prebuf.drain(from_sample=pre_start)
        self._grid_first_sample = None
        self._grid_last_sample = 0
        self._recording_end_sample = None
        if pre_roll is not None:
            self._recording_freq_axis = pre_roll.freq_axis
            self._recording_time_res = pre_roll.time_res
            self._grid_min = pre_roll.grid_min
            self._grid_max = pre_roll.grid_max
            self._grid_first_sample = pre_roll.start_sample
            self._grid_last_sample = pre_roll.start_sample + pre_roll.rows * self._slice_samples

        if s.RECORDING_RAM_BUFFER:
            self._grid_raw_path = None
            # Pre-allocate RAM for the (RAM-bounded) max recording duration.
            max_sec = self._effective_max_sec if self._effective_max_sec != float("inf") else 30.0
            total_samples = int((s.TRIGGER_PRE_SEC + max_sec) * s.BANDWIDTH)
            self._recording_buf = np.zeros(total_samples, dtype=np.int32)
            self._recording_buf_pos = 0

            written = 0
            if len(pre_data) > 0:
                written = min(len(pre_data), total_samples)
                self._recording_buf[:written] = pre_data[:written]
                self._recording_buf_pos = written
                self._recording_bytes = written * 4
                self._add_preroll_gaps(ring, pre_start, pre_end, written=written)
            self._anchor_recording(ring, pre_start, written, len(pre_data), t_read)

            # Seed the grid list with the pre-roll grids; live grids append after.
            if pre_roll is not None:
                self._recording_grids = list(pre_roll.grids)

            self._grid_accepting = True
            self._recording_state = "recording"
            logger.info(
                "Recording started (RAM): %s (%.1f MB allocated)",
                self._recording_file,
                total_samples * 4 / 1e6,
            )
        else:
            self._recording_buf = None
            self._recording_buf_pos = 0
            self._grid_raw_path = psd_grid.grid_paths(self._recording_dir / self._recording_file)[0]

            old = self._abandoned_writer
            if old is not None and old.is_alive():
                logger.warning(
                    "A previous recording's writer is still blocked; "
                    "the new recording uses its own queue and writer"
                )
            else:
                self._abandoned_writer = None
            # A fresh queue for this recording, in place before anything is
            # queued; chunk and grid writes use self._recording_queue.
            rec_queue: queue.Queue[Any] = queue.Queue(maxsize=64)
            self._recording_queue = rec_queue

            # Queue the pre-trigger samples by reference — the writer's
            # f.write() accepts any buffer-like object, so the old .tobytes()
            # copy (hundreds of MB on the receiver thread) is unnecessary.
            written = 0
            if len(pre_data) > 0:
                try:
                    rec_queue.put_nowait(("iq", pre_data))
                    written = len(pre_data)
                    self._recording_bytes = written * 4
                    self._add_preroll_gaps(ring, pre_start, pre_end, written=written)
                except queue.Full:
                    logger.warning("Recording queue full: pre-trigger dropped")
            self._anchor_recording(ring, pre_start, written, len(pre_data), t_read)

            # Seed the pre-roll grids ahead of any live grid so the .psd starts
            # at the pre-trigger head. Queued before the writer thread starts, so
            # they are the first rows it writes; live grids follow after the
            # state flip below.
            if pre_roll is not None:
                for g in pre_roll.grids:
                    try:
                        rec_queue.put_nowait(
                            ("grid", np.ascontiguousarray(g, dtype=np.float32).tobytes())
                        )
                        self._grid_rows += int(g.shape[0])
                    except queue.Full:
                        self._grid_dropped += int(g.shape[0])

            self._writer_progress = _WriterProgress()
            self._writer_thread = threading.Thread(
                target=self._file_writer_loop,
                args=(
                    rec_queue,
                    self._writer_gen,
                    self._recording_dir / self._recording_file,
                    self._grid_raw_path,
                    self._writer_progress,
                ),
                name="writer",
                daemon=True,
            )
            self._writer_thread.start()
            # Flip last: chunk writes gate on this state, and they must enter
            # the queue behind the pre-trigger samples seeded above.
            self._grid_accepting = True
            self._recording_state = "recording"
            logger.info("Recording started (disk): %s", self._recording_file)

    def _anchor_recording(
        self, ring: CircularBuffer, pre_start: int, written: int, pre_len: int, t_read: float
    ) -> None:
        """Pin where the file starts, once the pre-roll is placed (before the
        state flips to "recording").

        In the stream: the continuity check in _write_recording_chunk continues
        from ``pre_start + written`` in ``ring``, or from the first chunk when
        nothing was written. In wall time: start_time is the pre-roll read
        time minus the pre-roll's span (its samples plus the loss mapped into
        it), not the metadata write time, which runs late by the finalize
        latency.
        """
        self._recording_ring = ring
        self._recording_next_pos = pre_start + written if written > 0 else None
        self._recording_start_sample = pre_start if written > 0 else None
        rx_config = getattr(self._receiver, "config", None)
        rate = float(getattr(rx_config, "bandwidth_hz", None) or self._settings.BANDWIDTH)
        span = (pre_len + self._recording_lost) / rate if rate > 0 else 0.0
        self._recording_wall_start = t_read - span

    def _finish_late_capture(self, rec: _AbandonedCapture, size: int, clean: bool) -> None:
        """Writer thread, after an abandoned writer exits: rewrite the capture's
        metadata from its files (it was written at finalize from a short file).

        Updates the .json (bytes, samples, duration, time span), the .psd
        sidecar's row count, the archive index and the database row. When the
        writer exited cleanly every queued sample reached disk, so the capture
        is no longer marked failed; ``finished_late`` keeps what happened and
        the original error. The collection statistics keep the bytes counted
        at finalize."""
        import json as _json

        from rfobserver.storage import psd_grid

        path = rec.path
        json_path = path.with_suffix(".json")
        try:
            meta: Any = _json.loads(json_path.read_text())
        except (OSError, ValueError):
            meta = None
        samples = size // 4
        if isinstance(meta, dict):
            rate = float(meta.get("sample_rate_hz") or self._settings.BANDWIDTH) or 1.0
            old_samples = int(meta.get("total_samples") or 0)
            old_bytes = int(meta.get("total_bytes") or 0)
            meta["total_bytes"] = size
            meta["total_samples"] = samples
            meta["duration_sec"] = round(samples / rate, 3)
            if isinstance(meta.get("time_span_sec"), (int, float)):
                meta["time_span_sec"] = round(
                    meta["time_span_sec"] + (samples - old_samples) / rate, 3
                )
            if clean:
                meta["write_failed"] = False
                meta.pop("write_error", None)
                meta["finished_late"] = {
                    "after_sec": round(time.monotonic() - rec.at, 1),
                    "bytes_after_metadata": size - old_bytes,
                    "error": rec.error,
                }
            psd_grid.write_text_atomic(json_path, _json.dumps(meta, indent=2))

        # The writer also finished the streamed .psd after its row count was taken.
        raw_path, grid_meta_path = psd_grid.grid_paths(path)
        try:
            grid_meta = _json.loads(grid_meta_path.read_text())
            row_bytes = 4 * int(grid_meta["num_bins"])
            grid_size = raw_path.stat().st_size
            rows = grid_size // row_bytes
            if grid_size % row_bytes:
                os.truncate(raw_path, rows * row_bytes)
            if rows != grid_meta.get("rows"):
                grid_meta["rows"] = rows
                psd_grid.write_text_atomic(grid_meta_path, _json.dumps(grid_meta))
        except (OSError, ValueError, KeyError, TypeError, ZeroDivisionError):
            pass  # no grid for this capture, or it is gone

        self._storage.track(path)

        if (
            isinstance(meta, dict)
            and not self._replay_mode
            and self._loop is not None
            and self._db is not None
        ):
            try:
                start = datetime.fromisoformat(str(meta["start_time"]))
            except (KeyError, ValueError):
                return
            span = meta.get("time_span_sec") or meta["duration_sec"]
            db = self._db
            update = functools.partial(
                db.update_iq_capture_span,
                path.name,
                stop_time=start + timedelta(seconds=float(span)),
                duration_sec=meta["duration_sec"],
                total_samples=samples,
            )
            self._loop.call_soon_threadsafe(lambda: asyncio.ensure_future(update()))

    def _writer_stalled(self, waited_from: float) -> tuple[str, str, float] | None:
        """Why finalize should give up on the current writer, or None to keep
        waiting: (reason, operation, seconds it has been blocked)."""
        prog = self._writer_progress
        op = prog.op if prog is not None else "write"
        blocked = prog.blocked_sec() if prog is not None else 0.0
        if blocked >= _WRITER_JOIN_TIMEOUT_SEC:
            return f"made no progress for {_WRITER_JOIN_TIMEOUT_SEC:g} s", op, blocked
        if time.monotonic() - waited_from >= _WRITER_MAX_WAIT_SEC:
            return f"did not finish within {_WRITER_MAX_WAIT_SEC:g} s", op, blocked
        return None

    def _end_recording(self) -> None:
        """Finalize the recording (runs on the recording-control thread).

        The requester has already flipped the state to "finalizing", which
        stops chunk and grid writes; the job ends by setting "idle" (and the
        done event) so continuous mode can re-arm. The state flip and event
        live in a finally so a failure can never wedge the state machine.
        """
        try:
            self._finalize_recording()
        finally:
            # Set before "idle", so a continuous re-arm already sees the hold.
            # A failed write also holds when the stop itself was ordinary (a
            # RAM-mode flush fails at finalize, after a manual or timed stop).
            reason = self._stop_reason
            if reason not in ("disk_floor", "write_error") and self._writer_error is not None:
                reason = "write_error"
            if self._governor is not None and reason in ("disk_floor", "write_error"):
                self._storage_hold = (self._governor.ticks, reason)
            self._recording_state = "idle"
            self._end_done.set()

    def _await_tail_grids(self) -> None:
        """Wait for the in-flight PSD grids covering the tail of the recording.

        The IQ is written synchronously in the receive loop but grids emerge
        several chunks later, so at stop time the last chunks of IQ have no
        grid rows yet. Without this wait the .psd ends short of the .sc16 by one
        pipeline latency, and for a capture shorter than that latency it never
        reaches the trigger instant at all. Returns as soon as the grids reach
        the recording's last sample, which is the normal case.

        A timeout here is not fatal: the rows that did arrive are still
        correctly placed, the .psd is simply short, and the warning says by how
        much.
        """
        end = self._recording_end_sample
        if end is None or self._recording_start_sample is None:
            time.sleep(0.05)
            return
        cap = float(self._settings.RECORDING_MAX_SEC or 0.0)
        if not math.isfinite(cap) or cap <= 0:
            cap = 0.0
        cap = min(max(cap, _GRID_TAIL_DRAIN_FLOOR_SEC), _GRID_TAIL_DRAIN_CEILING_SEC)
        deadline = time.monotonic() + cap
        while self._grid_last_sample < end and time.monotonic() < deadline:
            time.sleep(0.02)
        if self._grid_last_sample < end:
            rate = float(self._settings.BANDWIDTH) or 1.0
            logger.warning(
                "PSD tail did not drain within %.1fs; .psd is %.3fs short of the IQ",
                cap,
                (end - self._grid_last_sample) / rate,
            )

    def _finalize_recording(self) -> None:
        """Stop recording, flush to disk, write metadata."""
        self._await_tail_grids()
        # Past this point no further grid rows may enter the file: the writer
        # thread is about to be stopped and its handle closed.
        self._grid_accepting = False

        duration = time.monotonic() - self._recording_start
        base_name = self._recording_file or "recording.sc16"

        # Add drop count to filename if any chunks were lost
        if self._recording_dropped > 0:
            base_name = base_name.replace(".sc16", f"_drop{self._recording_dropped}.sc16")
            self._recording_file = base_name

        if self._recording_buf is not None:
            # RAM mode: flush buffer to disk. tofile() streams the array straight
            # to the file — avoids the transient full-size copy that .tobytes()
            # makes, which would double IQ RAM right at the memory-cap boundary.
            filepath = self._recording_dir / base_name
            used = self._recording_buf[: self._recording_buf_pos]
            try:
                used.tofile(str(filepath))
            except OSError as exc:
                # Whatever reached disk is kept; metadata, DB insert and
                # eviction still run, flagged as failed.
                self._writer_error = describe_write_error(exc)
            self._recording_buf = None
            self._recording_buf_pos = 0
        else:
            # Disk mode: stop the writer thread, waiting while it makes
            # progress (see _writer_stalled). Bounded put: if the writer
            # already died (disk full / EROFS), the queue may be full and no
            # consumer will ever drain it, so a plain blocking put would wedge
            # recctl in "finalizing" forever. The sentinel goes to this
            # recording's own queue.
            waited_from = time.monotonic()
            stall: tuple[str, str, float] | None = None
            while True:
                try:
                    self._recording_queue.put(None, timeout=0.2)
                    break
                except queue.Full:
                    stall = self._writer_stalled(waited_from)
                    if stall is not None:
                        logger.error("Recording writer not draining; abandoning writer thread")
                        break
            if self._writer_thread is not None:
                while self._writer_thread.is_alive():
                    self._writer_thread.join(timeout=0.2)
                    if self._writer_thread.is_alive():
                        stall = stall or self._writer_stalled(waited_from)
                        if stall is not None:
                            break
                if self._writer_thread.is_alive():
                    reason, op, blocked = stall or ("did not exit", "write", 0.0)
                    logger.error(
                        "Recording writer %s (blocked in %s for %.1f s); abandoning writer thread",
                        reason,
                        op,
                        blocked,
                    )
                    self._abandoned_writer = self._writer_thread
                    # The capture is not complete as far as this metadata can
                    # tell: flag it rather than record a clean short file. This
                    # generation is still current (the next start bumps it), so
                    # the flag is this recording's. A writer error already set
                    # is more specific and is kept. When the writer does exit,
                    # _finish_late_capture brings the metadata up to the file.
                    with self._writer_gen_lock:
                        if self._writer_error is None:
                            self._writer_error = _writer_timeout_error(reason, op, blocked)
                        self._abandoned_paths[self._writer_gen] = _AbandonedCapture(
                            self._recording_dir / base_name, time.monotonic(), self._writer_error
                        )
                    if not self._writer_thread.is_alive():
                        # It exited before the entry above existed; whichever
                        # side pops the entry handles it. Too late to tell
                        # whether it failed, so the capture stays flagged.
                        self._note_abandoned_writer_exit(self._writer_gen)
                self._writer_thread = None

            # Rename file if drops occurred
            if self._recording_dropped > 0:
                orig_name = base_name.replace(f"_drop{self._recording_dropped}.sc16", ".sc16")
                orig = self._recording_dir / orig_name
                dest = self._recording_dir / base_name
                if orig.exists():
                    orig.rename(dest)

        # Metadata comes from the file on disk, never from the enqueue counter.
        self._recording_bytes = self._bytes_from_file(self._recording_dir / base_name)
        if self._writer_error is not None:
            self._report_write_error(f"{base_name}: {self._writer_error}")

        # Finalize the PSD grid companion (<base>.psd + .psd.json). Disk mode
        # streamed rows via the writer thread (which owns and has closed the
        # file by the join above); RAM mode flushes its list here row-by-row
        # (no np.concatenate). Either way, no whole-grid RAM copy.
        from rfobserver.storage import psd_grid

        raw_path, meta_path = psd_grid.grid_paths(self._recording_dir / base_name)
        if self._grid_raw_path is not None:
            # If the .sc16 was drop-renamed, move the streamed grid to match.
            if self._grid_raw_path != raw_path:
                with contextlib.suppress(OSError):
                    self._grid_raw_path.rename(raw_path)
            self._grid_raw_path = None
        elif self._recording_grids:
            try:
                with open(raw_path, "wb") as fh:
                    for g in self._recording_grids:
                        fh.write(np.ascontiguousarray(g, dtype=np.float32).tobytes())
                        self._grid_rows += g.shape[0]
            except OSError as exc:
                self._report_write_error(f"{raw_path.name}: {describe_write_error(exc)}")
            self._recording_grids = []
        if self._recording_freq_axis is not None:
            # The row count must come from the file, never from the queued-rows
            # counter. A row counted at put time but not written (a late put
            # racing the writer's shutdown) would make the sidecar claim more
            # rows than exist, and load_grid's memmap then fails outright with
            # "mmap length is greater than file size". Truncate any partial
            # trailing row for the same reason.
            num_bins = int(self._recording_freq_axis.shape[0])
            row_bytes = 4 * num_bins
            if num_bins > 0 and raw_path.exists():
                size = raw_path.stat().st_size
                actual_rows = size // row_bytes
                if size % row_bytes:
                    with contextlib.suppress(OSError):
                        os.truncate(raw_path, actual_rows * row_bytes)
                if actual_rows != self._grid_rows:
                    logger.warning(
                        "PSD grid rows on disk (%d) differ from rows queued (%d); "
                        "reporting the file",
                        actual_rows,
                        self._grid_rows,
                    )
                self._grid_rows = actual_rows
        if self._grid_rows > 0 and self._recording_freq_axis is not None:
            try:
                psd_grid.write_meta(
                    meta_path,
                    rows=self._grid_rows,
                    num_bins=int(self._recording_freq_axis.shape[0]),
                    time_resolution_s=self._recording_time_res,
                    center_freq_hz=self._recording_center_hz,
                    bandwidth_hz=self._settings.BANDWIDTH,
                    freq_axis=self._recording_freq_axis,
                    grid_min=(0.0 if self._grid_min == float("inf") else self._grid_min),
                    grid_max=(0.0 if self._grid_max == float("-inf") else self._grid_max),
                    cal_offset_db=self._recording_cal_offset,
                    start_sample_offset=(
                        self._grid_first_sample - self._recording_start_sample
                        if self._grid_first_sample is not None
                        and self._recording_start_sample is not None
                        else 0
                    ),
                    slice_samples=self._slice_samples,
                )
                logger.info("PSD data saved: %s (%d rows)", meta_path.name, self._grid_rows)
            except OSError as exc:
                self._report_write_error(f"{meta_path.name}: {describe_write_error(exc)}")

        # Write companion metadata JSON
        self._write_recording_metadata(base_name, duration)

        # Schedule the detections sidecar (<base>.detections.json) after a grace
        # period so late-arriving burst detections inside the capture window are
        # persisted. This method runs off the event loop, so hand the coroutine
        # back to the loop thread-safely; failures never affect recording.
        if self._loop is not None and self._db is not None:
            sc16 = self._recording_dir / base_name
            grace = self._settings.DETECTIONS_SIDECAR_GRACE_SEC
            self._loop.call_soon_threadsafe(
                lambda: asyncio.ensure_future(self._deferred_sidecar(sc16, grace))
            )

        logger.info(
            "Recording saved: %s (%d bytes, %.1fs, %d dropped, %d grid rows dropped, "
            "%d overflow gaps (%d samples lost))",
            base_name,
            self._recording_bytes,
            duration,
            self._recording_dropped,
            self._grid_dropped,
            self._recording_overflows,
            self._recording_lost,
        )

        # Keep the capture archive bounded by ARCHIVE_MAX_GB via FIFO eviction of
        # oldest captures. Runs for every finalized capture (this newest one is
        # never evicted), so continuous triggering cannot fill the disk. Sync the
        # cap from settings first -- ARCHIVE_MAX_GB may have been changed at
        # runtime via /config/apply after LocalStorage snapshotted it at startup.
        self._storage.max_bytes = int(self._settings.ARCHIVE_MAX_GB * 1024**3)
        self._storage.priority_share = self._settings.PRIORITY_SHARE
        # Track the new capture (stats just its files), mark it (and its event)
        # priority if it is, then trim the index's oldest: no directory walk
        # per recording.
        self._storage.track(self._recording_dir / base_name)
        self._apply_priority(self._recording_dir / base_name)
        self._storage.enforce_cap()

    def _report_write_error(self, message: str) -> None:
        """Log a failed write and set the governor's sticky flag."""
        logger.error("Write failed: %s", message)
        if self._governor is not None:
            self._governor.report_write_error(message)

    def _check_disk_floor(self, gen: int | None = None) -> None:
        """Writer thread, about once per second of IQ: end the recording
        cleanly if free space is below half the floor, before ENOSPC. A
        writer whose generation ``gen`` is no longer current does nothing."""
        if gen is not None and gen != self._writer_gen:
            return
        try:
            du = self._disk_usage(self._recording_dir)
        except OSError:
            return
        floor = resolve_floor(self._settings.DISK_MIN_FREE_GB, du.total)
        if du.free < floor * HARD_FLOOR_FRACTION and not self._disk_floor_hit:
            with self._writer_gen_lock:
                if gen is not None and gen != self._writer_gen:
                    return
                self._disk_floor_hit = True
            logger.warning(
                "Free space %.2f GB below half the %.2f GB floor: ending the recording",
                du.free / 1024**3,
                floor / 1024**3,
            )

    def _bytes_from_file(self, path: Path) -> int:
        """The capture's true size, from the closed file: a partial trailing
        sample (a short write) is truncated away. The enqueue counter can
        claim bytes that never reached the disk."""
        try:
            size = path.stat().st_size
        except OSError:
            return 0
        whole = size - size % 4
        if whole != size:
            with contextlib.suppress(OSError):
                os.truncate(path, whole)
        if whole != self._recording_bytes and self._writer_error is None:
            logger.warning(
                "IQ bytes on disk (%d) differ from bytes queued (%d); reporting the file",
                whole,
                self._recording_bytes,
            )
        return whole

    async def _deferred_sidecar(self, sc16_path: Path, grace: float) -> None:
        """Write the detections sidecar after a grace delay (runs on the loop).

        Replay detections are never inserted into the DB (replay_mode
        suppresses all persistence), so a replay recording's sidecar is built
        by re-running burst detection on the recorded PSD grid instead of
        querying the DB.
        """
        from rfobserver.storage.detections_sidecar import (
            sidecar_path,
            write_sidecar,
            write_sidecar_from_grid,
        )

        try:
            await asyncio.sleep(grace)
            if not sc16_path.exists():
                # Evicted inside the grace window: a sidecar now would be an orphan.
                logger.debug("Capture %s is gone; skipping its detections sidecar", sc16_path.name)
                return
            if self._replay_mode:
                s = self._settings
                cfg = BurstDetectionConfig(
                    threshold_high_db=s.BURST_THRESHOLD_HIGH_DB,
                    threshold_low_ratio=s.BURST_THRESHOLD_LOW_RATIO,
                    noise_floor_percentile=s.BURST_NOISE_FLOOR_PERCENTILE,
                    grow_depth_db=s.BURST_GROW_DEPTH_DB,
                    merge_time_sec=s.BURST_MERGE_TIME_MS / 1000.0,
                    merge_freq_bins=s.BURST_MERGE_FREQ_BINS,
                )
                # detect_bursts on a full grid is multi-second CPU work; keep it
                # off the event loop so the live WS/heartbeat stay responsive.
                await asyncio.to_thread(write_sidecar_from_grid, sc16_path, cfg)
            elif self._db is not None:
                await write_sidecar(sc16_path, self._db)
            else:
                return
            if not sc16_path.exists():
                # Evicted while the sidecar was being built (the DB query or the
                # re-detection takes long enough for a storage tick to land):
                # the sidecar just written is an orphan.
                with contextlib.suppress(OSError):
                    sidecar_path(sc16_path).unlink()
                logger.debug(
                    "Capture %s was evicted during its sidecar write; removed the sidecar",
                    sc16_path.name,
                )
            else:
                # The sidecar is part of the capture's footprint.
                self._storage.track(sc16_path)
        except Exception:
            logger.exception("Detections sidecar write failed for %s", sc16_path.name)

    def _scheduled_capture_meta(self) -> dict[str, Any]:
        rx_config = getattr(self._receiver, "config", None)
        gain = getattr(rx_config, "gain_db", None)
        return {
            "gain_db": float(gain if gain is not None else self._settings.GAIN),
            "hostname": self._settings.HOSTNAME,
            "serial": getattr(self._receiver, "serial", None),
            # The high-sensitivity run in force as the capture starts (a
            # flagged schedule starts its own HS_LEAD_SEC before).
            "hs_run": self._hs_run_id(),
        }

    def _scheduled_finished(self, run: FinishedRun) -> None:
        """Writer thread: a scheduled capture's files are closed. Index it,
        count it, record it in iq_captures and report the run's outcome."""
        assert self._schedules is not None
        spec, info, path = run.spec, run.info, run.path
        status = "failed" if run.write_error is not None else str(info.get("status"))
        rate = spec.rate_hz
        first = info.get("first_sample_epoch")
        start_ts = float(first) if first is not None else spec.start_ms / 1000
        duration = run.total_samples / rate if rate > 0 else 0.0
        if run.total_samples > 0:
            self._storage.track(path)
            if self._collection is not None:
                try:
                    self._collection.add_recorded(
                        "scheduled", start_ts, start_ts + duration, run.total_samples * 4
                    )
                except Exception:
                    logger.exception("Collection statistics: could not count %s", path.name)
            if self._loop is not None and self._db is not None:
                start_dt = datetime.fromtimestamp(start_ts, tz=timezone.utc)
                self._loop.call_soon_threadsafe(
                    lambda: asyncio.ensure_future(
                        self._db.insert_iq_capture(
                            filename=path.name,
                            origin="scheduled",
                            start_time=start_dt,
                            stop_time=start_dt + timedelta(seconds=duration),
                            duration_sec=round(duration, 3),
                            sdr_center_freq_hz=float(spec.center_freq_hz),
                            sample_rate_hz=float(rate),
                            gain_db=info.get("gain_db"),
                            total_samples=run.total_samples,
                            trigger_initiated=False,
                            mean_power_db=None,
                            background_db=None,
                            priority=False,
                        )
                    )
                )
                grace = self._settings.DETECTIONS_SIDECAR_GRACE_SEC
                self._loop.call_soon_threadsafe(
                    lambda: asyncio.ensure_future(self._deferred_sidecar(path, grace))
                )
        logger.info(
            "Scheduled capture %s run %d: %s (%s, %d samples)",
            spec.schedule_id,
            spec.run,
            status,
            path.name,
            run.total_samples,
        )
        self._schedules.report_run(
            spec.schedule_id,
            spec.run,
            status,
            start_ms=spec.start_ms,
            filename=path.name if run.total_samples > 0 else None,
            reason=run.write_error or info.get("reason"),
            info={
                k: info.get(k)
                for k in (
                    "first_sample_time",
                    "start_error_ns",
                    "late_start_samples",
                    "lost_samples",
                    "writer_refused_samples",
                    "clock_source",
                    "clock_server",
                )
            }
            | {"samples": run.total_samples},
        )

    def _write_recording_metadata(self, filename: str, duration: float) -> None:
        """Write companion .json with capture metadata."""
        import json as _json

        s = self._settings
        # Read tuning from the receiver's achieved config (same source and
        # fallback the detection-insert path uses at _process_bursts), so the
        # capture's sample_rate/gain exactly match the sdr_center_freq/
        # sample_rate/gain stored on its detections. Hardware coerces requested
        # settings to achievable values, so reading raw settings here would make
        # the detections sidecar's exact-match filter silently return nothing.
        rx_config = getattr(self._receiver, "config", None)
        sample_rate_hz = float(getattr(rx_config, "bandwidth_hz", None) or s.BANDWIDTH)
        gain_db = float(getattr(rx_config, "gain_db", None) or s.GAIN)
        # Report the duration of the actual recorded signal, derived from the
        # sample count so it matches the .sc16/.psd length. The wall-clock
        # `duration` argument covers only the post-trigger span; the pre-trigger
        # pre-roll prepended at _begin_recording is real recorded signal and
        # belongs in the reported duration (and pushes start_time back to the
        # first pre-roll sample). Falls back to the wall clock if the rate is
        # unknown.
        total_samples = self._recording_bytes // 4
        signal_duration = (total_samples / sample_rate_hz) if sample_rate_hz > 0 else duration
        # Gaps: the .sc16 is contiguous (samples are never zero-filled), so the
        # .json describes where samples are missing.
        # - A gap is [file_sample_index, lost_samples]: lost_samples belong
        #   immediately before file_sample_index.
        # - Sources: UHD overflow gaps (also counted in overflow_events), and
        #   chunks dropped from the recording queue or RAM buffer (already in
        #   dropped_chunks, now also one gap of that chunk's length plus any
        #   overflow loss inside it).
        # - Gaps at index 0 (before the file starts) are not recorded.
        # - lost_samples is the sum over gaps, and
        #   time_span_sec = (total_samples + lost_samples) / sample_rate_hz.
        # - gaps holds at most _MAX_RECORDED_GAPS entries; beyond that
        #   gaps_truncated is true while lost_samples and overflow_events keep
        #   counting.
        # start_time and the DB span use the true time span (samples + lost),
        # the wall time the capture covers; duration_sec stays the file's
        # sample length.
        lost = self._recording_lost
        write_error = self._writer_error
        gaps = self._recording_gaps
        if write_error is not None:
            # The file ends early: gaps queued past its end describe nothing.
            gaps = [g for g in gaps if g[0] <= total_samples]
            if not self._recording_gaps_truncated:
                lost = sum(g[1] for g in gaps)
        time_span = (total_samples + lost) / sample_rate_hz if sample_rate_hz > 0 else duration
        if self._recording_wall_start is not None:
            start_dt = datetime.fromtimestamp(self._recording_wall_start, tz=timezone.utc)
        else:
            start_dt = datetime.fromtimestamp(time.time() - time_span, tz=timezone.utc)
        mean_power_db, background_db, priority = self._decide_priority(
            round(signal_duration, 3), start_dt.timestamp(), start_dt.timestamp() + time_span
        )
        meta = {
            "file": filename,
            "format": "sc16",
            "sample_rate_hz": sample_rate_hz,
            "center_freq_hz": self._recording_center_hz,
            "bandwidth_hz": sample_rate_hz,
            "gain_db": gain_db,
            "start_time": start_dt.isoformat(),
            "duration_sec": round(signal_duration, 3),
            "total_bytes": self._recording_bytes,
            "total_samples": total_samples,
            "dropped_chunks": self._recording_dropped,
            "overflow_events": self._recording_overflows,
            "lost_samples": lost,
            "gaps": gaps,
            "gaps_truncated": self._recording_gaps_truncated,
            "time_span_sec": round(time_span, 3),
            "pre_trigger_sec": s.TRIGGER_PRE_SEC,
            "trigger_initiated": self._trigger_initiated,
            "stopped_reason": self._stop_reason or "manual",
            "write_failed": write_error is not None,
            "ram_buffered": s.RECORDING_RAM_BUFFER,
            "hostname": s.HOSTNAME,
            "serial": self._receiver.serial,
            # Capture priority: mean power over the capture's chunks and the
            # background it was compared with (both dB, triggered captures
            # only), and why it is priority ("duration", "power", "event" for
            # one recorded within PRIORITY_SPAN_SEC of a priority capture), or
            # null. A capture promoted later by a priority neighbour gets its
            # .priority mark but keeps priority null here.
            "mean_power_db": None if mean_power_db is None else round(mean_power_db, 2),
            "background_power_db": None if background_db is None else round(background_db, 2),
            "priority": priority,
        }
        if write_error is not None:
            meta["write_error"] = write_error
        from rfobserver.storage.psd_grid import write_text_atomic

        json_path = self._recording_dir / filename.replace(".sc16", ".json")
        try:
            # Via a tmp file: on a full disk a direct write leaves a 0-byte .json.
            write_text_atomic(json_path, _json.dumps(meta, indent=2))
        except OSError as exc:
            # Report and carry on: the DB insert below still records the capture.
            self._report_write_error(f"{filename} metadata .json: {describe_write_error(exc)}")

        # Count the raw IQ recorded (live only): its signal seconds from the
        # capture's start, its .sc16 bytes.
        if self._collection is not None and not self._replay_mode:
            try:
                self._collection.add_recorded(
                    "auto" if self._trigger_initiated else "manual",
                    start_dt.timestamp(),
                    start_dt.timestamp() + signal_duration,
                    total_samples * 4,
                )
            except Exception:  # never lose the iq_captures row below for it
                logger.exception("Collection statistics: could not count %s", filename)

        # Record the capture's span in the DB so the Dashboard can highlight
        # where IQ is available and link straight to it. Uses the settings-
        # derived tuning (the same values avg_windows carry, which populate the
        # Dashboard's tuning selectors) so the highlight matches the tuning
        # filter. Scheduled on the loop because this runs on the recording-
        # control thread; skipped in replay mode like the rest of persistence.
        if not self._replay_mode and self._loop is not None and self._db is not None:
            origin = "auto" if self._trigger_initiated else "manual"
            stop_dt = start_dt + timedelta(seconds=time_span)
            self._loop.call_soon_threadsafe(
                lambda: asyncio.ensure_future(
                    self._db.insert_iq_capture(
                        filename=filename,
                        origin=origin,
                        start_time=start_dt,
                        stop_time=stop_dt,
                        duration_sec=round(signal_duration, 3),
                        sdr_center_freq_hz=float(self._recording_center_hz),
                        sample_rate_hz=float(s.BANDWIDTH),
                        gain_db=float(s.GAIN),
                        total_samples=total_samples,
                        trigger_initiated=self._trigger_initiated,
                        mean_power_db=mean_power_db,
                        background_db=background_db,
                        priority=priority is not None,
                    )
                )
            )

    def _count_live_chunk(self, n: int) -> None:
        """Count a chunk of ``n`` live samples as active time (not replay)."""
        if self._collection is not None and not self._replay_mode and n > 0:
            rate = float(self._settings.BANDWIDTH)
            if rate > 0:
                self._collection.add_active(n / rate, time.time())

    def _decide_priority(
        self, duration_sec: float, start_ts: float, stop_ts: float
    ) -> tuple[float | None, float | None, str | None]:
        """(mean power, background, priority reason) of the capture being
        finalized, also kept in _rec_priority for _apply_priority. Only
        triggered captures (auto/) take part; manual ones are never evicted."""
        s = self._settings
        if not self._trigger_initiated:
            self._rec_priority = (None, start_ts, stop_ts)
            return None, None, None
        mean_db = self._rec_power.db()
        background_db = self._background.median()
        reason = classify(
            duration_sec=duration_sec,
            mean_power_db=mean_db,
            background_db=background_db,
            min_sec=s.PRIORITY_MIN_SEC,
            excess_db=s.PRIORITY_EXCESS_DB,
        )
        if reason is not None:
            # Captures in the next PRIORITY_SPAN_SEC belong to the same event.
            # Only a capture that qualifies by itself extends the span, so a
            # steady stream of short captures cannot keep it open forever.
            self._priority_until = max(self._priority_until, stop_ts + s.PRIORITY_SPAN_SEC)
        elif start_ts <= self._priority_until:
            reason = "event"
        self._rec_priority = (reason, start_ts, stop_ts)
        return mean_db, background_db, reason

    def _apply_priority(self, sc16_path: Path) -> None:
        """Mark the finalized capture as priority if it is, and if it qualified
        by itself, the captures that ended within PRIORITY_SPAN_SEC before it.
        Runs after it is tracked, before the cap is enforced."""
        reason, start_ts, _ = self._rec_priority
        self._rec_priority = (None, 0.0, 0.0)
        if reason is None:
            return
        self._storage.mark_priority([sc16_path])
        span = self._settings.PRIORITY_SPAN_SEC
        if reason == "event" or span <= 0:
            return
        before = [p for p in self._storage.auto_captures_since(start_ts - span) if p != sc16_path]
        promoted = self._storage.mark_priority(before)
        if not promoted:
            return
        logger.info(
            "Priority capture %s: kept %d earlier captures with it", sc16_path.name, len(promoted)
        )
        if not self._replay_mode and self._loop is not None and self._db is not None:
            names = [p.name for p in promoted]
            self._loop.call_soon_threadsafe(
                lambda: asyncio.ensure_future(self._db.mark_iq_captures_priority(names))
            )

    def _file_writer_loop(
        self,
        q: queue.Queue[Any],
        gen: int,
        filepath: Path,
        grid_path: Path,
        progress: _WriterProgress | None = None,
    ) -> None:
        """Dedicated thread: drains one recording's queue ``q`` and writes it
        to disk.

        Owns both capture files -- the .sc16 IQ stream and the streamed .psd
        grid -- so no file open/write/close ever touches the receiver or
        dispatch threads. Queue items are ("iq", data) / ("grid", data);
        None stops the loop. Pinned to the last CPU core so PSD workers
        can't starve it.

        ``gen`` is the recording generation this writer serves. Once a newer
        recording has begun (finalize abandoned this writer), it no longer sets
        the shared _writer_error / _disk_floor_hit, and it exits when its own
        queue runs dry instead of waiting for a sentinel that may never come.
        """
        # Pin writer to dedicated core (last core) for guaranteed CPU time
        try:
            total_cores = os.cpu_count() or 6
            writer_core = total_cores - 1
            os.sched_setaffinity(0, {writer_core})
            logger.info("Writer thread pinned to core %d", writer_core)
        except OSError:
            logger.debug("Could not pin writer thread to core")

        def next_item() -> Any:
            while True:
                try:
                    return q.get(timeout=_WRITER_POLL_SEC)
                except queue.Empty:
                    if gen != self._writer_gen:
                        return None  # superseded and drained

        prog = progress if progress is not None else _WriterProgress()

        def timed(op: str, nbytes: int, fn: Any, *args: Any) -> None:
            prog.begin(op)
            try:
                fn(*args)
            finally:
                took = prog.end()
                if took >= _WRITER_SLOW_OP_SEC:
                    what = f"write of {nbytes} bytes" if op == "write" else "close (flush)"
                    logger.warning(
                        "Recording writer: %s blocked %.1f s (%s)", what, took, filepath.name
                    )

        rate = float(self._settings.BANDWIDTH) or 1.0
        check_every = max(1, int(rate * 4))  # about one second of IQ
        since_check = 0
        stopped = False
        clean = False
        try:
            # Closed explicitly (not a with) so the close, which flushes the
            # buffered tail and can block or fail (ENOSPC), is timed too.
            f = open(filepath, "wb", buffering=8 * 1024 * 1024)  # noqa: SIM115 (timed close)
            try:
                gf = open(grid_path, "wb")  # noqa: SIM115 (timed close)
                try:
                    while True:
                        item = next_item()
                        if item is None:
                            stopped = True
                            break
                        kind, data = item
                        nbytes = memoryview(data).nbytes
                        if kind == "iq":
                            timed("write", nbytes, f.write, data)
                            since_check += nbytes
                            if since_check >= check_every:
                                since_check = 0
                                self._check_disk_floor(gen)
                        else:
                            timed("write", nbytes, gf.write, data)
                        # No flush: let the OS buffer writes for throughput.
                finally:
                    timed("close", 0, gf.close)
            finally:
                timed("close", 0, f.close)
            clean = True
        except Exception as exc:
            error = describe_write_error(exc)
            with self._writer_gen_lock:
                current = gen == self._writer_gen
                if current:
                    self._writer_error = error
            logger.error(
                "Recording write failed (%s); %s",
                error,
                "ending the recording" if current else "an abandoned writer, ignored",
                # An OS error is fully described; anything else is a bug.
                exc_info=not isinstance(exc, OSError),
            )
            if not stopped:
                # Keep consuming so finalize's stop sentinel is never blocked
                # and the receiver thread never sees a full queue.
                while next_item() is not None:
                    pass
        finally:
            self._note_abandoned_writer_exit(gen, clean)

    def _note_abandoned_writer_exit(self, gen: int, clean: bool = False) -> None:
        """Writer thread, at exit: if finalize abandoned this writer, say how
        much it left on disk and bring the capture's metadata up to it (it was
        written at finalize, from the file as it was then)."""
        with self._writer_gen_lock:
            rec = self._abandoned_paths.pop(gen, None)
        if rec is None:
            return
        path = rec.path
        try:
            size: int | str = path.stat().st_size
        except OSError:
            size = "unknown"
        logger.warning(
            "Abandoned recording writer for %s exited %.1f s after finalize; %s bytes on disk%s",
            path.name,
            time.monotonic() - rec.at,
            size,
            "" if clean else " (it failed; the capture stays marked failed)",
        )
        if isinstance(size, int):
            try:
                self._finish_late_capture(rec, size, clean)
            except Exception:
                logger.exception("Could not update the metadata of %s", path.name)

    # -- Dispatch thread --

    def _dispatch_loop(self) -> None:
        """Pull chunks, submit to worker pool, collect results in order."""
        s = self._settings
        grid_config = self._make_grid_config()
        my_gen = self._config_generation

        capture_num = 0
        # Pin PSD workers to cores 0..N-2, reserving the last core for the
        # file writer thread during recording.
        total_cores = os.cpu_count() or 6
        worker_cores = set(range(total_cores - 1))  # exclude last core

        def _pin_worker() -> None:
            with contextlib.suppress(OSError):
                os.sched_setaffinity(0, worker_cores)

        executor = ThreadPoolExecutor(
            max_workers=self._num_proc_workers,
            thread_name_prefix="psd",
            initializer=_pin_worker,
        )

        max_inflight = self._num_proc_workers * 2
        pending_futures: list[Future[_ChunkResult]] = []

        try:
            while self._running:
                # Check for reconfiguration — rebuild PSD grid config
                if self._config_generation != my_gen:
                    my_gen = self._config_generation
                    grid_config = self._make_grid_config()
                    logger.info("Dispatch loop reconfigured (bins=%d)", s.NUM_FFT_BINS)

                # Drain completed futures before accepting more work
                while pending_futures and pending_futures[0].done():
                    f = pending_futures.pop(0)
                    try:
                        self._handle_chunk_result(f.result())
                    except Exception:
                        logger.exception("Processing worker failed")

                try:
                    item = self._chunk_queue.get(
                        timeout=_RESULT_POLL_SEC if pending_futures else 0.5
                    )
                except queue.Empty:
                    continue
                if item is _STOP:
                    break

                # Each chunk carries the frequency it was received at: a chunk
                # queued before a reconfigure keeps its own label.
                sc16_buf, recv_time, chunk_start, capture_time, center_freq = item
                capture_num += 1

                # Too many in flight: wait for the oldest. Chunks queue up
                # meanwhile, and the receiver thread drops them once it is full.
                if len(pending_futures) >= max_inflight:
                    f = pending_futures.pop(0)
                    try:
                        self._handle_chunk_result(f.result())
                    except Exception:
                        logger.exception("Processing worker failed")

                future = executor.submit(
                    self._process_one_chunk,
                    sc16_buf,
                    recv_time,
                    chunk_start,
                    capture_num,
                    center_freq,
                    grid_config,
                    capture_time,
                )
                pending_futures.append(future)

        except Exception:
            logger.exception("Dispatch loop crashed")
        finally:
            for f in pending_futures:
                try:
                    self._handle_chunk_result(f.result(timeout=5.0))
                except Exception:
                    logger.exception("Processing worker failed during shutdown")
            executor.shutdown(wait=True, cancel_futures=True)
            _signal_stop(self._burst_queue)

    def _make_grid_config(self) -> PSDGridConfig:
        """Build a PSDGridConfig from current settings."""
        s = self._settings
        return PSDGridConfig(
            num_bins=s.NUM_FFT_BINS,
            time_resolution_ms=s.PSD_TIME_RESOLUTION_MS,
            num_workers=self._fft_workers,
            backend=s.PSD_BACKEND,
        )

    def _process_one_chunk(
        self,
        sc16_buf: np.ndarray[Any, np.dtype[Any]],
        recv_time: float,
        chunk_start: int,
        capture_num: int,
        center_freq: int,
        grid_config: PSDGridConfig,
        capture_time: float | None = None,
    ) -> _ChunkResult:
        """Pure processing function run on a worker thread."""
        t0 = time.monotonic()
        # With the GPU PSD backend, convert straight into mapped pinned memory
        # so the GPU reads the chunk in place instead of copying it. The buffer
        # is reused after the with block, so complex_chunk must not escape it.
        pinned: contextlib.AbstractContextManager[np.ndarray[Any, np.dtype[Any]] | None] = (
            psd_cuda.pinned_complex64(len(sc16_buf))
            if grid_config.backend == "cuda"
            else contextlib.nullcontext(None)
        )
        with pinned as out:
            complex_chunk = convert_sc16_to_complex(sc16_buf, out=out)
            t_convert = time.monotonic()

            psd_grid = compute_psd_grid(complex_chunk, self._settings.BANDWIDTH, config=grid_config)
            t_psd = time.monotonic()

            iq_moments = moments_from_iq(complex_chunk)
            iq_stats = finalize_moments(iq_moments)
            t_stats = time.monotonic()

        summary_psd = compute_summary_psd(psd_grid, center_freq, self._settings.BANDWIDTH)

        process_ms = (time.monotonic() - t0) * 1000.0

        if capture_num % 50 == 0:
            logger.info(
                "WORKER chunk#%d: convert=%.1fms psd=%.1fms stats=%.1fms total=%.1fms",
                capture_num,
                (t_convert - t0) * 1000,
                (t_psd - t_convert) * 1000,
                (t_stats - t_psd) * 1000,
                process_ms,
            )

        return _ChunkResult(
            psd_grid=psd_grid,
            iq_stats=iq_stats,
            summary_psd=summary_psd,
            center_freq_hz=center_freq,
            capture_num=capture_num,
            recv_time=recv_time,
            chunk_start=chunk_start,
            process_ms=process_ms,
            sc16_buf=sc16_buf,
            iq_moments=iq_moments,
            capture_time=capture_time,
        )

    def _handle_chunk_result(self, cr: _ChunkResult) -> None:
        """Called from dispatch thread after a worker finishes."""
        with contextlib.suppress(queue.Full):
            self._buf_pool.put_nowait(cr.sc16_buf)

        # Live: drop the grid rather than stall dispatch when the burst thread
        # is behind. Lossless (offline replay): wait for room, like the chunk
        # queue, so every grid reaches the detector.
        item = (cr.psd_grid, cr.center_freq_hz, cr.capture_num, cr.chunk_start, cr.capture_time)
        if self._drop_on_overflow:
            with contextlib.suppress(queue.Full):
                self._burst_queue.put_nowait(item)
                self._burst_grids_in += 1
        else:
            while self._running:
                try:
                    self._burst_queue.put(item, timeout=0.1)
                    self._burst_grids_in += 1
                    break
                except queue.Full:
                    continue

        if self._sched_engine is not None:
            try:
                self._sched_engine.on_grid(
                    cr.psd_grid, cr.chunk_start, self._slice_samples, self._settings.CAL_OFFSET_DB
                )
            except Exception:
                logger.exception("Scheduled captures: PSD rows failed")

        # Persist PSD grids during recording. Disk mode hands rows to the
        # writer thread via the tagged queue (bounded RAM) — writing them
        # synchronously here would back-pressure the dispatch loop into
        # dropping PSD chunks (black waterfall rows) whenever the disk is
        # saturated by the IQ stream. RAM mode keeps them in the list, which
        # is bounded by the RAM-derived _effective_max_sec auto-stop.
        if self._grid_accepting and self._recording_start_sample is not None:
            # Place rows by the samples they describe, not by when they arrived.
            # While still recording there is no end bound yet, so use a sentinel
            # past this chunk's last row and trim only at the head.
            end = self._recording_end_sample
            if end is None:
                end = cr.chunk_start + int(cr.psd_grid.grid.shape[0]) * self._slice_samples
            grid, first_sample = trim_grid_rows(
                cr.psd_grid.grid,
                cr.chunk_start,
                self._slice_samples,
                self._recording_start_sample,
                end,
            )
            self._recording_freq_axis = cr.psd_grid.freq_axis
            if len(cr.psd_grid.time_axis) > 1:
                self._recording_time_res = float(
                    cr.psd_grid.time_axis[1] - cr.psd_grid.time_axis[0]
                )
            if grid.size:
                stored = True
                if self._grid_raw_path is not None:
                    data = np.ascontiguousarray(grid, dtype=np.float32).tobytes()
                    try:
                        self._recording_queue.put_nowait(("grid", data))
                        self._grid_rows += grid.shape[0]
                    except queue.Full:
                        # Companion data — drop rather than stall the dispatch loop.
                        self._grid_dropped += grid.shape[0]
                        stored = False
                else:
                    self._recording_grids.append(grid.copy())
                # Advance the fill trackers only once the rows are actually
                # stored. _await_tail_grids watches _grid_last_sample, so
                # advancing it before the put would let finalize declare the
                # tail complete for rows that were never queued.
                if stored:
                    if self._grid_first_sample is None:
                        self._grid_first_sample = first_sample
                    self._grid_last_sample = first_sample + int(grid.shape[0]) * self._slice_samples
                    self._grid_min = min(self._grid_min, float(grid.min()))
                    self._grid_max = max(self._grid_max, float(grid.max()))
        else:
            # Not recording: keep a rolling window of recent grids tagged with
            # their stream position, so a recording that fires can take the rows
            # that actually cover its pre-roll IQ.
            pre_time_res = 0.0
            if len(cr.psd_grid.time_axis) > 1:
                pre_time_res = float(cr.psd_grid.time_axis[1] - cr.psd_grid.time_axis[0])
            self._grid_prebuf.write(
                cr.psd_grid.grid,
                cr.psd_grid.freq_axis,
                pre_time_res,
                cr.chunk_start,
                self._slice_samples,
            )

        self._capture_count = cr.capture_num
        latency_ms = (time.monotonic() - cr.recv_time) * 1000.0

        if cr.capture_num % 50 == 0:
            logger.info(
                "PROC chunk#%d: process=%.1fms latency=%.1fms (IQ=%.1fms)",
                cr.capture_num,
                cr.process_ms,
                latency_ms,
                self._chunk_duration * 1000,
            )
            self._maybe_log_isolation()

        result = _StreamResult(
            summary_psd=cr.summary_psd,
            iq_stats=cr.iq_stats,
            bursts=[],
            psd_grid=cr.psd_grid,
            center_freq_hz=cr.center_freq_hz,
            capture_num=cr.capture_num,
            process_ms=cr.process_ms,
            latency_ms=latency_ms,
            iq_moments=cr.iq_moments,
            capture_time=cr.capture_time,
            chunk_start=cr.chunk_start,
        )

        if self._loop is not None:
            self._result_handoff.submit(self._loop, result)

    # -- Burst detection thread --

    def _burst_detection_loop(self) -> None:
        """Dedicated thread for rolling burst detection."""
        s = self._settings
        burst_config = self._make_burst_config()
        rolling_detector: RollingBurstDetector | None = None
        my_gen = self._config_generation

        try:
            while self._running:
                # Reconfigure: rebuild burst config, reset detector
                if self._config_generation != my_gen:
                    my_gen = self._config_generation
                    burst_config = self._make_burst_config()
                    rolling_detector = None  # re-init on next grid
                    logger.info("Burst detection loop reconfigured")

                try:
                    item = self._burst_queue.get(timeout=2.0)
                except queue.Empty:
                    continue
                if item is _STOP:
                    break

                psd_grid, freq_hz, capture_num, chunk_start, *rest = item
                capture_time = rest[0] if rest else None
                if capture_time is not None and chunk_start is not None:
                    self._chunk_times.add(int(chunk_start), float(capture_time))

                # Skip grids whose bin count doesn't match current config
                # (stale grids from before a reconfiguration)
                done_end = int(chunk_start) + int(psd_grid.grid.shape[0]) * self._slice_samples
                if psd_grid.grid.shape[1] != s.NUM_FFT_BINS:
                    self._publish_burst_done(my_gen, done_end)
                    self._burst_grids_done += 1
                    continue

                # Detection off: mark the grid done (the lossless lead wait
                # counts on it) and start a fresh window when it comes back on.
                if not s.BURST_DETECTION_ENABLED:
                    rolling_detector = None
                    self._active_bursts = []
                    self._publish_burst_done(my_gen, done_end)
                    self._burst_grids_done += 1
                    continue

                # A grid on another frequency axis (a bandwidth change: grids
                # from before it are still queued, with the same bin count)
                # starts a fresh window on its own axis.
                if rolling_detector is not None and not np.array_equal(
                    rolling_detector._freq_axis, psd_grid.freq_axis
                ):
                    logger.info("Burst detection: frequency axis changed; new window")
                    rolling_detector = None

                # A grid from another centre (a retune) starts a fresh window
                # labelled with the grid's own frequency.
                if rolling_detector is not None and float(freq_hz) != float(
                    rolling_detector._center_freq_hz
                ):
                    logger.info("Burst detection: centre changed; new window")
                    rolling_detector = None

                if rolling_detector is None:
                    if len(psd_grid.time_axis) > 1:
                        time_res_s = psd_grid.time_axis[1] - psd_grid.time_axis[0]
                    else:
                        time_res_s = s.PSD_TIME_RESOLUTION_MS / 1000.0
                    rolling_detector = RollingBurstDetector(
                        window_rows=s.BURST_WINDOW_ROWS,
                        eval_interval_rows=s.BURST_EVAL_INTERVAL_ROWS,
                        num_bins=s.NUM_FFT_BINS,
                        burst_config=burst_config,
                        center_freq_hz=float(freq_hz),
                        freq_axis=psd_grid.freq_axis,
                        time_resolution_s=time_res_s,
                    )

                # Snapshot the rolling-window per-bin noise floor only on
                # evaluation boundaries. detect_bursts already computes the
                # array; we just read it from _last_detection. Recomputing on
                # every chunk wedged the burst-detection thread (see fix in
                # this commit), so we piggy-back on the detector's existing
                # work and only refresh when it actually evaluates.
                hs_config = self._hs_burst_config(burst_config)
                if hs_config is not burst_config:
                    burst_config = hs_config
                    rolling_detector.set_config(burst_config)
                prev_rows_since_eval = rolling_detector._rows_since_eval
                completed_bursts = rolling_detector.feed(
                    psd_grid, chunk_start=chunk_start, slice_samples=self._slice_samples
                )
                # The run in force when these bursts were made (None: routine).
                hs_run_id = self._hs_run_id()
                if completed_bursts:
                    self._stamp_capture_times(completed_bursts)
                    _set_peak_snr(rolling_detector, psd_grid, completed_bursts)
                if rolling_detector._rows_since_eval < prev_rows_since_eval:
                    last_det = rolling_detector._last_detection
                    if last_det is not None and last_det.noise_floor_per_bin is not None:
                        self._noise_floor_per_bin = last_det.noise_floor_per_bin.tolist()
                    if completed_bursts and self._attrib_worker is not None:
                        self._note_capture_times(completed_bursts)

                stage = self._isolation if self._isolation_on else None
                if completed_bursts and stage is not None:
                    self._submit_isolation(rolling_detector, psd_grid, completed_bursts)
                    # Lossless: the stage's backlog counts toward the lead, so
                    # done_end advances only once it has read these bursts.
                    if not self._drop_on_overflow:
                        while self._running and not stage.wait_idle(0.5):
                            pass
                self._publish_burst_done(my_gen, done_end)

                if completed_bursts and self._loop is not None:
                    self._burst_handoff.submit(
                        self._loop, (completed_bursts, int(freq_hz), hs_run_id)
                    )

                # Build active burst overlay data for WebSocket.
                # Each burst carries absolute frequency bounds plus real
                # start/stop UTC timestamps (epoch ms). The frontend
                # correlates these with per-spectrum-line timestamps to
                # place rectangles — no pixel math here.
                #
                # BurstFingerprint stores timestamps as
                # ``capture_time + offset_within_window`` (legacy encoding),
                # so the real wall-clock time is ``stored - window_dur``.
                detection = rolling_detector.last_detection
                if detection and detection.bursts:
                    time_res = rolling_detector._time_resolution_s
                    window_dur = rolling_detector._rows_filled * time_res
                    active: list[dict[str, object]] = []
                    rate = float(s.BANDWIDTH)
                    for b in detection.bursts:
                        start_ms = (
                            b.start_time - timedelta(seconds=window_dur)
                        ).timestamp() * 1000.0
                        stop_ms = (b.stop_time - timedelta(seconds=window_dur)).timestamp() * 1000.0
                        entry: dict[str, object] = {
                            "id": b.burst_id,
                            "center_freq_hz": b.center_freq_hz,
                            "bandwidth_hz": b.bandwidth_hz,
                            "freq_low_hz": b.center_freq_hz - b.bandwidth_hz / 2,
                            "freq_high_hz": b.center_freq_hz + b.bandwidth_hz / 2,
                            "peak_power_db": round(b.peak_power_db, 1),
                            "duration_ms": round(b.duration_ms, 2),
                            "start_time_ms": start_ms,
                            "stop_time_ms": stop_ms,
                        }
                        span = rolling_detector.window_samples(b)
                        if span is not None:
                            t0 = self._chunk_times.time_ms(span[0], rate)
                            t1 = self._chunk_times.time_ms(span[1], rate, end=True)
                            if t0 is not None and t1 is not None:
                                entry["capture_start_ms"] = t0
                                entry["capture_stop_ms"] = t1
                        active.append(entry)
                    self._active_bursts = active
                else:
                    self._active_bursts = []

                self._burst_grids_done += 1

        except Exception:
            logger.exception("Burst detection loop crashed")

    def _submit_isolation(
        self,
        rolling_detector: RollingBurstDetector,
        psd_grid: PSDGridResult,
        completed_bursts: list[BurstFingerprint],
    ) -> None:
        """Hand a detector evaluation's completed bursts to the isolation
        stage. Never blocks: a full stage queue drops the batch."""
        from rfobserver.pipeline.isolation import BurstCandidate, IsolationBatch, RingSource

        assert self._isolation is not None
        if any(b.peak_snr_db is None for b in completed_bursts):
            _set_peak_snr(rolling_detector, psd_grid, completed_bursts)
        center = float(rolling_detector._center_freq_hz)
        self._isolation.submit(
            IsolationBatch(
                [BurstCandidate(b, float(b.peak_snr_db or 0.0)) for b in completed_bursts],
                center,
                float(self._settings.BANDWIDTH),
                RingSource(self._pre_trigger_buf),
            )
        )

    def _make_burst_config(self) -> BurstDetectionConfig:
        """Build a BurstDetectionConfig from current settings."""
        s = self._settings
        return BurstDetectionConfig(
            threshold_high_db=s.BURST_THRESHOLD_HIGH_DB,
            threshold_low_ratio=s.BURST_THRESHOLD_LOW_RATIO,
            merge_freq_bins=s.BURST_MERGE_FREQ_BINS,
            merge_time_sec=s.BURST_MERGE_TIME_MS / 1000.0,
            noise_floor_percentile=s.BURST_NOISE_FLOOR_PERCENTILE,
            grow_depth_db=s.BURST_GROW_DEPTH_DB,
        )

    # -- Async result consumer (event loop) --

    async def _result_consumer_loop(self) -> None:
        """Broadcast results to WebSocket, store bursts, submit to ZMS.

        The UI has two modes controlled by a High Res toggle:
        - **Normal** (high_res off): accumulate PSD over DURATION_SEC,
          broadcast one averaged update — same cadence as the old batch mode.
        - **High Res** (high_res on): broadcast each chunk's PSD immediately
          for maximum time resolution (~25 updates/sec).

        ZMS always receives DURATION_SEC-averaged data regardless of toggle.
        """
        # Accumulation for normal-mode UI and ZMS
        import numpy as _np

        accum_powers: list[list[float]] = []
        accum_moments: IQMoments | None = None
        # A gap of a few chunks with no result means a stall or a restart, not
        # the next window's data (see _AvgWindowClock).
        window_clock = _AvgWindowClock(max(0.2, 4.0 * self._chunk_duration))
        last_result: _StreamResult | None = None
        # Capture time of the window's first chunk (see _broadcast_averaged).
        first_capture: float | None = None

        def capture_span(last: _StreamResult) -> tuple[float, float] | None:
            if first_capture is None or last.capture_time is None:
                return None
            return first_capture, last.capture_time + self._chunk_duration

        async def flush_pending() -> None:
            """Emit the pending partial window, ending at its last result."""
            nonlocal accum_moments, last_result
            if not accum_powers or last_result is None:
                window_clock.reset()
                return
            avg = _np.mean(accum_powers, axis=0).tolist()
            # accum_moments is folded right after each accum_powers.append,
            # so it is non-None whenever accum_powers is non-empty.
            assert accum_moments is not None
            interval_stats = finalize_moments(accum_moments)
            win_start, win_dur = window_clock.close(at_last_result=True)
            await self._broadcast_averaged(
                avg, last_result, len(accum_powers), win_start, capture_span(last_result)
            )
            await self._publish_processed(
                avg, last_result, interval_stats, start_time=win_start, duration_sec=win_dur
            )
            accum_powers.clear()
            accum_moments = None
            last_result = None

        while self._running:
            wait_start = time.monotonic()
            try:
                result = await asyncio.wait_for(self._result_queue.get(), timeout=0.5)
                waited = time.monotonic() - wait_start
            except (TimeoutError, asyncio.TimeoutError):  # noqa: UP041
                await self._drain_burst_results()
                # The queue went idle: flush any pending window (it ends at its
                # last result), or with nothing pending drop the window a close
                # opened, so the next one starts when results resume.
                await flush_pending()
                if self._receiver_error is not None:
                    # The supervisor restarts the pipeline with a new receiver.
                    raise RuntimeError("reading the radio failed") from self._receiver_error
                continue

            await self._drain_burst_results()

            if result is _STOP:
                break

            if self._beacon is not None:
                self._beacon.mark()

            # --- Accumulate for normal-mode UI + downstream publishing ---
            # On reconfigure, NUM_FFT_BINS may change. In-flight results from
            # the prior config can interleave with new-config results in
            # _result_queue (worker pool finishes futures out of order), so
            # detect shape changes per-row, not just on a generation flip,
            # otherwise np.mean below raises on mismatched-shape rows.
            new_powers = result.summary_psd.powers
            if accum_powers and len(accum_powers[0]) != len(new_powers):
                accum_powers.clear()
                accum_moments = None
                window_clock.reset()
                last_result = None
            elif last_result is not None and last_result.center_freq_hz != result.center_freq_hz:
                # A retune (sweep dwell or reconfigure) ends the window: flush
                # what the old tuning accumulated rather than mixing tunings.
                # Flushed, not dropped: a sweep dwell can be shorter than
                # DURATION_SEC, so dropping would lose every window.
                await flush_pending()
            window_clock.mark_result(waited)
            if last_result is not None and last_result.center_freq_hz != result.center_freq_hz:
                self.high_sensitivity.end_now("retune")
            self.high_sensitivity.current()  # expires a run that is due
            self._hs_schedule_tick(time.time())
            if self._tone_detector is not None:
                self._tone_detector.on_result(
                    result, self._slice_samples / self._settings.BANDWIDTH
                )
            if self._cell_detector is not None:
                try:
                    self._cell_detector.on_result(
                        result, self._slice_samples / self._settings.BANDWIDTH
                    )
                except Exception:
                    logger.exception("Cellular UE detector failed on a chunk; switched off")
                    self._cell_detector = None
                    self._cell_off_reason = "failed on a chunk (see the log)"
            if not accum_powers:
                first_capture = result.capture_time
            accum_powers.append(new_powers)
            accum_moments = (
                result.iq_moments if accum_moments is None else accum_moments.add(result.iq_moments)
            )
            last_result = result

            if window_clock.elapsed() >= self._settings.DURATION_SEC:
                avg = _np.mean(accum_powers, axis=0).tolist()
                # accum_moments is folded right after each accum_powers.append,
                # so it is non-None whenever accum_powers is non-empty.
                assert accum_moments is not None
                interval_stats = finalize_moments(accum_moments)
                # Close before the per-window work below: results that arrive
                # during it belong to the next window, which starts now. That
                # work only queues: the DB writes go to _OrderedDbWriter, ZMS
                # to a task, and the broadcast is a put_nowait per
                # client, so a slow insert no longer delays the next window.
                win_start, win_dur = window_clock.close()

                if self._settings.TONE_CHECK_ENABLED:
                    await self._run_tone_check(avg, result, win_start)

                # Averaged UI broadcast, always: each client gets the frames
                # of the mode it asked for (LiveBroadcast routes by "mode"),
                # so one client in High Res no longer switches every other
                # client to it. One or two frames a second, so cheap.
                if self._broadcast is not None:
                    await self._broadcast_averaged(
                        avg, result, len(accum_powers), win_start, capture_span(result)
                    )

                # ZMS always gets DURATION_SEC-averaged data
                await self._publish_processed(
                    avg, result, interval_stats, start_time=win_start, duration_sec=win_dur
                )

                accum_powers.clear()
                accum_moments = None
                last_result = None

            # --- High-res UI broadcast (every chunk) ---
            if self._broadcast is not None and self._broadcast.has_high_res_subscribers():
                noise_floor_db = float(np.percentile(result.summary_psd.powers, 10))
                # Per-bin chunk max — peak across the high-resolution PSD rows
                # in this chunk. This is what the detector actually compared
                # against; the UI plots it as a "max-hold" trace so transient
                # bursts that get smoothed out of the time-averaged summary
                # are still visible against the per-bin threshold curve.
                max_powers = result.psd_grid.grid.max(axis=0).astype(float).tolist()
                await self._broadcast.publish(
                    {
                        "type": "psd",
                        "mode": "high_res",
                        "center_freq_hz": result.center_freq_hz,
                        "bandwidth_hz": self._settings.BANDWIDTH,
                        "powers": result.summary_psd.powers,
                        "max_powers": max_powers,
                        "frequencies": result.summary_psd.frequencies,
                        "num_bins": result.summary_psd.num_bins,
                        "avg_power_db": result.iq_stats.average,
                        "max_power_db": result.iq_stats.max,
                        "kurtosis": result.iq_stats.kurtosis,
                        "burst_count": len(self._active_bursts),
                        "bursts": self._active_bursts,
                        "attributions": list(self._labels),
                        "capture_num": result.capture_num,
                        "process_ms": result.process_ms,
                        "excess_ms": result.latency_ms,
                        "trigger_threshold_db": self._settings.TRIGGER_THRESHOLD_DB,
                        "burst_threshold_high_db": self._settings.BURST_THRESHOLD_HIGH_DB,
                        "burst_threshold_low_ratio": self._settings.BURST_THRESHOLD_LOW_RATIO,
                        "noise_floor_db": noise_floor_db,
                        "noise_floor_per_bin": self._noise_floor_per_bin,
                        "cal_offset_db": self._settings.CAL_OFFSET_DB,
                        "scale_min_db": self._settings.PSD_SCALE_MIN_DB,
                        "scale_max_db": self._settings.PSD_SCALE_MAX_DB,
                        # Publish time: the time base this page's burst
                        # rectangles (and the stored detections) share.
                        "chunk_time_ms": datetime.now(timezone.utc).timestamp() * 1000.0,
                        # When the chunk's first sample was captured (host
                        # clock), so the fleet can line sensors up in time.
                        "capture_time_ms": None
                        if result.capture_time is None
                        else result.capture_time * 1000.0,
                        "dur_ms": self._chunk_duration * 1000.0,
                    }
                )

    async def _broadcast_averaged(
        self,
        avg_powers: list[float],
        result: _StreamResult,
        chunk_count: int,
        window_start: datetime,
        capture_span: tuple[float, float] | None = None,
    ) -> None:
        """Broadcast a DURATION_SEC-averaged PSD to the UI, stamped with the
        window's start (``chunk_time_ms``), the same time its stored row has.

        ``capture_span`` is (first sample, last sample) of the averaged chunks
        on the host clock, sent as ``capture_time_ms`` and ``dur_ms``: the
        stored start is when the first result arrived, a processing delay
        later, so pages that line sensors up in time use the capture span.

        Burst rectangles are intentionally omitted from the averaged broadcast:
        bursts are detected at PSD-grid resolution (~0.5 ms rows) but each
        averaged-mode waterfall row covers DURATION_SEC, so any rectangle
        timing would be off by 25-1000x. The high-res broadcast (sent only
        when a subscriber opts in) carries them.
        """
        if self._broadcast is None:
            return
        noise_floor_db = float(np.percentile(avg_powers, 10)) if avg_powers else -200.0
        max_powers = result.psd_grid.grid.max(axis=0).astype(float).tolist()
        await self._broadcast.publish(
            {
                "type": "psd",
                "mode": "averaged",
                "center_freq_hz": result.center_freq_hz,
                "bandwidth_hz": self._settings.BANDWIDTH,
                "powers": avg_powers,
                "max_powers": max_powers,
                "frequencies": result.summary_psd.frequencies,
                "num_bins": result.summary_psd.num_bins,
                "avg_power_db": result.iq_stats.average,
                "max_power_db": result.iq_stats.max,
                "kurtosis": result.iq_stats.kurtosis,
                "burst_count": len(self._active_bursts),
                "bursts": [],
                "attributions": list(self._labels),
                "capture_num": result.capture_num,
                "process_ms": result.process_ms,
                "excess_ms": result.latency_ms,
                "chunks_averaged": chunk_count,
                "trigger_threshold_db": self._settings.TRIGGER_THRESHOLD_DB,
                "burst_threshold_high_db": self._settings.BURST_THRESHOLD_HIGH_DB,
                "burst_threshold_low_ratio": self._settings.BURST_THRESHOLD_LOW_RATIO,
                "noise_floor_db": noise_floor_db,
                "noise_floor_per_bin": self._noise_floor_per_bin,
                "cal_offset_db": self._settings.CAL_OFFSET_DB,
                "scale_min_db": self._settings.PSD_SCALE_MIN_DB,
                "scale_max_db": self._settings.PSD_SCALE_MAX_DB,
                "chunk_time_ms": window_start.timestamp() * 1000.0,
                "capture_time_ms": None if capture_span is None else capture_span[0] * 1000.0,
                "dur_ms": None
                if capture_span is None
                else (capture_span[1] - capture_span[0]) * 1000.0,
            }
        )

    def _build_envelope(
        self,
        avg_powers: list[float],
        result: _StreamResult,
        iq_stats: IQStatistics,
        start_time: datetime | None = None,
    ) -> ProcessedDataEnvelope:
        """Construct a ProcessedDataEnvelope from a DURATION_SEC-averaged result.

        Streaming mode has no on-disk source file (audio/PSD only), so
        ``source_path`` is left empty rather than pointing at a fake path.
        Downstream consumers that key off ``source_path`` should treat
        empty as "sensor-processed; no IQ file available".

        The timestamp is the window's start (``start_time``), so the
        observation and the bursts annotated on it share one timeline.
        """
        from pathlib import Path

        from rfobserver.models import MetadataRecord, ProcessedDataEnvelope, PSDData

        s = self._settings
        averaged_psd = PSDData(
            powers=avg_powers,
            frequencies=result.summary_psd.frequencies,
            center_freq=result.summary_psd.center_freq,
            sample_rate=result.summary_psd.sample_rate,
            num_bins=result.summary_psd.num_bins,
        )
        meta = MetadataRecord(
            hostname=s.HOSTNAME,
            organization=s.ORGANIZATION,
            serial=self._receiver.serial,
            frequency=result.center_freq_hz,
            timestamp=start_time or datetime.now(timezone.utc),
            source_path=Path(""),
            gain=s.GAIN,
            sampling_rate=s.BANDWIDTH,
            length=s.DURATION_SEC,
            interval=s.INTERVAL_SEC,
            bit_depth=16,
        )
        return ProcessedDataEnvelope(
            metadata=meta,
            statistics=iq_stats,
            psd_data=averaged_psd,
        )

    async def _run_tone_check(
        self, avg_powers: list[float], result: _StreamResult, window_start: datetime
    ) -> None:
        """Evaluate the tone check on the averaged PSD and log it; its row,
        stamped with the averaged window's start, is queued on the background
        DB writer."""
        if self._replay_mode:
            return
        from rfobserver.processing.tone_check import evaluate_tone_check

        tc = evaluate_tone_check(
            avg_powers,
            result.summary_psd.frequencies,
            tone_freq_hz=self._settings.TONE_CHECK_FREQ_HZ,
            threshold_db=self._settings.TONE_CHECK_THRESHOLD_DB,
        )
        row = dict(
            timestamp=window_start,
            tone_freq_hz=tc["tone_freq_hz"],
            sdr_center_freq_hz=result.center_freq_hz,
            in_band=tc["in_band"],
            tone_power_db=tc["tone_power_db"],
            noise_floor_db=tc["noise_floor_db"],
            snr_db=tc["snr_db"],
            detected=tc["detected"],
        )

        async def insert() -> None:
            try:
                await self._db.insert_tone_check(**row)
            except Exception:
                logger.exception("tone-check insert failed")

        # The evaluation above is cheap (one pass over the bins); only the
        # insert goes to the background writer.
        self._db_writer.submit(insert, window_start=window_start)
        state = "DETECTED" if tc["detected"] else ("out-of-band" if not tc["in_band"] else "absent")
        snr = tc["snr_db"]
        logger.info(
            "TONE CHECK %.4f MHz: %s (snr=%s dB, floor=%s dB)",
            tc["tone_freq_hz"] / 1e6,
            state,
            f"{snr:.1f}" if snr is not None else "n/a",
            f"{tc['noise_floor_db']:.1f}" if tc["noise_floor_db"] is not None else "n/a",
        )

    async def _persist_avg_window(
        self,
        avg_powers: list[float],
        result: _StreamResult,
        iq_stats: IQStatistics,
        *,
        start_time: datetime,
        duration_sec: float,
        interference: bool | None = None,
    ) -> None:
        """Store the averaged window locally. Runs for every live window,
        independent of whether ZMS is attached. ``interference`` is the
        ZMS_INTERFERENCE_THRESHOLD_DB check (None when it is off); per-bin
        violations are not computed in the streaming path yet and stay NULL.

        ``start_time`` / ``duration_sec`` are the window's real span, measured by
        the caller (see ``_AvgWindowClock``), not the persist time and the
        nominal ``DURATION_SEC``."""
        s = self._settings
        freqs = result.summary_psd.frequencies
        freq_start = float(freqs[0]) if freqs else 0.0
        freq_step = float(freqs[1] - freqs[0]) if len(freqs) > 1 else 0.0
        try:
            await self._db.insert_avg_window(
                start_time=start_time,
                duration_sec=duration_sec,
                sdr_center_freq_hz=float(result.center_freq_hz),
                sample_rate_hz=float(s.BANDWIDTH),
                gain_db=float(s.GAIN),
                num_bins=result.summary_psd.num_bins,
                freq_start_hz=freq_start,
                freq_step_hz=freq_step,
                pwr_avg=iq_stats.average,
                pwr_max=iq_stats.max,
                pwr_median=iq_stats.median,
                pwr_std=iq_stats.std,
                kurtosis=iq_stats.kurtosis,
                interference=interference,
                powers=(
                    None
                    if self._governor is not None and self._governor.state.skip_psd_blobs
                    else avg_powers
                ),
            )
        except Exception as exc:
            if is_disk_full_error(exc):
                self._report_write_error(f"database: {exc}")
            logger.exception("avg-window persist failed (chunk #%d)", result.capture_num)

    async def _publish_processed(
        self,
        avg_powers: list[float],
        result: _StreamResult,
        iq_stats: IQStatistics,
        *,
        start_time: datetime,
        duration_sec: float,
    ) -> None:
        """Queue the window's DB insert, build the envelope, submit it to
        ZMS.

        Nothing here is awaited, so the consumer loop returns immediately. The
        insert goes to the ordered background writer (_OrderedDbWriter). ZMS
        POSTs can take 10-25 ms and run as a background
        task; awaiting them inline previously blocked the next high-res FFT
        broadcast every DURATION_SEC, which the user saw as a stutter.
        """
        if self._replay_mode:
            return
        # The background a capture's power is compared with (capture priority).
        self._background.add(iq_stats.average)
        interference = interference_flag(
            iq_stats.average, self._settings.ZMS_INTERFERENCE_THRESHOLD_DB
        )
        self._db_writer.submit(
            functools.partial(
                self._persist_avg_window,
                avg_powers,
                result,
                iq_stats,
                start_time=start_time,
                duration_sec=duration_sec,
                interference=interference,
            ),
            window_start=start_time,
        )
        if self._zms_monitor is None:
            return
        try:
            envelope = self._build_envelope(avg_powers, result, iq_stats, start_time)
        except Exception:
            logger.exception("Envelope construction failed (chunk #%d)", result.capture_num)
            return

        window = None
        if self._annotations_active():
            window = self._annotations.window_closed(
                start_time, duration_sec, float(result.center_freq_hz)
            )
        asyncio.create_task(
            self._zms_submit_async(
                envelope,
                result.capture_num,
                bool(interference),
                window=window,
                start_time=start_time,
                center_hz=float(result.center_freq_hz),
            )
        )

    async def _zms_submit_async(
        self,
        envelope: ProcessedDataEnvelope,
        chunk_num: int,
        interference: bool = False,
        *,
        window: Window | None = None,
        start_time: datetime | None = None,
        center_hz: float | None = None,
    ) -> None:
        timeout = max(15.0, 5.0 * self._settings.DURATION_SEC)
        ok: Any = None
        try:
            ok = await asyncio.wait_for(
                self._zms_monitor.submit_observation(  # type: ignore[union-attr]
                    envelope, interference=interference
                ),
                timeout=timeout,
            )
            if ok:
                logger.debug("ZMS observation submitted (chunk #%d)", chunk_num)
        except (TimeoutError, asyncio.TimeoutError):  # noqa: UP041
            logger.warning("ZMS submit timed out (chunk #%d) after %.1fs", chunk_num, timeout)
        except Exception:
            logger.exception("ZMS observation submission failed")
        finally:
            if window is not None:
                self._annotations.window_result(window, ok)
        obs_id = getattr(ok, "id", None) if ok else None
        if obs_id and start_time is not None and center_hz is not None:
            # Behind the window's own insert in the ordered writer.
            self._db_writer.submit(
                functools.partial(self._save_observation_id, start_time, center_hz, obs_id),
                window_start=start_time,
            )

    async def _drain_burst_results(self) -> None:
        """Process all pending burst results from the burst detection thread."""
        rows: list[dict[str, Any]] = []
        while True:
            try:
                item = self._burst_result_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if item is None:
                break

            bursts, sdr_center_freq_hz, hs_run_id = item

            # SDR capture context, recorded on every detection so they can be
            # categorized by tuning (center / sample rate / gain). Center comes
            # from the dwell that produced these bursts; the rest only change on
            # reconfigure, so reading them here is accurate. LO offset and
            # analog BW aren't configured in the receiver yet (always 0 / None).
            rx_config = getattr(self._receiver, "config", None)
            sample_rate_hz = float(
                getattr(rx_config, "bandwidth_hz", None) or self._settings.BANDWIDTH
            )
            gain_db = float(getattr(rx_config, "gain_db", None) or self._settings.GAIN)
            device_serial = getattr(self._receiver, "serial", None)
            annotate = self._annotations_active()
            attr_on = self._attrib_worker is not None
            decoders = None
            if annotate and attr_on:
                from rfobserver.pipeline.attribution import enabled_decoders

                decoders = sorted(enabled_decoders(self._settings))

            for burst in bursts:
                if self._replay_mode:
                    continue
                if annotate:
                    self._annotations.burst_detected(
                        burst,
                        float(sdr_center_freq_hz),
                        attribution_enabled=attr_on,
                        decoders=decoders,
                    )
                rows.append(
                    {
                        "burst_id": burst.burst_id,
                        "start_time": burst.start_time,
                        "stop_time": burst.stop_time,
                        "center_freq_hz": burst.center_freq_hz,
                        "bandwidth_hz": burst.bandwidth_hz,
                        "peak_power_db": burst.peak_power_db,
                        "duration_ms": burst.duration_ms,
                        "detection_timestamp": burst.detection_timestamp,
                        "peak_freq_hz": burst.peak_freq_hz,
                        "sdr_center_freq_hz": float(sdr_center_freq_hz),
                        "sample_rate_hz": sample_rate_hz,
                        "lo_offset_hz": 0.0,
                        "analog_bw_hz": None,
                        "gain_db": gain_db,
                        "antenna": "RX2",
                        "device_serial": device_serial,
                        "hs_run": hs_run_id,
                        "peak_snr_db": burst.peak_snr_db,
                    }
                )

            if bursts:
                logger.info("Detected %d bursts", len(bursts))

        if rows:
            try:
                await self._db.insert_detections(rows)
            except Exception as exc:
                if is_disk_full_error(exc):
                    self._report_write_error(f"database: {exc}")
                logger.exception("insert_detections failed for %d bursts; skipping", len(rows))

    # -- Helpers --

    def _reconfigure_receiver(self) -> None:
        """Reconfigure receiver hardware from current settings (blocking)."""
        from rfobserver.capture.receiver import ReceiverConfig

        s = self._settings
        new_config = ReceiverConfig(
            gain_db=s.GAIN,
            bandwidth_hz=s.BANDWIDTH,
            duration_sec=s.DURATION_SEC,
        )
        # _reconfigure_blocking acquires the hardware lock and re-inits
        reconfigure_fn = getattr(self._receiver, "_reconfigure_blocking", None)
        if reconfigure_fn is not None:
            reconfigure_fn(new_config)
        logger.info(
            "Receiver hardware reconfigured: BW=%d, gain=%d, dur=%.1fs",
            s.BANDWIDTH,
            s.GAIN,
            s.DURATION_SEC,
        )

    def _build_frequency_list(self) -> list[int]:
        s = self._settings
        if s.FREQUENCY_STEP <= 0 or s.FREQUENCY_END <= s.FREQUENCY_START:
            return [s.FREQUENCY_START]
        freqs: list[int] = []
        f = s.FREQUENCY_START
        while f <= s.FREQUENCY_END:
            freqs.append(f)
            f += s.FREQUENCY_STEP
        return freqs
