"""The burst isolation stage.

Completed bursts arrive in batches (one per detector evaluation) from the
burst thread. On its own worker thread the stage applies the gate (SNR over
the noise floor at the burst's peak bin, strongest first, at most
ISOLATION_MAX_PER_SEC), isolates each picked burst (processing/isolate.py) and
fans it out: SigMF archive, add-on modules, and (when on) the rtl_433
attribution worker. Every picked burst ends in exactly one state.
Design: docs/superpowers/specs/2026-09-28-burst-isolation-streaming-design.md
"""

from __future__ import annotations

import contextlib
import dataclasses
import logging
import queue
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np

from rfobserver.pipeline.attribution import (
    AttributionItem,
    AttributionWorker,
    ReplayFileSink,
    StrongestQueue,
    db_sink,
    enabled_decoders,
    find_rtl433,
)
from rfobserver.processing.isolate import (
    BurstRange,
    burst_read_range,
    iq_to_complex,
    isolate_samples,
)
from rfobserver.storage.burst_archive import BurstArchive

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Callable

    from rfobserver.capture.buffer import CircularBuffer
    from rfobserver.config import AppSettings
    from rfobserver.models import BurstFingerprint
    from rfobserver.pipeline.attribution import AttributionResult, BurstOutcome

logger = logging.getLogger(__name__)

STATES = ("isolated", "iq_expired", "too_long", "queue_full", "error")
# Why a ring burst was iq_expired, counted as iq_expired_<reason> alongside it:
# its start was overwritten, its end not yet written, or it had no position.
EXPIRY_REASONS = ("overwritten", "unwritten", "nopos")
_STOP = object()
# Sweep batches each pin their whole capture's IQ bytes (0.5 s at 56 Msps is
# 112 MB), so at most this many may be queued or in flight at once; further
# ones are dropped as queue_full.
MAX_WHOLE_CAPTURE_BATCHES = 2
# Raw ring bytes one batch may copy out before any of its DSP runs. Every
# picked burst's IQ is copied first because the receiver keeps writing the
# ring while earlier bursts are channelized (F3: the weakest of three bursts
# was overwritten while the other two were processed). Bursts beyond this are
# read just before their own DSP instead, as before.
SNAPSHOT_MAX_BYTES = 256 * 1024 * 1024


@dataclass
class BurstCandidate:
    burst: BurstFingerprint
    snr_db: float


class RingSource:
    def __init__(self, ring: CircularBuffer) -> None:
        self._ring = ring

    @property
    def itemsize(self) -> int:
        return self._ring.itemsize

    def read_range(self, start: int, end: int) -> np.ndarray[Any, np.dtype[Any]] | None:
        return self._ring.read_range(start, end)

    def boundary_in(self, start: int, end: int) -> int | None:
        """The latest retune boundary inside ``(start, end)``, or None."""
        return self._ring.boundary_in(start, end)

    def read_all(self) -> np.ndarray[Any, np.dtype[Any]] | None:
        return None

    def bounds(self) -> tuple[int, int]:
        """(oldest held position, total_written)."""
        return self._ring.bounds()


class WholeCaptureSource:
    """The sweep pipeline's per-capture IQ; converted on the stage thread."""

    def __init__(self, iq_bytes: bytes) -> None:
        self._bytes = iq_bytes
        self._iq: np.ndarray[Any, np.dtype[Any]] | None = None

    def read_range(self, start: int, end: int) -> np.ndarray[Any, np.dtype[Any]] | None:
        return None

    def read_all(self) -> np.ndarray[Any, np.dtype[Any]] | None:
        if self._iq is None:
            self._iq = iq_to_complex(np.frombuffer(self._bytes, dtype=np.int32))
        return self._iq


def _clip_at_boundaries(rng: BurstRange, burst: BurstFingerprint, src: RingSource) -> BurstRange:
    """Clip a read range so it never crosses a retune boundary: samples on
    the far side of one were captured at another tuning. The cut keeps the
    side holding the burst's own first sample (before guard padding). Each
    clip strictly shrinks the range and keeps it non-empty, since
    ``boundary_in`` only returns ``start < b < stop``."""
    own_start = burst.start_sample if burst.start_sample is not None else rng.start
    while (b := src.boundary_in(rng.start, rng.stop)) is not None:
        if own_start >= b:
            rng = dataclasses.replace(rng, start=b)
        else:
            rng = dataclasses.replace(rng, stop=b)
    return rng


@dataclass
class IsolationBatch:
    candidates: list[BurstCandidate]
    center_freq_hz: float
    sample_rate_hz: float
    source: RingSource | WholeCaptureSource


@dataclass
class _Work:
    """One picked burst, its read range and (when snapshotted) its samples."""

    cand: BurstCandidate
    rng: BurstRange | None  # None: no stream positions (whole capture)
    data: np.ndarray[Any, np.dtype[Any]] | None = None
    snapped: bool = False  # data was read up front (None then means expired)
    read_failed: bool = False  # the snapshot read raised
    bounds: tuple[int, int] | None = None  # the ring's bounds just after a failed read


class IsolationStats:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counts: dict[str, int] = {}

    def count(self, name: str, n: int = 1) -> None:
        with self._lock:
            self._counts[name] = self._counts.get(name, 0) + n

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._counts)


class IsolationStage:
    def __init__(
        self,
        settings: AppSettings,
        *,
        archive: BurstArchive | None,
        module_feed: Callable[[np.ndarray[Any, np.dtype[Any]], int, dict[str, Any]], None] | None,
        attribution_handoff: Callable[[AttributionItem], None] | None,
        refuse_saving: Callable[[], bool] = lambda: False,
        archive_subdir: str | None = None,
        clock: Callable[[], float] = time.monotonic,
        max_per_sec: Callable[[], int] | None = None,
        on_burst_outcome: BurstOutcome | None = None,
    ) -> None:
        self._s = settings
        # Told why each burst that will not reach the decoders was left out.
        self._on_burst_outcome = on_burst_outcome
        # The per-second budget, read per batch (high-sensitivity mode raises
        # it); ISOLATION_MAX_PER_SEC when not given.
        self._max_per_sec = max_per_sec or (lambda: int(settings.ISOLATION_MAX_PER_SEC))
        self._archive = archive
        self._module_feed = module_feed
        self._handoff = attribution_handoff
        self._refuse_saving = refuse_saving
        self._archive_subdir = archive_subdir
        self._clock = clock
        self._queue: queue.Queue[Any] = queue.Queue(maxsize=max(1, settings.ISOLATION_QUEUE_MAX))
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        # Serializes submit()'s stop-event check + put_nowait + counting
        # against stop() setting the event, so a submit that is already
        # mid-flight when stop() is called is guaranteed to either finish
        # its put before the event is set (and so be seen by stop()'s
        # drain) or see the event already set and refuse. Held only very
        # briefly in both places -- no blocking calls under it.
        self._submit_lock = threading.Lock()
        # WholeCaptureSource batches queued or in flight (under _submit_lock).
        self._whole_pending = 0
        self._window_start = -1e18
        self._window_count = 0
        self._window_long = 0  # picks charged to ISOLATION_LONG_MAX_PER_SEC
        self.stats = IsolationStats()

    def _not_attempted(self, cands: list[BurstCandidate], reason: str) -> None:
        if self._on_burst_outcome is None:
            return
        for c in cands:
            try:
                self._on_burst_outcome(c.burst.burst_id, "not_attempted", reason)
            except Exception:
                logger.exception("Burst outcome report failed")
                return

    # -- producer side (burst thread / sweep loop): never blocks --

    def submit(self, batch: IsolationBatch) -> bool:
        n = len(batch.candidates)
        with self._submit_lock:
            self.stats.count("received", n)
            if self._stop_event.is_set():
                self.stats.count("queue_full", n)
                self._not_attempted(batch.candidates, "queue_full")
                return False
            whole = isinstance(batch.source, WholeCaptureSource)
            if whole and self._whole_pending >= MAX_WHOLE_CAPTURE_BATCHES:
                self.stats.count("queue_full", n)
                self._not_attempted(batch.candidates, "queue_full")
                return False
            try:
                self._queue.put_nowait(batch)
            except queue.Full:
                self.stats.count("queue_full", n)
                self._not_attempted(batch.candidates, "queue_full")
                return False
            if whole:
                self._whole_pending += 1
            return True

    def _release(self, batch: IsolationBatch) -> None:
        """A batch has been processed or drained: free its capture slot."""
        if isinstance(batch.source, WholeCaptureSource):
            with self._submit_lock:
                self._whole_pending -= 1

    # -- worker --

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            logger.warning("Isolation stage start() called while the worker thread is running")
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, name="isolation", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        # Only the event flip is serialized against submit(): if a submit is
        # currently mid-flight (holding _submit_lock, e.g. blocked inside
        # put_nowait), this waits for it to finish first, so that submit
        # either completes its put before the event is set below (and is
        # therefore in the queue for the drain that follows) or observes the
        # event already set and refuses. The lock is released immediately
        # after, before draining or joining, per the "no blocking calls
        # under the lock" rule.
        with self._submit_lock:
            self._stop_event.set()
        # Drain whatever is already queued before the worker even learns to
        # stop: it will never be processed now, so count it as queue_full
        # rather than silently dropping it.
        self._drain_remaining_as_queue_full()
        with contextlib.suppress(queue.Full):
            self._queue.put_nowait(_STOP)
        self._thread.join(timeout=5.0)
        if self._thread.is_alive():
            logger.warning("Isolation worker thread did not stop within the timeout")
            return
        self._thread = None
        # If the worker was busy inside process_batch when the event was
        # set, it exits the loop (and drains behind itself, see _loop())
        # only after that batch finishes -- meanwhile a batch submitted in
        # that window could have slipped past submit()'s stop-event check
        # and landed in the queue after our drain above but is still
        # accounted for by _loop()'s own exit-time drain. This final pass
        # is belt-and-suspenders for anything left after the join; empty is
        # the normal case.
        self._drain_remaining_as_queue_full()

    def wait_idle(self, timeout: float) -> bool:
        """Wait until every accepted batch has been processed (or drained),
        queue.join style. True once idle or once the stage is stopping (its
        drain settles whatever is left); False when ``timeout`` passes first.
        Only lossless replay calls this: live producers never wait."""
        q = self._queue
        deadline = time.monotonic() + timeout
        with q.all_tasks_done:
            while q.unfinished_tasks:
                if self._stop_event.is_set():
                    return True
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                # Short slices so a stop is noticed without a notify.
                q.all_tasks_done.wait(min(remaining, 0.05))
        return True

    def _loop(self) -> None:
        while not self._stop_event.is_set():
            batch = self._queue.get()
            if batch is _STOP:
                self._queue.task_done()
                break
            try:
                self.process_batch(batch)
            except Exception:
                logger.exception("Isolation batch failed")
                # Bursts already reported keep their first outcome.
                self._not_attempted(batch.candidates, "error")
            finally:
                self._release(batch)
                self._queue.task_done()
        # Whether we got here via the _STOP sentinel or via the stop event
        # flipping between batches, anything still queued behind us was
        # accepted by submit() but will never be processed now.
        self._drain_remaining_as_queue_full()

    def _drain_remaining_as_queue_full(self) -> None:
        while True:
            try:
                batch = self._queue.get_nowait()
            except queue.Empty:
                return
            self._queue.task_done()
            if batch is _STOP:
                continue
            self._release(batch)
            self.stats.count("queue_full", len(batch.candidates))
            self._not_attempted(batch.candidates, "queue_full")

    def _gate(self, cands: list[BurstCandidate], sample_rate_hz: float) -> list[BurstCandidate]:
        """SNR gate, then cap to ISOLATION_MAX_PER_SEC, strongest first. Bursts
        of ISOLATION_LONG_MS or longer are charged to ISOLATION_LONG_MAX_PER_SEC
        first (and to the general budget once theirs is spent).

        The per-second budget is a fixed 1 s window measured from the first
        candidate seen after the previous window expired (not aligned to
        second boundaries). When the bursts carry stream positions the clock
        is stream time (the newest stop_sample / sample rate), so an offline
        or sped-up replay picks the same bursts on any host; otherwise (sweep
        pipeline) it is the monotonic clock. A clock that goes backwards (ring
        rebuild, replay loop) starts a new window.
        """
        s = self._s
        copies = _copies(cands, float(s.ISOLATION_COPY_DB), sample_rate_hz)
        if copies:
            self.stats.count("copies", len(copies))
        passed = sorted(
            (c for c in cands if c.snr_db >= s.ISOLATION_SNR_DB and id(c) not in copies),
            key=lambda c: c.snr_db,
            reverse=True,
        )
        stops = [c.burst.stop_sample for c in cands if c.burst.stop_sample is not None]
        now = max(stops) / float(sample_rate_hz) if stops and sample_rate_hz > 0 else self._clock()
        if now < self._window_start or now - self._window_start >= 1.0:
            self._window_start, self._window_count, self._window_long = now, 0, 0
        room = max(0, int(self._max_per_sec()) - self._window_count)
        long_room = max(0, int(s.ISOLATION_LONG_MAX_PER_SEC) - self._window_long)
        long_sec = float(s.ISOLATION_LONG_MS) / 1000.0
        picked = []
        for c in passed:
            if long_room and _length_sec(c, sample_rate_hz) >= long_sec:
                long_room -= 1
                self._window_long += 1
                picked.append(c)
            elif room:
                room -= 1
                self._window_count += 1
                picked.append(c)
        if picked:
            self.stats.count("picked", len(picked))
        gated_out = len(cands) - len(picked)
        if gated_out:
            self.stats.count("gated_out", gated_out)
            if self._on_burst_outcome is not None:
                kept = {id(c) for c in picked}
                left: dict[str, list[BurstCandidate]] = {}
                for c in cands:
                    if id(c) not in kept:
                        reason = _gate_reason(c, s.ISOLATION_SNR_DB, copies)
                        left.setdefault(reason, []).append(c)
                for reason, group in left.items():
                    self._not_attempted(group, reason)
        return picked

    def process_batch(self, batch: IsolationBatch) -> list[tuple[str, str]]:
        out: list[tuple[str, str]] = []
        expiries: list[tuple[str, float | None]] = []
        picked = self._gate(batch.candidates, batch.sample_rate_hz)
        for work in self._snapshot(picked, batch):
            state = self._one(work, batch, expiries)
            self.stats.count(state)
            out.append((work.cand.burst.burst_id, state))
            if state in ("iq_expired", "error"):
                self._not_attempted([work.cand], state)
        self._log_expiries(expiries)
        return out

    def _snapshot(self, picked: list[BurstCandidate], batch: IsolationBatch) -> list[_Work]:
        """Copy every picked ring burst's samples before any DSP runs, up to
        SNAPSHOT_MAX_BYTES per batch; the rest are read lazily in _one.

        The budget is filled strongest first, so whatever is left over for a
        lazy read is always the weakest of the batch -- exactly what F3 hit.
        The snapshotted bursts are already safe (their bytes are copied), so
        the lazy ones are returned first: their reads happen before any
        snapshotted burst's DSP runs, instead of after it.
        """
        max_sec = float(self._s.ISOLATION_MAX_BURST_SEC)
        src = batch.source
        snapped_works: list[_Work] = []
        lazy_works: list[_Work] = []
        used = 0
        lazy = 0
        for cand in picked:
            rng = burst_read_range(
                cand.burst, sample_rate_hz=batch.sample_rate_hz, max_burst_sec=max_sec
            )
            if rng is not None and isinstance(src, RingSource):
                rng = _clip_at_boundaries(rng, cand.burst, src)
            work = _Work(cand, rng)
            if rng is None or not isinstance(src, RingSource):
                lazy_works.append(work)
                continue
            nbytes = rng.num_samples * src.itemsize
            if used + nbytes > SNAPSHOT_MAX_BYTES:
                lazy += 1
                lazy_works.append(work)
                continue
            used += nbytes
            work.snapped = True
            try:
                work.data = src.read_range(rng.start, rng.stop)
                if work.data is None:
                    work.bounds = src.bounds()
            except Exception:
                logger.exception("Isolation read failed for burst %s", cand.burst.burst_id)
                work.read_failed = True
            snapped_works.append(work)
        if lazy:
            logger.info(
                "Isolation batch of %d bursts exceeds the %d MB snapshot budget; "
                "%d read just before their DSP",
                len(picked),
                SNAPSHOT_MAX_BYTES // (1024 * 1024),
                lazy,
            )
        return lazy_works + snapped_works

    def _read(self, work: _Work, batch: IsolationBatch) -> np.ndarray[Any, np.dtype[Any]] | None:
        if work.snapped:
            return work.data
        src = batch.source
        if work.rng is not None:
            data = src.read_range(work.rng.start, work.rng.stop)
            if data is None and isinstance(src, RingSource):
                work.bounds = src.bounds()
            return data
        return src.read_all()

    def _expired(
        self, work: _Work, batch: IsolationBatch, expiries: list[tuple[str, float | None]]
    ) -> str:
        """Count, log the per-burst detail at DEBUG, and record the reason
        (plus age, when known) for the batch-level WARNING; return the
        state."""
        if not isinstance(batch.source, RingSource):
            return "iq_expired"  # the sweep's whole capture: no ring to explain
        b = work.cand.burst
        if work.rng is None:
            reason = "nopos"
            age_ms = None
            logger.debug(
                "Burst %s iq_expired (nopos): no start/stop sample on a ring source",
                b.burst_id,
            )
        else:
            oldest, total = work.bounds if work.bounds is not None else batch.source.bounds()
            # The ring only moves forward, so a read that failed with its
            # start still held failed because its end was not yet written.
            reason = "overwritten" if work.rng.start < oldest else "unwritten"
            stop = b.stop_sample if b.stop_sample is not None else work.rng.stop
            age_ms = (total - stop) / float(batch.sample_rate_hz) * 1000.0
            logger.debug(
                "Burst %s iq_expired (%s): read [%d, %d), ring holds [%d, %d), "
                "age %.0f ms (stop_sample to total_written)",
                b.burst_id,
                reason,
                work.rng.start,
                work.rng.stop,
                oldest,
                total,
                age_ms,
            )
        self.stats.count(f"iq_expired_{reason}")
        expiries.append((reason, age_ms))
        return "iq_expired"

    def _log_expiries(self, expiries: list[tuple[str, float | None]]) -> None:
        """At most one WARNING per batch for iq_expired bursts (an overload
        can otherwise log dozens a second): the count, the reasons, and the
        worst (largest) age in ms. Per-burst detail is logged at DEBUG in
        _expired."""
        if not expiries:
            return
        reasons: dict[str, int] = {}
        worst_age: float | None = None
        for reason, age_ms in expiries:
            reasons[reason] = reasons.get(reason, 0) + 1
            if age_ms is not None and (worst_age is None or age_ms > worst_age):
                worst_age = age_ms
        reason_str = ", ".join(f"{r}={n}" for r, n in sorted(reasons.items()))
        age_str = f"{worst_age:.0f} ms" if worst_age is not None else "n/a"
        logger.warning(
            "Isolation batch: %d burst(s) iq_expired (%s), worst age %s",
            len(expiries),
            reason_str,
            age_str,
        )

    def _one(
        self, work: _Work, batch: IsolationBatch, expiries: list[tuple[str, float | None]]
    ) -> str:
        cand = work.cand
        b = cand.burst
        if work.read_failed:
            return "error"
        try:
            data = self._read(work, batch)
            work.data = None  # the snapshot is not needed past its DSP
            if data is None or len(data) == 0:
                return self._expired(work, batch, expiries)
            iso = isolate_samples(
                b,
                data,
                start_sample=work.rng.start if work.rng is not None else None,
                truncated=work.rng.truncated if work.rng is not None else False,
                sample_rate_hz=batch.sample_rate_hz,
                center_freq_hz=batch.center_freq_hz,
            )
            del data
        except Exception:
            logger.exception("Isolation failed for burst %s", b.burst_id)
            return "error"
        meta: dict[str, Any] = {
            "burst_id": b.burst_id,
            "freq_hz": iso.freq_hz,
            "freq_low_hz": b.center_freq_hz - b.bandwidth_hz / 2,
            "freq_high_hz": b.center_freq_hz + b.bandwidth_hz / 2,
            "start_time_ms": b.start_time.timestamp() * 1000.0,
            "stop_time_ms": b.stop_time.timestamp() * 1000.0,
            "snr_db": round(cand.snr_db, 1),
        }
        # Each fan-out consumer gets its own try/except: one consumer's
        # failure must not hide the burst from the others, and (unlike a
        # failure in isolate_samples itself) must not change the burst's
        # state -- the burst *was* isolated, only its delivery to one
        # consumer failed.
        if self._archive is not None and not self._refuse_saving():
            try:
                self._archive.save(
                    iso,
                    {
                        "rfobs:snr_db": meta["snr_db"],
                        "rfobs:peak_power_db": b.peak_power_db,
                        "rfobs:bandwidth_hz": b.bandwidth_hz,
                        "core:datetime": b.start_time.isoformat().replace("+00:00", "Z"),
                    },
                    subdir=self._archive_subdir,
                )
            except Exception:
                logger.exception("Archive save failed for burst %s", b.burst_id)
                self.stats.count("archive_error")
        if self._module_feed is not None:
            try:
                v = np.frombuffer(iso.cs16, dtype="<i2").astype(np.float32) / 32768.0
                self._module_feed((v[0::2] + 1j * v[1::2]).astype(np.complex64), iso.rate_hz, meta)
            except Exception:
                logger.exception("Module feed failed for burst %s", b.burst_id)
                self.stats.count("module_error")
        if self._handoff is not None:
            try:
                self._handoff(
                    AttributionItem(
                        burst_id=b.burst_id,
                        cs16=iso.cs16,
                        target_rate_hz=iso.rate_hz,
                        passes=iso.passes,
                        power_db=b.peak_power_db,
                        meta=meta,
                    )
                )
            except Exception:
                logger.exception("Attribution handoff failed for burst %s", b.burst_id)
                self.stats.count("handoff_error")
                self._not_attempted([cand], "error")
        return "too_long" if iso.truncated else "isolated"


def _make_attribution_handoff(
    q: StrongestQueue, loop: asyncio.AbstractEventLoop
) -> Callable[[AttributionItem], None]:
    """StrongestQueue is asyncio-only: hand over on the loop thread."""

    def handoff(item: AttributionItem) -> None:
        loop.call_soon_threadsafe(q.put_nowait, item)

    return handoff


def _make_label_sink(
    label: Callable[[AttributionResult], None],
) -> Callable[[AttributionResult], Any]:
    async def label_sink(r: AttributionResult) -> None:
        label(r)

    return label_sink


def build_isolation(
    settings: AppSettings,
    *,
    database: Any,
    storage_path: str,
    loop: asyncio.AbstractEventLoop,
    module_feed: Callable[[np.ndarray[Any, np.dtype[Any]], int, dict[str, Any]], None] | None,
    refuse_saving: Callable[[], bool],
    replay_source: str | None,
    on_label: Callable[[AttributionResult], None] | None,
    max_per_sec: Callable[[], int] | None = None,
    on_burst_outcome: BurstOutcome | None = None,
) -> tuple[IsolationStage | None, AttributionWorker | None, str | None]:
    """Build the stage (and the attribution worker when attribution is on).

    Attribution forces isolation on. In replay, burst files go to
    ``bursts/replay-<stem>/`` and results to its ``attribution.jsonl``, never
    the DB. Returns (stage, worker, rtl_status); all None when both are off.
    """
    if not (settings.ISOLATION_ENABLED or settings.ATTRIBUTION_ENABLED):
        return None, None, None
    archive = BurstArchive(storage_path)
    subdir = f"replay-{Path(replay_source).stem}" if replay_source else None

    # The queue and its handoff closure are built first (when attribution is
    # on) so the handoff can be passed straight into the IsolationStage
    # constructor -- no reaching into a private attribute afterward.
    rtl_status: str | None = None
    rtl: str | None = None
    q: StrongestQueue | None = None
    handoff: Callable[[AttributionItem], None] | None = None
    sinks: list[Any] = []
    if settings.ATTRIBUTION_ENABLED:
        rtl = find_rtl433(settings.ATTRIBUTION_RTL433_PATH or None)
        if rtl is None:
            # The SSM decoder needs no rtl_433, so attribution still runs.
            rtl_status = "rtl_433 not found; SSM only"
            logger.warning("ATTRIBUTION_ENABLED but %s", rtl_status)
        else:
            rtl_status = rtl
        if subdir is not None:
            sinks.append(ReplayFileSink(archive.root / subdir / "attribution.jsonl"))
        else:
            sinks.append(db_sink(database))
        if on_label is not None:
            sinks.append(_make_label_sink(on_label))
        report = on_burst_outcome
        q = StrongestQueue(
            maxsize=max(1, settings.ISOLATION_QUEUE_MAX),
            on_evict=(lambda bid: report(bid, "not_attempted", "queue_full"))
            if report is not None
            else None,
        )
        handoff = _make_attribution_handoff(q, loop)

    stage = IsolationStage(
        settings,
        archive=archive,
        module_feed=module_feed,
        attribution_handoff=handoff,
        refuse_saving=refuse_saving,
        archive_subdir=subdir,
        max_per_sec=max_per_sec,
        on_burst_outcome=on_burst_outcome,
    )

    worker: AttributionWorker | None = None
    if q is not None:
        worker = AttributionWorker(
            database,
            rtl,
            queue=q,
            sinks=sinks,
            on_outcome=lambda outcome: stage.stats.count(f"attr_{outcome}"),
            decoders=lambda: enabled_decoders(settings),
            on_burst_outcome=on_burst_outcome,
        )
    return stage, worker, rtl_status


# A copy starts within this of the burst it copies, and lasts within
# COPY_LENGTH_RATIO of it.
COPY_START_SEC = 0.005
COPY_LENGTH_RATIO = 0.2


def _copies(cands: list[BurstCandidate], min_db: float, sample_rate_hz: float) -> set[int]:
    """ids of the candidates that copy a stronger one in the batch: at least
    ``min_db`` weaker at the peak, starting within COPY_START_SEC of it and as
    long within COPY_LENGTH_RATIO. Near a transmitter each burst also shows up
    as spurs and the RX image 20-30 dB down; trying them spends the per-second
    budget real bursts need. ``min_db`` 0 is off; bursts without stream
    positions are never copies."""
    if min_db <= 0 or sample_rate_hz <= 0:
        return set()
    placed = [
        c for c in cands if c.burst.start_sample is not None and c.burst.stop_sample is not None
    ]
    placed.sort(key=lambda c: c.burst.peak_power_db, reverse=True)
    tol = COPY_START_SEC * sample_rate_hz
    out: set[int] = set()
    for i, c in enumerate(placed):
        b = c.burst
        n = b.stop_sample - b.start_sample  # type: ignore[operator]
        for strong in placed[:i]:
            sb = strong.burst
            if sb.peak_power_db - b.peak_power_db < min_db:
                break
            sn = sb.stop_sample - sb.start_sample  # type: ignore[operator]
            if (
                id(strong) not in out
                and abs(b.start_sample - sb.start_sample) <= tol  # type: ignore[operator]
                and abs(n - sn) <= COPY_LENGTH_RATIO * sn
            ):
                out.add(id(c))
                break
    return out


def _gate_reason(c: BurstCandidate, snr_db: float, copies: set[int]) -> str:
    """Why the gate left a burst out: under the SNR floor, a copy of a
    stronger burst, or over the per-second budget."""
    if c.snr_db < snr_db:
        return "below_snr"
    if id(c) in copies:
        return "copy"
    return "rate_limited"


def _length_sec(c: BurstCandidate, sample_rate_hz: float) -> float:
    b = c.burst
    if b.start_sample is not None and b.stop_sample is not None and sample_rate_hz > 0:
        return (b.stop_sample - b.start_sample) / sample_rate_hz
    return b.duration_ms / 1000.0
