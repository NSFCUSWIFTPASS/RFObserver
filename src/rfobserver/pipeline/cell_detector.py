"""Cellular UE detector: labels out-of-band LTE/NR uplink by its DRX timing.

A nearby phone or modem transmitting outside the tuned band shows up as 1 ms
bursts of energy across the whole band, on its DRX grid. The consumer hands
every chunk's result to ``CellDetector.on_result``. Each PSD row's band level
goes to a ``PulseFinder``; its pulses go to a ``TrainTracker``; each train
that ends (or each ``segment_s`` of a long one) is written as one Cellular-UE
detection row. See docs/superpowers/specs/2026-12-18-cellular-ue-detector-design.md.

Timing runs on the stream sample clock (``chunk_start`` / sample rate), not on
``capture_time``, which can step by milliseconds between chunks. Wall time is
used only to stamp the rows written. A retune, a new sample rate or row
length, a stream restart, or lost samples (the wall and stream clocks
disagreeing by more than BREAK_S) end every open train.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

import numpy as np

from rfobserver.processing.cell_pulse import PulseFinder, Train, TrainTracker, row_levels_db

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)

MODEL = "Cellular-UE"
SOURCE = "cell-drx"
# The longest PSD row the detector runs on: a 1 ms pulse must span rows.
MAX_ROW_S = 0.00025
# Wall-vs-stream disagreement (between chunks) taken as lost samples.
BREAK_S = 0.005


class CellDetector:
    def __init__(
        self,
        db: Any,
        *,
        rise_db: float,
        tol_ms: float,
        min_pulses: int,
        segment_s: float,
        meta: Callable[[], dict[str, Any]],
        check_clock: bool = True,
        lost: Callable[[int, int], int] | None = None,
    ) -> None:
        self._db = db
        # Lost samples show as the wall clock jumping against the stream clock,
        # but only with a device clock: without one (mock, replay) a chunk's
        # time is host time at arrival, which runs apart every chunk.
        self._check_clock = check_clock
        # Samples the receiver lost in stream positions [a, b) (its gap log):
        # any loss shifts the stream clock against the UE's grid, however
        # short, so it is a break.
        self._lost = lost
        self._checked_to: int | None = None
        self._meta = meta
        self._finder = PulseFinder(rise_db)
        self._tracker = TrainTracker(tol_ms=tol_ms, min_pulses=min_pulses, segment_s=segment_s)
        # (centre, sample rate, row length) of the stream the trains are on.
        self._key: tuple[float, float, float] | None = None
        self._last_start: int | None = None
        self._offset: float | None = None  # wall time minus stream time
        self._finals: set[asyncio.Task[None]] = set()
        self.disabled_reason: str | None = None
        self._counts: dict[str, int] = {
            "chunks": 0,
            "skipped": 0,
            "breaks": 0,
            "rows_written": 0,
            "errors": 0,
        }

    @property
    def stats(self) -> dict[str, int]:
        return {**self._tracker.stats, **self._counts}

    def on_result(self, result: Any, row_sec: float) -> None:
        """Take one chunk: its PSD grid (dB, rows of ``row_sec``), tuning,
        stream position and capture time. Call on the event loop, in stream
        order."""
        if row_sec > MAX_ROW_S:
            self.disabled_reason = (
                f"rows longer than 0.25 ms ({row_sec * 1e3:.3f} ms); the sample rate is too low"
            )
            self._counts["skipped"] += 1
            return
        self.disabled_reason = None
        start = getattr(result, "chunk_start", None)
        if result.capture_time is None or start is None:
            self._counts["skipped"] += 1
            return
        rate = float(self._meta().get("sample_rate_hz") or 0.0)
        if rate <= 0:
            self._counts["skipped"] += 1
            return
        self._counts["chunks"] += 1
        center = float(result.center_freq_hz)
        t_stream = int(start) / rate
        offset = float(result.capture_time) - t_stream
        key = (center, rate, float(row_sec))
        end = int(start) + round(len(result.psd_grid.grid) * row_sec * rate)
        lost = 0
        if self._lost is not None and self._checked_to is not None and end > self._checked_to:
            lost = self._lost(self._checked_to, end)
        self._checked_to = end
        if (
            lost > 0
            or self._key != key
            or (self._last_start is not None and int(start) < self._last_start)
            or (
                self._check_clock
                and self._offset is not None
                and abs(offset - self._offset) > BREAK_S
            )
        ):
            if self._key is not None:
                self._break()
            self._key = key
        # Compared chunk to chunk, so slow drift between the clocks (crystal
        # ppm) never adds up to a break; rows are stamped with the latest.
        self._offset = offset
        self._last_start = int(start)
        grid = np.asarray(result.psd_grid.grid)
        levels = row_levels_db(grid)
        pulses = self._finder.feed(levels, t_stream, row_sec)
        now_s = t_stream + len(levels) * row_sec
        for train in self._tracker.feed(pulses, now_s):
            self._finalize(train)

    def _break(self) -> None:
        """A capture break: write the confirmed trains, start over."""
        self._counts["breaks"] += 1
        for train in self._tracker.flush():
            self._finalize(train)
        self._finder.reset()

    async def stop(self) -> None:
        """Write the confirmed trains still open, and wait for the writes."""
        for train in self._tracker.flush():
            self._finalize(train)
        if self._finals:
            await asyncio.gather(*self._finals, return_exceptions=True)

    # -- Writing --

    def _finalize(self, train: Train) -> None:
        assert self._key is not None and self._offset is not None
        center, rate, _ = self._key
        task = asyncio.get_running_loop().create_task(
            self._write(train, center, rate, self._offset)
        )
        self._finals.add(task)
        task.add_done_callback(self._finals.discard)

    async def _write(self, train: Train, center: float, rate: float, offset: float) -> None:
        try:
            await self._insert(train, center, rate, offset)
        except Exception:
            self._counts["errors"] += 1
            logger.exception("Cellular UE detector: writing a train failed")

    async def _insert(self, train: Train, center: float, rate: float, offset: float) -> None:
        start = datetime.fromtimestamp(train.start_s + offset, tz=timezone.utc)
        stop = datetime.fromtimestamp(train.end_s + offset, tz=timezone.utc)
        durations = [p.duration_ms for p in train.pulses]
        rises = [p.rise_db for p in train.pulses]
        frame = {
            "model": MODEL,
            "pulses": len(train.pulses),
            "grid_ms": train.grid_ms,
            "cycles_ms": train.cycles_ms,
            "pulse_ms_median": round(float(np.median(durations)), 3),
            "rise_db_median": round(float(np.median(rises)), 2),
            "segment": train.segment,
            "note": "LTE/NR uplink, out of band",
        }
        attribution = json.dumps(
            {
                "decoded": True,
                "at": datetime.now(timezone.utc).isoformat(),
                "source": SOURCE,
                "frames": [frame],
            }
        )
        meta = self._meta()
        burst_id = str(uuid.uuid4())
        await self._db.insert_detections(
            [
                {
                    "burst_id": burst_id,
                    "start_time": start,
                    "stop_time": stop,
                    "center_freq_hz": center,
                    "bandwidth_hz": rate,
                    "peak_power_db": max(p.level_db for p in train.pulses),
                    "duration_ms": (train.end_s - train.start_s) * 1000.0,
                    "detection_timestamp": datetime.now(timezone.utc),
                    "peak_freq_hz": center,
                    "sdr_center_freq_hz": center,
                    "sample_rate_hz": rate,
                    "lo_offset_hz": 0.0,
                    "analog_bw_hz": None,
                    "gain_db": meta.get("gain_db"),
                    "antenna": "RX2",
                    "device_serial": meta.get("device_serial"),
                    "peak_snr_db": max(rises),
                }
            ]
        )
        await self._db.update_detection_attribution(
            burst_id=burst_id, model=MODEL, protocol_id=None, attribution=attribution
        )
        self._counts["rows_written"] += 1
