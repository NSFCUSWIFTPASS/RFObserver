"""Local SQLite database for detection history, config, and sensor state.

Uses aiosqlite for async access. Stores recent detections, burst fingerprints,
and sensor configuration. Rolling window cleanup removes old data.

Write resilience: NVMe/SD capture disks occasionally stall an I/O completion
for tens of seconds (dmesg: "I/O timeout, completion polled"). A single
SQLite write caught in such a hiccup used to wedge the writer forever — the
aiosqlite worker never returned, its WAL write lock blocked every other
writer, and avg_windows history silently stopped until the process was
restarted. Every write method here is therefore wrapped in a timeout:
on a stuck write the connection is abandoned (a fresh one reconnects behind
it) and the write retried once. A hiccup now costs at most a few dropped
rows instead of the whole history.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import math
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, cast

import aiosqlite
import numpy as np

from rfobserver.storage import avg_fold
from rfobserver.storage.psd_tiers import (
    COVERAGE_KEY,
    TierAccumulator,
    TierRow,
    Tuning,
    choose_tier,
)
from rfobserver.storage.rollup import METRICS, PEAK_TIME_COLUMN, MinuteSummary, WindowRow

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence

    from rfobserver.schedules.model import Schedule

logger = logging.getLogger(__name__)

# A healthy write is single-digit ms; 30 s means the storage device wedged.
_DB_WRITE_TIMEOUT_SEC = 30.0

# The WAL is truncated back to this size whenever a checkpoint lets it rewind,
# so a burst of growth (e.g. behind a long reader snapshot) is not kept forever.
_WAL_SIZE_LIMIT_BYTES = 64 * 1024 * 1024  # 67108864

# Rows per retention statement. Statement size on the writer connection is what
# starves the pipeline (the peak-finder rollup, 2026-09-21): keep each one well
# under the ~300 ms at which chunks begin to drop. Measured on nano-super
# (15 W, cold page cache, 27.7 GB DB: 20 M avg_windows, 2.2 M PSD blobs,
# 10 M detections): the largest chunk whose p99 statement time is under 100 ms
# for every retention statement is 250 (p99 detections 94 ms, blob null 38 ms,
# avg_windows 21 ms). At 500, detections p99 was 183 ms; at 1000, 529 ms.
# docs/debugging/2026-09-23_storage-budgeting-validation.md
RETENTION_CHUNK_ROWS = 250
# The blob-prune watermark is kept in the config table so a restart resumes the
# walk instead of rescanning all stats-only history (65 min for 20 M rows on
# nano-super). Saved at the end of each pass and every this many chunks
# (10,000 rows at 250) so an interrupted first pass resumes near where it
# stopped.
BLOB_PRUNE_MARK_CONFIG_KEY = "blob_prune_mark"
_BLOB_MARK_SAVE_EVERY_CHUNKS = 40
# The tuning configs present in avg_windows, kept by the pipeline's writer as
# a JSON list so the Dashboard's tuning filter does not need a DISTINCT scan of
# every window (3.4 s on the HCRO sensor).
AVG_CONFIGS_KEY = "avg_window_configs"
# Hourly detection counts (detection_hours). Counting a week of detections on
# demand took 61 s on the busiest HCRO sensor (3.9 M rows), so closed hours are
# counted once and kept. There is no backfill: COVERED_SINCE is the first hour
# counted (the hour the table started), FINALIZED_UNTIL the end of the last
# hour stored. Hours after it are counted live from detections.
DET_HOURS_SINCE_KEY = "detection_hours_since"
DET_HOURS_DONE_KEY = "detection_hours_done"
# The first hour counted in collection_hours (storage/collection.py).
COLLECTION_SINCE_KEY = "collection_hours_since"
# Tables row retention may delete from, and their time column.
_RETENTION_TABLES = {
    "avg_windows": "start_time",
    "detections": "start_time",
    "avg_minutes": "minute_start",
    "avg_tiers": "bucket_start",
}


def _cfg_order(c: tuple[float, float, float | None]) -> tuple[float, float, float]:
    """Sort key for tuning configs: center, rate, gain (None first)."""
    return (c[0], c[1], -math.inf if c[2] is None else c[2])


def _retention_cutoff(days: int) -> str:
    """Same naive-UTC ISO form prune_avg_psd_blobs has always compared with."""
    return (datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=days)).isoformat()


_INSERT_DETECTION_SQL = """INSERT OR IGNORE INTO detections
   (burst_id, start_time, stop_time, center_freq_hz, bandwidth_hz,
    peak_power_db, duration_ms, detection_timestamp,
    sdr_center_freq_hz, sample_rate_hz, lo_offset_hz, analog_bw_hz,
    gain_db, antenna, device_serial, peak_freq_hz, hs_run, peak_snr_db)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""

_UPSERT_AVG_MINUTE_SQL = """INSERT OR REPLACE INTO avg_minutes
    (minute_start, sdr_center_freq_hz, n, sample_rate_hz, gain_db,
     pwr_max, pwr_snr, pwr_avg, peak_max_time, peak_snr_time, peak_avg_time)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"""


def _detection_row(
    burst_id: str,
    start_time: datetime,
    stop_time: datetime,
    center_freq_hz: float,
    bandwidth_hz: float,
    peak_power_db: float,
    duration_ms: float,
    detection_timestamp: datetime,
    sdr_center_freq_hz: float | None = None,
    sample_rate_hz: float | None = None,
    lo_offset_hz: float | None = None,
    analog_bw_hz: float | None = None,
    gain_db: float | None = None,
    antenna: str | None = None,
    device_serial: str | None = None,
    peak_freq_hz: float = 0.0,
    hs_run: str | None = None,
    peak_snr_db: float | None = None,
) -> tuple[Any, ...]:
    return (
        burst_id,
        start_time.isoformat(),
        stop_time.isoformat(),
        center_freq_hz,
        bandwidth_hz,
        peak_power_db,
        duration_ms,
        detection_timestamp.isoformat(),
        sdr_center_freq_hz,
        sample_rate_hz,
        lo_offset_hz,
        analog_bw_hz,
        gain_db,
        antenna,
        device_serial,
        peak_freq_hz,
        hs_run,
        peak_snr_db,
    )


SCHEMA = """
CREATE TABLE IF NOT EXISTS detections (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    burst_id TEXT UNIQUE NOT NULL,
    start_time TEXT NOT NULL,
    stop_time TEXT NOT NULL,
    center_freq_hz REAL NOT NULL,
    bandwidth_hz REAL NOT NULL,
    peak_power_db REAL NOT NULL,
    duration_ms REAL NOT NULL,
    detection_timestamp TEXT NOT NULL,
    peak_freq_hz REAL,
    -- SDR capture context (how the radio was tuned when the burst was found).
    -- Distinct from center_freq_hz/bandwidth_hz above, which describe the burst
    -- signal itself. Nullable so pre-migration rows and uncalibrated paths work.
    sdr_center_freq_hz REAL,
    sample_rate_hz REAL,
    lo_offset_hz REAL,
    analog_bw_hz REAL,
    gain_db REAL,
    antenna TEXT,
    device_serial TEXT,
    created_at TEXT DEFAULT (datetime('now'))
);

-- High-sensitivity runs (pipeline/high_sensitivity.py): the newest 50, each
-- with its summary as JSON. Detections made in a run carry its id (hs_run).
CREATE TABLE IF NOT EXISTS hs_runs (
    id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    start REAL NOT NULL,
    "end" REAL NOT NULL,
    ended REAL,
    end_reason TEXT,
    threshold_db REAL NOT NULL,
    summary TEXT
);

CREATE TABLE IF NOT EXISTS config (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS stats (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    data TEXT NOT NULL,
    created_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS tone_checks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    tone_freq_hz REAL NOT NULL,
    sdr_center_freq_hz REAL NOT NULL,
    in_band INTEGER NOT NULL,
    tone_power_db REAL,
    noise_floor_db REAL,
    snr_db REAL,
    detected INTEGER NOT NULL,
    created_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS avg_windows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    start_time TEXT NOT NULL,
    duration_sec REAL NOT NULL,
    sdr_center_freq_hz REAL NOT NULL,
    sample_rate_hz REAL NOT NULL,
    gain_db REAL,
    num_bins INTEGER NOT NULL,
    freq_start_hz REAL NOT NULL,
    freq_step_hz REAL NOT NULL,
    pwr_avg REAL,
    pwr_max REAL,
    pwr_median REAL,
    pwr_std REAL,
    kurtosis REAL,
    interference INTEGER,
    -- Nullable so retention can evict the heavy PSD blob while keeping the
    -- cheap stats row permanently (see prune_avg_psd_blobs).
    psd_powers BLOB,
    violations BLOB,
    created_at TEXT DEFAULT (datetime('now'))
);

-- One row per recorded IQ capture file, so the Dashboard can highlight the
-- time spans where raw IQ is available and link straight to the capture.
-- start_time/stop_time bound the full recorded signal (pre-trigger pre-roll
-- included). filename is UNIQUE so re-inserting the same capture upserts.
CREATE TABLE IF NOT EXISTS iq_captures (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    filename TEXT NOT NULL UNIQUE,
    origin TEXT NOT NULL,
    start_time TEXT NOT NULL,
    stop_time TEXT NOT NULL,
    duration_sec REAL NOT NULL,
    sdr_center_freq_hz REAL,
    sample_rate_hz REAL,
    gain_db REAL,
    total_samples INTEGER,
    trigger_initiated INTEGER,
    created_at TEXT DEFAULT (datetime('now')),
    mean_power_db REAL,
    background_db REAL,
    priority INTEGER
);

-- One row per minute per centre frequency, summarising avg_windows so the
-- Dashboard's peak finder can rank a month of history without scanning
-- millions of rows (43k rows a month here against 5M there). Each metric
-- carries the start_time of the window that achieved it, so a chosen peak
-- opens on the real event rather than on a minute boundary. A minute is
-- always folded from all of its windows at once, so INSERT OR REPLACE is
-- exact rather than lossy. The primary key's implicit index serves the
-- range scan; no separate index is needed at this row count.
CREATE TABLE IF NOT EXISTS avg_minutes (
    minute_start TEXT NOT NULL,
    sdr_center_freq_hz REAL NOT NULL,
    n INTEGER NOT NULL,
    sample_rate_hz REAL,
    gain_db REAL,
    pwr_max REAL,
    pwr_snr REAL,
    pwr_avg REAL,
    peak_max_time TEXT,
    peak_snr_time TEXT,
    peak_avg_time TEXT,
    PRIMARY KEY (minute_start, sdr_center_freq_hz)
);

-- Stored averages of avg_windows over 10 s / 1 min / 10 min periods
-- (psd_tiers.py), one row per period and tuning, written as each period ends.
-- Sums and counts, so periods combine exactly; psd_mean is the per-bin mean
-- over the n_psd windows that had a PSD. Long Dashboard ranges read these
-- instead of every window. bucket_start (ISO) is for retention.
CREATE TABLE IF NOT EXISTS avg_tiers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    level_sec INTEGER NOT NULL,
    bucket_epoch REAL NOT NULL,
    bucket_start TEXT NOT NULL,
    sdr_center_freq_hz REAL NOT NULL,
    sample_rate_hz REAL NOT NULL,
    gain_db REAL,
    num_bins INTEGER NOT NULL,
    freq_start_hz REAL NOT NULL,
    freq_step_hz REAL NOT NULL,
    n INTEGER NOT NULL,
    n_psd INTEGER NOT NULL,
    sum_avg REAL NOT NULL,
    sum_median REAL NOT NULL,
    sum_std REAL NOT NULL,
    sum_kurtosis REAL NOT NULL,
    max_max REAL,
    min_avg REAL,
    psd_min REAL,
    psd_max REAL,
    psd_mean BLOB
);

-- Detections per closed hour (epoch seconds of the hour start), by rtl_433
-- model ('' when not decoded) and whether attribution was tried (an
-- attribution record exists). See DET_HOURS_SINCE_KEY.
CREATE TABLE IF NOT EXISTS detection_hours (
    hour INTEGER NOT NULL,
    model TEXT NOT NULL DEFAULT '',
    tried INTEGER NOT NULL DEFAULT 0,
    count INTEGER NOT NULL,
    PRIMARY KEY (hour, model, tried)
);

-- Raw IQ recorded, IQ deleted automatically and live RF time per UTC hour
-- (epoch seconds of the hour start), only ever added to. See
-- storage/collection.py and COLLECTION_SINCE_KEY. Not under retention.
CREATE TABLE IF NOT EXISTS collection_hours (
    hour INTEGER PRIMARY KEY,
    auto_captures INTEGER NOT NULL DEFAULT 0,
    manual_captures INTEGER NOT NULL DEFAULT 0,
    auto_bytes INTEGER NOT NULL DEFAULT 0,
    manual_bytes INTEGER NOT NULL DEFAULT 0,
    auto_seconds REAL NOT NULL DEFAULT 0,
    manual_seconds REAL NOT NULL DEFAULT 0,
    deleted_cap_captures INTEGER NOT NULL DEFAULT 0,
    deleted_cap_bytes INTEGER NOT NULL DEFAULT 0,
    deleted_space_captures INTEGER NOT NULL DEFAULT 0,
    deleted_space_bytes INTEGER NOT NULL DEFAULT 0,
    active_seconds REAL NOT NULL DEFAULT 0,
    scheduled_captures INTEGER NOT NULL DEFAULT 0,
    scheduled_bytes INTEGER NOT NULL DEFAULT 0,
    scheduled_seconds REAL NOT NULL DEFAULT 0
);

-- Scheduled IQ captures (schedules/model.py): the schedule as its JSON body,
-- and one row per run with its outcome. Deleted schedules keep their row
-- (deleted_ms set) so their runs stay readable.
CREATE TABLE IF NOT EXISTS schedules (
    id TEXT PRIMARY KEY,
    body TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    deleted_ms INTEGER
);

CREATE TABLE IF NOT EXISTS schedule_runs (
    schedule_id TEXT NOT NULL,
    run INTEGER NOT NULL,
    status TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    filename TEXT,
    reason TEXT,
    info TEXT,
    PRIMARY KEY (schedule_id, run)
);

CREATE INDEX IF NOT EXISTS idx_detections_time ON detections(start_time);
CREATE INDEX IF NOT EXISTS idx_detections_freq ON detections(center_freq_hz);
CREATE INDEX IF NOT EXISTS idx_stats_time ON stats(timestamp);
CREATE INDEX IF NOT EXISTS idx_tone_checks_time ON tone_checks(timestamp);
CREATE INDEX IF NOT EXISTS idx_iq_captures_time ON iq_captures(start_time);
CREATE INDEX IF NOT EXISTS idx_avg_windows_time ON avg_windows(start_time);
CREATE INDEX IF NOT EXISTS idx_avg_windows_center_time
    ON avg_windows(sdr_center_freq_hz, start_time);
CREATE INDEX IF NOT EXISTS idx_avg_tiers_level_time ON avg_tiers(level_sec, bucket_epoch);
CREATE INDEX IF NOT EXISTS idx_avg_tiers_start ON avg_tiers(bucket_start);
"""

# Columns added after the original detections schema (SDR capture-context
# fields, plus peak_freq_hz). Existing databases predate them, so connect()
# adds any that are missing via ALTER TABLE (SQLite has no
# "ADD COLUMN IF NOT EXISTS").
_DETECTION_SDR_COLUMNS: dict[str, str] = {
    "sdr_center_freq_hz": "REAL",
    "sample_rate_hz": "REAL",
    "lo_offset_hz": "REAL",
    "analog_bw_hz": "REAL",
    "gain_db": "REAL",
    "antenna": "TEXT",
    "device_serial": "TEXT",
    "peak_freq_hz": "REAL",
}

# rtl_433 burst-attribution columns: which device model / protocol (if any)
# rtl_433 decoded from a burst's IQ, plus the raw decode payload. Nullable,
# since most detections are never attempted or never decode.
_DETECTION_ATTRIBUTION_COLUMNS: dict[str, str] = {
    "model": "TEXT",
    "protocol_id": "INTEGER",
    "attribution": "TEXT",
}

# The high-sensitivity run a detection was made in (NULL: routine).
_DETECTION_HS_COLUMNS: dict[str, str] = {"hs_run": "TEXT"}

# Peak power over the detector's per-bin noise floor at the peak bin, dB.
_DETECTION_SNR_COLUMNS: dict[str, str] = {"peak_snr_db": "REAL"}

# The id OpenZMS DST gave the window's observation (NULL: not submitted, or
# not accepted). Burst annotations are posted against it.
_AVG_WINDOW_ZMS_COLUMNS: dict[str, str] = {"observation_id": "TEXT"}

# High-sensitivity run summaries kept.
HS_RUNS_KEPT = 50


# Scheduled-capture columns, added to collection_hours after its first
# release; connect() adds any that are missing.
_COLLECTION_SCHEDULED_COLUMNS: dict[str, str] = {
    "scheduled_captures": "INTEGER NOT NULL DEFAULT 0",
    "scheduled_bytes": "INTEGER NOT NULL DEFAULT 0",
    "scheduled_seconds": "REAL NOT NULL DEFAULT 0",
}

# Capture-priority columns, added after the original iq_captures schema: the
# capture's mean power, the background it was compared with, and whether it
# was kept as priority (see storage/priority.py). They outlive the files, so an
# evicted capture still shows why it mattered.
_IQ_CAPTURE_PRIORITY_COLUMNS: dict[str, str] = {
    "mean_power_db": "REAL",
    "background_db": "REAL",
    "priority": "INTEGER",
}


def _utc_iso(dt: datetime) -> str:
    """ISO string for comparing against stored start_time (aware UTC, +00:00).

    Aware datetimes are converted to UTC so an offset like +02:00 cannot skew
    the string comparison. Naive ones pass through unchanged, as before, since
    they only ever meet naive-stored rows (tests, pre-UTC data).
    """
    if dt.tzinfo is None:
        return dt.isoformat()
    return dt.astimezone(timezone.utc).isoformat()


def _nice_bin_width(span: float) -> float:
    """Pick a human-friendly bin width (1/2/5 x 10^k ms) targeting ~20 bins.

    Floored at 0.5 ms so a tiny or zero range still yields a usable width.
    """
    raw = span / 20.0
    if raw <= 0:
        return 0.5
    exp = math.floor(math.log10(raw))
    base = 10.0**exp
    frac = raw / base
    if frac <= 1:
        nice = 1.0
    elif frac <= 2:
        nice = 2.0
    elif frac <= 5:
        nice = 5.0
    else:
        nice = 10.0
    return max(0.5, nice * base)


class WindowStatsRow(NamedTuple):
    """One averaged window's stats, as the rf-db writer reads them."""

    id: int
    start_time: datetime
    duration_sec: float
    sdr_center_freq_hz: float
    sample_rate_hz: float
    gain_db: float | None
    pwr_avg: float | None
    pwr_max: float | None
    pwr_median: float | None
    pwr_std: float | None
    kurtosis: float | None


def _is_lock_error(exc: sqlite3.OperationalError) -> bool:
    text = str(exc).lower()
    return "locked" in text or "busy" in text


class _FetchedCursor:
    """A cursor whose rows were all read in the call that ran the statement."""

    def __init__(self, rows: list[Any], description: Any) -> None:
        self._rows = rows
        self._next = 0
        self.description = description

    async def fetchone(self) -> Any:
        if self._next >= len(self._rows):
            return None
        row = self._rows[self._next]
        self._next += 1
        return row

    async def fetchmany(self, size: int = 1) -> list[Any]:
        rows = self._rows[self._next : self._next + size]
        self._next += len(rows)
        return rows

    async def fetchall(self) -> list[Any]:
        rows = self._rows[self._next :]
        self._next = len(self._rows)
        return rows

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> _FetchedCursor:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None


class _FetchedResult:
    """What ``execute`` returns: awaitable, or ``async with`` for the cursor."""

    def __init__(self, run: Any) -> None:
        self._run = run

    def __await__(self) -> Any:
        return self._run().__await__()

    async def __aenter__(self) -> _FetchedCursor:
        cursor: _FetchedCursor = await self._run()
        return cursor

    async def __aexit__(self, *exc: object) -> None:
        return None


class _ReadConnection:
    """The web reader's connection: each ``execute`` runs the statement and
    reads every row in one worker call, so no statement stays open between
    calls. A cursor left open between execute and fetch keeps the reader's
    read transaction, and its WAL snapshot, until that fetch reaches the
    front of the reader's queue; with a backlog of Dashboard and fleet reads
    there was always one open, the WAL could not be checkpointed past it and
    grew to 14 GB (docs/debugging/2026-11-16_web-read-backlog-wal-pin.md).
    Every read path fetches its whole result, so nothing streams."""

    def __init__(self, conn: aiosqlite.Connection) -> None:
        self._inner = conn

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    @property
    def row_factory(self) -> Any:
        return self._inner.row_factory

    @row_factory.setter
    def row_factory(self, factory: Any) -> None:
        self._inner.row_factory = factory

    def execute(self, sql: str, parameters: Any = None) -> _FetchedResult:
        inner = self._inner

        def run() -> tuple[list[Any], Any]:
            cursor = inner._conn.execute(sql, parameters if parameters is not None else ())
            try:
                return cursor.fetchall(), cursor.description
            finally:
                cursor.close()

        async def fetched() -> _FetchedCursor:
            rows, description = await inner._execute(run)  # type: ignore[no-untyped-call,unused-ignore]
            return _FetchedCursor(rows, description)

        return _FetchedResult(fetched)


class SensorDatabase:
    """Async SQLite database for local sensor state."""

    def __init__(self, db_path: str, *, read_only: bool = False, psd_tiers: bool = False) -> None:
        self._db_path = db_path
        self._read_only = read_only
        # The pipeline's writer keeps the avg_tiers running sums (psd_tiers.py)
        # as it stores windows. Other connections (readers, tools) do not.
        self._tiers = TierAccumulator() if psd_tiers and not read_only else None
        self._tier_coverage_set: set[int] = set()
        # Tuning configs seen by this writer (with psd_tiers), saved under
        # AVG_CONFIGS_KEY once seeded from the table.
        self._configs: set[tuple[float, float, float | None]] = set()
        self._configs_seeded = False
        self._configs_task: asyncio.Task[None] | None = None
        self._db: aiosqlite.Connection | None = None
        self._write_timeout = _DB_WRITE_TIMEOUT_SEC
        self._reconnect_lock = asyncio.Lock()
        # Background closes of abandoned connections (kept so they are not GC'd).
        self._corpse_closes: set[asyncio.Task[None]] = set()
        # (start_time, rowid) up to which every avg_windows blob is known to be
        # pruned, so each hourly pass resumes instead of rescanning history.
        self._blob_prune_mark: tuple[str, int] = ("", 0)
        # Loaded from the config table on the first pass in this process.
        self._blob_prune_mark_loaded = False
        self._blob_prune_mark_saved: tuple[str, int] = ("", 0)

    @property
    def read_only(self) -> bool:
        """True for the web layer's reader: query_only, no schema/migrations."""
        return self._read_only

    async def _reconnect(self, expect: aiosqlite.Connection | None) -> None:
        """Abandon a connection whose write stuck, and open a fresh one.

        The corpse is not awaited: closing it waits for its worker thread,
        which is the thing that is stuck. WAL locks are tracked per-process
        via the shared wal-index, so the corpse cannot corrupt the fresh
        connection; a write attempted while the corpse still holds the WAL
        write lock fails fast (busy_timeout) instead of hanging. Serialized
        so concurrent stuck writers reconnect once.

        Its close is still queued, in the background: the timed-out write
        stays queued on the corpse and runs once the stall clears, opening a
        transaction nobody commits. Without the close that held the write
        lock for good and every later write failed with "database is
        locked" (W230, 2026-11-05;
        docs/debugging/2026-11-06_w230-db-locked-after-stuck-write.md).
        The close runs after it and rolls it back; the retry on the fresh
        connection already wrote that row.
        """
        async with self._reconnect_lock:
            if self._db is not expect:
                return  # another coroutine already reconnected
            self._db = None
            if expect is not None:
                task = asyncio.ensure_future(self._close_corpse(expect))
                self._corpse_closes.add(task)
                task.add_done_callback(self._corpse_closes.discard)
            conn = await aiosqlite.connect(self._db_path)
            await self._configure_writer(conn)
            self._db = conn
            logger.error("Database reconnected after stuck write")

    @staticmethod
    async def _close_corpse(corpse: aiosqlite.Connection) -> None:
        try:
            await corpse.close()
        except Exception:
            logger.exception("Closing an abandoned database connection failed")
        else:
            logger.warning("Abandoned database connection closed; its write lock is released")

    async def _configure_writer(self, conn: aiosqlite.Connection) -> None:
        """Journal/sync pragmas for a writer connection (connect and reconnect)."""
        async with conn.execute("PRAGMA journal_mode=WAL") as cur:
            row = await cur.fetchone()
        mode = str(row[0]).lower() if row else ""
        if mode != "wal":
            logger.error(
                "SQLite journal_mode is %r, not WAL, for %s. The web layer's read-only "
                "connection and the pipeline writer need WAL to run concurrently: "
                "without it a long web read blocks pipeline writes with "
                "'database is locked'.",
                mode,
                self._db_path,
            )
        await conn.execute(f"PRAGMA journal_size_limit={_WAL_SIZE_LIMIT_BYTES}")
        await conn.execute("PRAGMA synchronous=NORMAL")
        await conn.execute("PRAGMA busy_timeout=2000")
        # Ubuntu's SQLite is built with SECURE_DELETE on, so every freed page is
        # also overwritten with zeros. Nulling PSD blobs with it on stalled this
        # writer 10 to 30 s in 4 of 4 runs on nano-super; with it off, 2 of 2
        # ran with no statement over 200 ms. Spectrum data is not sensitive.
        # docs/debugging/2026-09-23_storage-budgeting-validation.md, section 4.5
        await conn.execute("PRAGMA secure_delete=OFF")

    @staticmethod
    def _guarded_write(fn: Any) -> Any:
        """Wrap a write method: time out a stuck write, reconnect, retry once.

        Without the timeout a device hiccup wedges the writer permanently
        (see module docstring). The retry on the fresh connection is bounded
        by the same write timeout so it cannot hang forever either: while the
        hiccup persists it fails fast via busy_timeout and the exception
        propagates to the caller (which logs and continues), so the pipeline
        keeps running and recovers on its own.

        A write that fails on a lock is rolled back: sqlite3 sent its implicit
        BEGIN before the statement, and a connection left in that transaction
        pins its first read's snapshot. Once another connection commits, every
        later write on it fails with "database is locked" for good
        (docs/debugging/2026-11-16_web-read-backlog-wal-pin.md). A lock error
        means this connection holds no write lock, so no other caller's
        uncommitted rows are in that transaction.
        """

        async def attempt(self: SensorDatabase, *args: Any, **kwargs: Any) -> Any:
            conn = self._db
            try:
                # wait_for (not asyncio.timeout): the Jetson runs Python 3.10.
                return await asyncio.wait_for(
                    fn(self, *args, **kwargs), timeout=self._write_timeout
                )
            except sqlite3.OperationalError as exc:
                if conn is not None and _is_lock_error(exc):
                    with contextlib.suppress(Exception):
                        await asyncio.wait_for(conn.rollback(), timeout=self._write_timeout)
                raise

        @functools.wraps(fn)
        async def wrapper(self: SensorDatabase, *args: Any, **kwargs: Any) -> Any:
            conn = self._db
            try:
                return await attempt(self, *args, **kwargs)
            except asyncio.TimeoutError:  # noqa: UP041 — NOT the builtin on 3.10
                logger.error(
                    "DB write %s stuck >%.0fs — abandoning connection",
                    fn.__name__,
                    self._write_timeout,
                )
            await asyncio.wait_for(self._reconnect(expect=conn), timeout=self._write_timeout)
            return await attempt(self, *args, **kwargs)

        return wrapper

    async def connect(self) -> None:
        Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        if self._read_only:
            # Web-layer reader (spec Cut 3b): its own connection and worker
            # thread, so long Dashboard reads never queue pipeline writes. WAL
            # (set by the writer) gives concurrent read/write. query_only makes
            # any accidental write fail instead of contending with the pipeline.
            # The writer must connect first: it owns schema and migrations.
            conn = await aiosqlite.connect(self._db_path)
            await conn.execute("PRAGMA busy_timeout=2000")
            await conn.execute("PRAGMA query_only=ON")
            # Typed as the aiosqlite connection it forwards to.
            self._db = cast("aiosqlite.Connection", _ReadConnection(conn))
            logger.info("Database connected read-only: %s", self._db_path)
            return
        self._db = await aiosqlite.connect(self._db_path)
        await self._configure_writer(self._db)
        await self._db.executescript(SCHEMA)
        await self._migrate_detection_columns()
        await self._migrate_iq_capture_columns()
        await self._migrate_collection_columns()
        await self._migrate_avg_windows_psd_nullable()
        # After the rebuild above, whose column list predates these.
        await self._migrate_avg_windows_columns()
        # Created after migration: on a pre-existing DB the indexed column is
        # added by the migration above, so this can't run inside SCHEMA.
        await self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_detections_sdr_center ON detections(sdr_center_freq_hz)"
        )
        await self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_detections_hs_run ON detections(hs_run) "
            "WHERE hs_run IS NOT NULL"
        )
        # Partial: only decoded rows, so the Detections page's model dropdown
        # (SELECT DISTINCT model) reads a small index instead of the table.
        await self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_detections_model ON detections(model) "
            "WHERE model IS NOT NULL AND model != ''"
        )
        await self._db.commit()
        if self._tiers is not None:
            self._configs_task = asyncio.create_task(self._seed_configs())
        logger.info("Database connected: %s", self._db_path)

    async def _migrate_detection_columns(self) -> None:
        """Add SDR capture-context and attribution columns to an existing
        detections table.

        Fresh databases get these from SCHEMA; older ones are upgraded in place
        so their pre-existing rows keep working (the new columns read as NULL).
        """
        assert self._db is not None
        async with self._db.execute("PRAGMA table_info(detections)") as cursor:
            existing = {row[1] for row in await cursor.fetchall()}
        for column, col_type in {
            **_DETECTION_SDR_COLUMNS,
            **_DETECTION_ATTRIBUTION_COLUMNS,
            **_DETECTION_HS_COLUMNS,
            **_DETECTION_SNR_COLUMNS,
        }.items():
            if column not in existing:
                await self._db.execute(f"ALTER TABLE detections ADD COLUMN {column} {col_type}")
                logger.info("Migrated detections: added column %s", column)

    async def _migrate_iq_capture_columns(self) -> None:
        """Add the capture-priority columns to an existing iq_captures table
        (older rows read them as NULL)."""
        assert self._db is not None
        async with self._db.execute("PRAGMA table_info(iq_captures)") as cursor:
            existing = {row[1] for row in await cursor.fetchall()}
        for column, col_type in _IQ_CAPTURE_PRIORITY_COLUMNS.items():
            if column not in existing:
                await self._db.execute(f"ALTER TABLE iq_captures ADD COLUMN {column} {col_type}")
                logger.info("Migrated iq_captures: added column %s", column)

    async def _migrate_collection_columns(self) -> None:
        """Add the scheduled-capture columns to an existing collection_hours
        table (older hours read them as 0)."""
        assert self._db is not None
        async with self._db.execute("PRAGMA table_info(collection_hours)") as cursor:
            existing = {row[1] for row in await cursor.fetchall()}
        for column, col_type in _COLLECTION_SCHEDULED_COLUMNS.items():
            if column not in existing:
                await self._db.execute(
                    f"ALTER TABLE collection_hours ADD COLUMN {column} {col_type}"
                )
                logger.info("Migrated collection_hours: added column %s", column)

    async def _migrate_avg_windows_columns(self) -> None:
        """Add the columns avg_windows gained after its original schema."""
        assert self._db is not None
        async with self._db.execute("PRAGMA table_info(avg_windows)") as cursor:
            existing = {row[1] for row in await cursor.fetchall()}
        for column, col_type in _AVG_WINDOW_ZMS_COLUMNS.items():
            if column not in existing:
                await self._db.execute(f"ALTER TABLE avg_windows ADD COLUMN {column} {col_type}")
                logger.info("Migrated avg_windows: added column %s", column)

    async def _migrate_avg_windows_psd_nullable(self) -> None:
        """Make avg_windows.psd_powers nullable on DBs created with NOT NULL.

        Retention evicts the heavy PSD blob by setting it to NULL (keeping the
        cheap stats row forever), which a NOT NULL column forbids. SQLite cannot
        drop a NOT NULL constraint in place, so the table is rebuilt -- data is
        copied, the old table dropped, the new one renamed, indexes recreated.
        Fresh databases already get the nullable column from SCHEMA.
        """
        assert self._db is not None
        async with self._db.execute("PRAGMA table_info(avg_windows)") as cursor:
            columns = {row[1]: row for row in await cursor.fetchall()}
        psd = columns.get("psd_powers")
        if psd is None or psd[3] == 0:  # missing (fresh DB) or already nullable
            return
        await self._db.execute("BEGIN")
        try:
            await self._db.execute(
                """CREATE TABLE avg_windows_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    start_time TEXT NOT NULL,
                    duration_sec REAL NOT NULL,
                    sdr_center_freq_hz REAL NOT NULL,
                    sample_rate_hz REAL NOT NULL,
                    gain_db REAL,
                    num_bins INTEGER NOT NULL,
                    freq_start_hz REAL NOT NULL,
                    freq_step_hz REAL NOT NULL,
                    pwr_avg REAL,
                    pwr_max REAL,
                    pwr_median REAL,
                    pwr_std REAL,
                    kurtosis REAL,
                    interference INTEGER,
                    psd_powers BLOB,
                    violations BLOB,
                    created_at TEXT DEFAULT (datetime('now'))
                )"""
            )
            await self._db.execute(
                """INSERT INTO avg_windows_new
                   (id, start_time, duration_sec, sdr_center_freq_hz, sample_rate_hz,
                    gain_db, num_bins, freq_start_hz, freq_step_hz, pwr_avg, pwr_max,
                    pwr_median, pwr_std, kurtosis, interference, psd_powers, violations,
                    created_at)
                   SELECT id, start_time, duration_sec, sdr_center_freq_hz, sample_rate_hz,
                          gain_db, num_bins, freq_start_hz, freq_step_hz, pwr_avg, pwr_max,
                          pwr_median, pwr_std, kurtosis, interference, psd_powers, violations,
                          created_at
                   FROM avg_windows"""
            )
            await self._db.execute("DROP TABLE avg_windows")
            await self._db.execute("ALTER TABLE avg_windows_new RENAME TO avg_windows")
            await self._db.execute(
                "CREATE INDEX IF NOT EXISTS idx_avg_windows_time ON avg_windows(start_time)"
            )
            await self._db.execute(
                "CREATE INDEX IF NOT EXISTS idx_avg_windows_center_time "
                "ON avg_windows(sdr_center_freq_hz, start_time)"
            )
            await self._db.commit()
            logger.info("Migrated avg_windows: psd_powers is now nullable")
        except Exception:
            await self._db.rollback()
            raise

    async def close(self) -> None:
        if self._configs_task is not None:
            self._configs_task.cancel()
            with contextlib.suppress(BaseException):
                await self._configs_task
        if self._db and self._tiers is not None:
            # The open periods, partial: the next run merges the rest of each
            # period into its row.
            try:
                await self._store_tier_rows(self._tiers.drain())
            except Exception:
                logger.exception("Storing the open avg_tiers periods at close failed")
        if self._db:
            await self._db.close()

    @_guarded_write
    async def insert_detection(
        self,
        burst_id: str,
        start_time: datetime,
        stop_time: datetime,
        center_freq_hz: float,
        bandwidth_hz: float,
        peak_power_db: float,
        duration_ms: float,
        detection_timestamp: datetime,
        sdr_center_freq_hz: float | None = None,
        sample_rate_hz: float | None = None,
        lo_offset_hz: float | None = None,
        analog_bw_hz: float | None = None,
        gain_db: float | None = None,
        antenna: str | None = None,
        device_serial: str | None = None,
        peak_freq_hz: float = 0.0,
    ) -> None:
        assert self._db is not None
        await self._db.execute(
            _INSERT_DETECTION_SQL,
            _detection_row(
                burst_id,
                start_time,
                stop_time,
                center_freq_hz,
                bandwidth_hz,
                peak_power_db,
                duration_ms,
                detection_timestamp,
                sdr_center_freq_hz,
                sample_rate_hz,
                lo_offset_hz,
                analog_bw_hz,
                gain_db,
                antenna,
                device_serial,
                peak_freq_hz,
            ),
        )
        await self._db.commit()

    @_guarded_write
    async def update_detection_attribution(
        self,
        *,
        burst_id: str,
        model: str | None,
        protocol_id: int | None,
        attribution: str,
    ) -> int:
        """Merge an rtl_433 result onto an existing detection. No-op if the
        burst_id is absent (e.g. pruned). Returns the number of rows updated
        (0 or 1), so a caller can retry when the detection row is not there yet."""
        assert self._db is not None
        cursor = await self._db.execute(
            "UPDATE detections SET model = ?, protocol_id = ?, attribution = ? WHERE burst_id = ?",
            (model, protocol_id, attribution, burst_id),
        )
        await self._db.commit()
        return int(cursor.rowcount)

    @_guarded_write
    async def insert_detections(self, detections: Sequence[Mapping[str, Any]]) -> int:
        """Insert many detections with one executemany and one commit.

        The pipeline persists a whole drain's bursts in one call: one trip
        through the connection's worker queue instead of two per burst.
        """
        if not detections:
            return 0
        assert self._db is not None
        await self._db.executemany(_INSERT_DETECTION_SQL, [_detection_row(**d) for d in detections])
        await self._db.commit()
        return len(detections)

    @_guarded_write
    async def insert_tone_check(
        self,
        *,
        timestamp: datetime,
        tone_freq_hz: float,
        sdr_center_freq_hz: float,
        in_band: bool,
        tone_power_db: float | None,
        noise_floor_db: float | None,
        snr_db: float | None,
        detected: bool,
    ) -> None:
        """Record one tone-check result (one averaging interval)."""
        assert self._db is not None
        await self._db.execute(
            """INSERT INTO tone_checks
               (timestamp, tone_freq_hz, sdr_center_freq_hz, in_band,
                tone_power_db, noise_floor_db, snr_db, detected)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                timestamp.isoformat(),
                tone_freq_hz,
                sdr_center_freq_hz,
                int(in_band),
                tone_power_db,
                noise_floor_db,
                snr_db,
                int(detected),
            ),
        )
        await self._db.commit()

    async def query_tone_checks(self, limit: int = 200) -> list[dict[str, Any]]:
        """Recent tone-check results, newest first."""
        assert self._db is not None
        self._db.row_factory = aiosqlite.Row
        async with self._db.execute(
            """SELECT timestamp, tone_freq_hz, sdr_center_freq_hz, in_band,
                      tone_power_db, noise_floor_db, snr_db, detected
               FROM tone_checks ORDER BY id DESC LIMIT ?""",
            (limit,),
        ) as cursor:
            rows = await cursor.fetchall()
        return [dict(r) for r in rows]

    async def insert_avg_window(self, **window: Any) -> None:
        """Persist one DURATION_SEC-averaged window (see _insert_avg_window_row)
        and add it to the avg_tiers running sums. The sums are kept outside the
        guarded write, whose retry would otherwise count the window twice."""
        await self._insert_avg_window_row(**window)
        if self._tiers is None:
            return
        try:
            await self._note_config(window)
        except Exception:
            logger.exception("Saving the avg_window tuning configs failed")
        try:
            await self._add_to_tiers(window)
        except Exception:
            logger.exception("avg_tiers update failed; the Dashboard falls back to raw windows")

    async def _note_config(self, w: Mapping[str, Any]) -> None:
        cfg = (
            float(w["sdr_center_freq_hz"]),
            float(w["sample_rate_hz"]),
            None if w.get("gain_db") is None else float(w["gain_db"]),
        )
        if cfg in self._configs:
            return
        self._configs.add(cfg)
        if self._configs_seeded:
            await self._save_configs()

    async def _save_configs(self) -> None:
        await self.set_config(AVG_CONFIGS_KEY, json.dumps(sorted(self._configs, key=_cfg_order)))

    async def _seed_configs(self) -> None:
        """Seed the tuning-config list once from the table, on a separate
        connection so the scan never holds up the pipeline's writes."""
        try:
            raw = await self.get_config(AVG_CONFIGS_KEY)
            if raw is None:
                conn = await aiosqlite.connect(self._db_path)
                try:
                    await conn.execute("PRAGMA query_only=ON")
                    rows = await conn.execute_fetchall(
                        "SELECT DISTINCT sdr_center_freq_hz, sample_rate_hz, gain_db "
                        "FROM avg_windows WHERE sdr_center_freq_hz IS NOT NULL"
                    )
                finally:
                    await conn.close()
            else:
                rows = json.loads(raw)
            for r in rows:
                self._configs.add((float(r[0]), float(r[1]), None if r[2] is None else float(r[2])))
            self._configs_seeded = True
            await self._save_configs()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Seeding the avg_window tuning configs failed")

    async def _add_to_tiers(self, w: Mapping[str, Any]) -> None:
        assert self._tiers is not None
        start: datetime = w["start_time"]
        epoch = start.timestamp()
        for level in self._tiers.tiers:
            if level not in self._tier_coverage_set:
                self._tier_coverage_set.add(level)
                key = COVERAGE_KEY.format(level)
                if await self.get_config(key) is None:
                    # Complete from the first whole period from now on.
                    await self.set_config(key, repr(math.ceil(epoch / level) * level))
        powers = w.get("powers")
        done = self._tiers.add(
            epoch=epoch,
            tuning=Tuning(
                float(w["sdr_center_freq_hz"]),
                float(w["sample_rate_hz"]),
                None if w.get("gain_db") is None else float(w["gain_db"]),
                int(w["num_bins"]),
                float(w["freq_start_hz"]),
                float(w["freq_step_hz"]),
            ),
            pwr_avg=float(w["pwr_avg"]),
            pwr_max=None if w.get("pwr_max") is None else float(w["pwr_max"]),
            pwr_median=float(w["pwr_median"]),
            pwr_std=float(w["pwr_std"]),
            kurtosis=float(w["kurtosis"]),
            powers=None if powers is None else np.asarray(powers, dtype=np.float32),
        )
        if done:
            await self._store_tier_rows(done)

    @_guarded_write
    async def _store_tier_rows(self, rows: Sequence[TierRow]) -> None:
        """Write finished (or, at close, partial) tier rows. A row already
        stored for the same period and tuning (a period split by a restart) is
        merged with the new one."""
        assert self._db is not None
        for row in rows:
            t = row.tuning
            async with self._db.execute(
                "SELECT id, n, n_psd, sum_avg, sum_median, sum_std, sum_kurtosis, max_max, "
                "min_avg, psd_min, psd_max, psd_mean FROM avg_tiers WHERE level_sec = ? "
                "AND bucket_epoch = ? AND sdr_center_freq_hz = ? AND sample_rate_hz = ? "
                "AND gain_db IS ? AND num_bins = ?",
                (row.level_sec, row.bucket_epoch, t[0], t[1], t[2], t[3]),
            ) as cur:
                old = await cur.fetchone()
            if old is not None:
                prev = TierRow(row.level_sec, row.bucket_epoch, t)
                (
                    _id,
                    prev.n,
                    prev.n_psd,
                    prev.sum_avg,
                    prev.sum_median,
                    prev.sum_std,
                    prev.sum_kurtosis,
                    prev.max_max,
                    prev.min_avg,
                    prev.psd_min,
                    prev.psd_max,
                    blob,
                ) = old
                if blob is not None and prev.n_psd:
                    prev.psd_sum = np.frombuffer(blob, dtype="<f4").astype(np.float64) * prev.n_psd
                prev.merge(row)
                row = prev
                await self._db.execute("DELETE FROM avg_tiers WHERE id = ?", (_id,))
            mean = row.psd_mean()
            await self._db.execute(
                """INSERT INTO avg_tiers
                   (level_sec, bucket_epoch, bucket_start, sdr_center_freq_hz,
                    sample_rate_hz, gain_db, num_bins, freq_start_hz, freq_step_hz,
                    n, n_psd, sum_avg, sum_median, sum_std, sum_kurtosis, max_max,
                    min_avg, psd_min, psd_max, psd_mean)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    row.level_sec,
                    row.bucket_epoch,
                    datetime.fromtimestamp(row.bucket_epoch, tz=timezone.utc)
                    .replace(tzinfo=None)
                    .isoformat(),
                    *t,
                    row.n,
                    row.n_psd,
                    row.sum_avg,
                    row.sum_median,
                    row.sum_std,
                    row.sum_kurtosis,
                    row.max_max,
                    row.min_avg,
                    row.psd_min,
                    row.psd_max,
                    None if mean is None else mean.astype("<f4").tobytes(),
                ),
            )
        await self._db.commit()

    @_guarded_write
    async def _insert_avg_window_row(
        self,
        *,
        start_time: datetime,
        duration_sec: float,
        sdr_center_freq_hz: float,
        sample_rate_hz: float,
        gain_db: float | None,
        num_bins: int,
        freq_start_hz: float,
        freq_step_hz: float,
        pwr_avg: float,
        pwr_max: float,
        pwr_median: float,
        pwr_std: float,
        kurtosis: float,
        powers: list[float] | None,
        interference: bool | None = None,
        violations: bytes | None = None,
    ) -> None:
        """Persist one DURATION_SEC-averaged window. ``powers`` is stored as a
        little-endian float32 BLOB (raw dBFS)."""
        assert self._db is not None
        # None (storage step 4) keeps the stats row but stores no PSD blob.
        psd_blob = None if powers is None else np.asarray(powers, dtype="<f4").tobytes()
        await self._db.execute(
            """INSERT INTO avg_windows
               (start_time, duration_sec, sdr_center_freq_hz, sample_rate_hz,
                gain_db, num_bins, freq_start_hz, freq_step_hz, pwr_avg, pwr_max,
                pwr_median, pwr_std, kurtosis, interference, psd_powers, violations)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                start_time.isoformat(),
                duration_sec,
                sdr_center_freq_hz,
                sample_rate_hz,
                gain_db,
                num_bins,
                freq_start_hz,
                freq_step_hz,
                pwr_avg,
                pwr_max,
                pwr_median,
                pwr_std,
                kurtosis,
                None if interference is None else int(interference),
                psd_blob,
                violations,
            ),
        )
        await self._db.commit()

    @_guarded_write
    async def set_avg_window_observation_id(
        self, *, start_time: datetime, sdr_center_freq_hz: float, observation_id: str
    ) -> int:
        """Record the OpenZMS observation id on a stored window. Returns the
        number of rows updated (0 when the window was not stored)."""
        assert self._db is not None
        cursor = await self._db.execute(
            "UPDATE avg_windows SET observation_id = ? "
            "WHERE start_time = ? AND sdr_center_freq_hz = ?",
            (observation_id, start_time.isoformat(), sdr_center_freq_hz),
        )
        await self._db.commit()
        return int(cursor.rowcount)

    @_guarded_write
    async def insert_iq_capture(
        self,
        *,
        filename: str,
        origin: str,
        start_time: datetime,
        stop_time: datetime,
        duration_sec: float,
        sdr_center_freq_hz: float | None,
        sample_rate_hz: float | None,
        gain_db: float | None,
        total_samples: int | None,
        trigger_initiated: bool,
        mean_power_db: float | None = None,
        background_db: float | None = None,
        priority: bool = False,
    ) -> None:
        """Record one IQ capture file's span so the Dashboard can highlight it.

        Upserts on ``filename`` (INSERT OR REPLACE), so re-finalizing or a
        rename-driven re-insert never duplicates a capture. ``start_time`` /
        ``stop_time`` bound the full recorded signal (pre-trigger pre-roll
        included), matching the .sc16/.json.
        """
        assert self._db is not None
        await self._db.execute(
            """INSERT OR REPLACE INTO iq_captures
               (filename, origin, start_time, stop_time, duration_sec,
                sdr_center_freq_hz, sample_rate_hz, gain_db, total_samples,
                trigger_initiated, mean_power_db, background_db, priority)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                filename,
                origin,
                start_time.isoformat(),
                stop_time.isoformat(),
                duration_sec,
                sdr_center_freq_hz,
                sample_rate_hz,
                gain_db,
                total_samples,
                int(trigger_initiated),
                mean_power_db,
                background_db,
                int(priority),
            ),
        )
        await self._db.commit()

    @_guarded_write
    async def update_iq_capture_span(
        self, filename: str, *, stop_time: datetime, duration_sec: float, total_samples: int
    ) -> None:
        """Bring a capture's row up to its file when its writer finished after
        finalize had written the row (an abandoned writer that exited later)."""
        assert self._db is not None
        await self._db.execute(
            "UPDATE iq_captures SET stop_time = ?, duration_sec = ?, total_samples = ? "
            "WHERE filename = ?",
            (stop_time.isoformat(), duration_sec, total_samples, filename),
        )
        await self._db.commit()

    @_guarded_write
    async def mark_iq_captures_priority(self, filenames: list[str]) -> None:
        """Set the priority flag on captures promoted after their insert (ones
        recorded just before a priority capture)."""
        assert self._db is not None
        if not filenames:
            return
        await self._db.executemany(
            "UPDATE iq_captures SET priority = 1 WHERE filename = ?",
            [(f,) for f in filenames],
        )
        await self._db.commit()

    async def query_iq_captures(
        self,
        *,
        since: datetime,
        until: datetime,
        sdr_center_freq: float | None = None,
        sample_rate: float | None = None,
        gain: float | None = None,
        limit: int = 20000,
    ) -> list[dict[str, Any]]:
        """IQ captures overlapping [since, until), scoped by tuning config.

        A capture overlaps the range when it starts before ``until`` and stops
        after ``since`` (so a capture straddling either edge is included). The
        tuning filter mirrors the averaged/detection queries so the Dashboard's
        highlights match the stats and detections drawn on the same plot.

        Rows come back newest-first and the cap is high enough to cover a full
        busy day; if a window ever exceeds it, the oldest captures drop rather
        than the newest, so a wide (e.g. 24 h) view never silently loses its
        most recent highlights.
        """
        assert self._db is not None
        where = "WHERE start_time < ? AND stop_time > ?"
        params: list[Any] = [until.isoformat(), since.isoformat()]
        conditions, sdr_params = self._sdr_conditions(sdr_center_freq, sample_rate, gain)
        if conditions:
            where += " AND " + " AND ".join(conditions)
        params.extend(sdr_params)
        query = (
            "SELECT filename, origin, start_time, stop_time, duration_sec, "
            "sdr_center_freq_hz, sample_rate_hz, gain_db, total_samples, trigger_initiated, "
            "mean_power_db, background_db, priority "
            f"FROM iq_captures {where} ORDER BY start_time DESC LIMIT ?"
        )
        params.append(limit)
        # Drained in one fetchall (LIMITed, light columns): iterating the cursor
        # would hold the statement, and the reader's snapshot, across awaits.
        rows = await self._db.execute_fetchall(query, params)
        return [
            {
                "filename": r[0],
                "origin": r[1],
                "start_time": r[2],
                "stop_time": r[3],
                "duration_sec": r[4],
                "sdr_center_freq_hz": r[5],
                "sample_rate_hz": r[6],
                "gain_db": r[7],
                "total_samples": r[8],
                "trigger_initiated": bool(r[9]) if r[9] is not None else None,
                "mean_power_db": r[10],
                "background_db": r[11],
                "priority": bool(r[12]) if r[12] is not None else None,
            }
            for r in rows
        ]

    # Columns returned by the light range query -- everything except the heavy blobs.
    _AVG_LIGHT_COLUMNS = (
        "id, start_time, duration_sec, sdr_center_freq_hz, sample_rate_hz, gain_db, "
        "num_bins, freq_start_hz, freq_step_hz, pwr_avg, pwr_max, pwr_median, "
        "pwr_std, kurtosis, interference, created_at"
    )

    async def query_avg_windows(
        self,
        *,
        since: datetime | None = None,
        until: datetime | None = None,
        sdr_center_freq: float | None = None,
        sample_rate: float | None = None,
        gain: float | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        """Averaged windows in a time/tuning range, newest first. Excludes the
        psd_powers/violations blobs to keep range listings light."""
        assert self._db is not None
        conditions: list[str] = []
        params: list[Any] = []
        if since is not None:
            conditions.append("start_time >= ?")
            params.append(since.isoformat())
        if until is not None:
            conditions.append("start_time < ?")
            params.append(until.isoformat())
        sdr_conditions, sdr_params = self._sdr_conditions(sdr_center_freq, sample_rate, gain)
        conditions.extend(sdr_conditions)
        params.extend(sdr_params)
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        query = (
            f"SELECT {self._AVG_LIGHT_COLUMNS} FROM avg_windows "
            f"{where} ORDER BY start_time DESC LIMIT ?"
        )
        params.append(limit)
        self._db.row_factory = aiosqlite.Row
        async with self._db.execute(query, params) as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]

    async def get_avg_window(self, window_id: int) -> dict[str, Any] | None:
        """One averaged window with its PSD decoded to a list and the frequency
        axis reconstructed from freq_start_hz + i * freq_step_hz.

        ``powers`` is None when the PSD blob has been pruned by retention (the
        stats row survives); the frequency axis is metadata-derived and always
        present.
        """
        assert self._db is not None
        self._db.row_factory = aiosqlite.Row
        async with self._db.execute(
            "SELECT * FROM avg_windows WHERE id = ?", (window_id,)
        ) as cursor:
            row = await cursor.fetchone()
        if row is None:
            return None
        record = dict(row)
        blob = record.pop("psd_powers")
        num_bins = int(record["num_bins"])
        if blob is None:
            record["powers"] = None
        else:
            # Explicit float() comprehension keeps the return concrete (numpy is
            # untyped under the CI mypy config; a bare .tolist() would leak Any).
            record["powers"] = [float(x) for x in np.frombuffer(blob, dtype="<f4")]
        start = float(record["freq_start_hz"])
        step = float(record["freq_step_hz"])
        record["frequencies"] = [start + i * step for i in range(num_bins)]
        return record

    async def detections_for_window(self, window: dict[str, Any]) -> list[dict[str, Any]]:
        """Detections that started inside this averaged window's time span and
        match its SDR tuning. Reuses query_detections' since/until (which range on
        the burst start_time) so a burst is associated with the window it began in."""
        start = datetime.fromisoformat(window["start_time"])
        until = start + timedelta(seconds=float(window["duration_sec"]))
        return await self.query_detections(
            since=start,
            until=until,
            sdr_center_freq=window["sdr_center_freq_hz"],
            sample_rate=window["sample_rate_hz"],
            gain=window["gain_db"],
            limit=1000,
        )

    async def query_avg_waterfall(
        self,
        *,
        since: datetime,
        until: datetime,
        sdr_center_freq: float | None = None,
        sample_rate: float | None = None,
        gain: float | None = None,
        max_rows: int = 600,
        max_bins: int = 512,
        bucket_sec: float | None = None,
    ) -> dict[str, Any]:
        """Averaged windows over a range, adaptive to display density.

        Only aggregates when the data outnumbers what can be displayed: with
        ``max_rows`` or fewer windows in the range (``mode == 0``, raw) each
        window is returned as its own row (its real ``start_epoch`` +
        ``duration_sec`` and its own PSD). With more (``mode == 1``,
        aggregated) the windows are folded into time buckets of
        ``bucket_sec = span / max_rows`` each (per-bin mean PSD, scalar stats
        mean-of-means except ``pwr_max`` = max-of-maxes so transient bursts
        stay visible). Bucket boundaries are anchored to absolute time
        (epoch multiples of ``bucket_sec``), not to the range start: in live
        "Now" mode the range slides every poll, and a since-anchored grid
        would shift with it, making narrow peaks flicker as they keep
        changing buckets. Anchoring keeps each peak in one stable bucket;
        edge buckets partial, so the grid is ``max_rows`` or
        ``max_rows + 1`` buckets.

        Windows whose blob was pruned by retention contribute stats but no PSD
        (their row is all-NaN). Native bins are downsampled to ``max_bins`` by
        group-mean when larger. Returns plain lists/floats for the web layer's
        binary packer.

        ``bucket_sec`` forces aggregation on that grid instead of choosing the
        mode from the window count. The Dashboard's live poll uses it to fetch
        only the newest buckets of a range it already holds, on that range's
        epoch-anchored grid (a raw-mode range needs no forcing: a short tail
        is raw by the count rule).
        """
        assert self._db is not None
        span = (until - since).total_seconds()
        empty = {
            "bucket_sec": 0.0,
            "num_bins": 0,
            "min_db": 0.0,
            "max_db": 0.0,
            "total_windows": 0,
            "freq_start_hz": 0.0,
            "freq_step_hz": 0.0,
            "mode": 0,
            "buckets": [],
            "psd_rows": [],
        }
        if span <= 0:
            return empty
        forced_bucket = bucket_sec
        bucket_sec = span / max_rows
        conditions, sdr_params = self._sdr_conditions(sdr_center_freq, sample_rate, gain)
        where = "WHERE start_time >= ? AND start_time < ?"
        if conditions:
            where += " AND " + " AND ".join(conditions)
        params: list[Any] = [since.isoformat(), until.isoformat()]
        params.extend(sdr_params)
        forced = forced_bucket is not None and forced_bucket > 0
        tier = await self._covering_tier(since, span, max_rows, forced_bucket)
        if not forced:
            # Count first to pick the mode; only aggregate when the windows
            # outnumber the display rows.
            async with self._db.execute(f"SELECT COUNT(*) FROM avg_windows {where}", params) as cur:
                row = await cur.fetchone()
                window_count = int(row[0]) if row else 0
            if window_count == 0:
                return empty
            if window_count <= max_rows:
                return await self._waterfall_raw(where, params, bucket_sec, max_bins)
        if tier is not None:
            level, tier_bucket = tier
            fold = avg_fold.WaterfallFold(since, until, tier_bucket, max_bins)
            await self._fold_tiered(
                fold,
                avg_fold.WINDOW_WF_COLUMNS,
                avg_fold.TIER_WF_COLUMNS,
                where,
                params,
                conditions,
                sdr_params,
                since,
                until,
                level,
            )
            return fold.result()
        return await self._waterfall_aggregated(
            where,
            params,
            since,
            until,
            forced_bucket if forced and forced_bucket is not None else bucket_sec,
            max_rows,
            max_bins,
        )

    async def _covering_tier(
        self, since: datetime, span: float, max_rows: int, forced_bucket: float | None
    ) -> tuple[int, float] | None:
        """The avg_tiers tier and display bucket for a range, or None when the
        range is short, or starts before that tier's stored coverage (tiers are
        filled only from when they started running, with no backfill)."""
        tier = choose_tier(span, max_rows, forced_bucket)
        if tier is None:
            return None
        value = await self.get_config(COVERAGE_KEY.format(tier[0]))
        if value is None or since.timestamp() < float(value):
            return None
        return tier

    async def _fold_tiered(
        self,
        fold: avg_fold.WaterfallFold | avg_fold.StatsFold,
        window_columns: str,
        tier_columns: str,
        where: str,
        params: list[Any],
        conditions: list[str],
        sdr_params: list[Any],
        since: datetime,
        until: datetime,
        level: int,
    ) -> None:
        """Fold a range from stored tier periods, plus raw windows for the
        partial period at the start and the newest period(s) not yet stored."""
        assert self._db is not None
        s_ep, u_ep = since.timestamp(), until.timestamp()
        lo = math.ceil(s_ep / level) * level
        hi = max(lo, math.floor(u_ep / level) * level)
        tier_where = "WHERE level_sec = ? AND bucket_epoch >= ? AND bucket_epoch < ?"
        if conditions:
            tier_where += " AND " + " AND ".join(conditions)
        tiers = await self._db.execute_fetchall(
            f"SELECT {tier_columns} FROM avg_tiers {tier_where} ORDER BY bucket_epoch",
            [level, lo, hi, *sdr_params],
        )
        rows = list(tiers)
        cover_end = min(hi, float(rows[-1][0]) + level) if rows else lo
        tz = since.tzinfo or timezone.utc

        async def fold_windows(a: float, b: float) -> None:
            if b <= a:
                return
            sub = [
                datetime.fromtimestamp(a, tz=tz).isoformat(),
                datetime.fromtimestamp(b, tz=tz).isoformat(),
                *params[2:],
            ]
            async for chunk in self._scan_avg_windows(window_columns, where, sub, chunk=2000):
                fold.add_windows(chunk)

        await fold_windows(s_ep, min(lo, u_ep))
        fold.add_tiers(rows)
        await fold_windows(max(cover_end, lo, s_ep), u_ep)

    @staticmethod
    def _ds_psd(blob: bytes, num_bins: int, max_bins: int) -> tuple[list[float], float, float]:
        """Decode one PSD blob to max_bins floats (downsample by group-mean when
        larger, NaN-pad when shorter). Returns (powers, min, max)."""
        powers = np.frombuffer(blob, dtype="<f4")
        if powers.size != num_bins:
            num_bins = int(powers.size)
        if num_bins > max_bins:
            factor = num_bins // max_bins
            trim = factor * max_bins
            powers = powers[:trim].reshape(max_bins, factor).mean(axis=1)
        else:
            pad = max_bins - num_bins
            if pad > 0:
                powers = np.concatenate([powers, np.full(pad, np.nan, dtype=np.float32)])
        gmin = float(np.nanmin(powers))
        gmax = float(np.nanmax(powers))
        return [float(x) for x in powers], gmin, gmax

    async def _scan_avg_windows(
        self, columns: str, where: str, params: list[Any], chunk: int = 5000
    ) -> AsyncIterator[list[Any]]:
        """Yield avg_windows rows in (start_time, id) order, one statement per chunk.

        Each chunk is its own SELECT fully drained with fetchall, so no statement
        (and no read transaction / WAL snapshot) stays open across the awaits
        between chunks. A statement held open across awaits pins the reader's
        snapshot for every other read on this connection and, with back-to-back
        Dashboard scans, stops the WAL from ever rewinding.
        The last two columns of every yielded row are start_time and id (the key).
        """
        assert self._db is not None
        # From the second chunk on, the caller's range start (its first
        # placeholder) is advanced to the last key, rather than ANDing a second
        # `start_time >= ?`: given two lower bounds on start_time, SQLite 3.37
        # seeks the index on the first one, so every chunk would rescan the
        # index from the range start. One lower bound always seeks to the key.
        assert where.startswith("WHERE start_time >= ?"), where
        select = f"SELECT {columns}, start_time, id FROM avg_windows {where}"
        order = " ORDER BY start_time, id LIMIT ?"
        query, args = select + order, [*params, chunk]
        while True:
            rows = list(await self._db.execute_fetchall(query, args))
            if rows:
                yield rows
            if len(rows) < chunk:
                return
            last_start, last_id = rows[-1][-2], rows[-1][-1]
            query = f"{select} AND (start_time > ? OR id > ?){order}"
            args = [last_start, *params[1:], last_start, last_id, chunk]

    async def _waterfall_raw(
        self,
        where: str,
        params: list[Any],
        bucket_sec: float,
        max_bins: int,
    ) -> dict[str, Any]:
        """Raw mode: one row per window (no averaging)."""
        assert self._db is not None
        columns = (
            "start_time, duration_sec, num_bins, freq_start_hz, freq_step_hz, "
            "psd_powers, pwr_avg, pwr_max, pwr_median, pwr_std, kurtosis"
        )
        buckets: list[dict[str, Any]] = []
        psd_rows: list[list[float]] = []
        total_windows = 0
        gmin, gmax = float("inf"), float("-inf")
        freq_start_hz = 0.0
        freq_step_hz = 0.0
        first_axis_num_bins = 0
        first_axis = True
        async for rows in self._scan_avg_windows(columns, where, params, chunk=5000):
            for r in rows:
                t = datetime.fromisoformat(r[0]).timestamp()
                num_bins = int(r[2])
                if first_axis:
                    first_axis = False
                    first_axis_num_bins = num_bins
                    freq_start_hz = float(r[3])
                    freq_step_hz = float(r[4])
                buckets.append(
                    {
                        "start_epoch": t,
                        "duration_sec": float(r[1]),
                        "count": 1,
                        "pwr_avg": float(r[6]),
                        "pwr_max": float(r[7]) if r[7] is not None else 0.0,
                        "pwr_median": float(r[8]),
                        "pwr_std": float(r[9]),
                        "kurtosis": float(r[10]),
                    }
                )
                blob = r[5]
                if blob is None:
                    psd_rows.append([float("nan")] * max_bins)
                else:
                    total_windows += 1
                    powers, pmin, pmax = self._ds_psd(blob, num_bins, max_bins)
                    gmin = min(gmin, pmin)
                    gmax = max(gmax, pmax)
                    psd_rows.append(powers)
        if first_axis_num_bins > max_bins and freq_step_hz > 0:
            factor = first_axis_num_bins // max_bins
            freq_start_hz = freq_start_hz + (factor - 1) * freq_step_hz / 2.0
            freq_step_hz = factor * freq_step_hz
        return {
            "bucket_sec": bucket_sec,
            "num_bins": max_bins,
            "min_db": gmin if gmin != float("inf") else 0.0,
            "max_db": gmax if gmax != float("-inf") else 0.0,
            "total_windows": total_windows,
            "freq_start_hz": freq_start_hz,
            "freq_step_hz": freq_step_hz,
            "mode": 0,
            "buckets": buckets,
            "psd_rows": psd_rows,
        }

    async def _waterfall_aggregated(
        self,
        where: str,
        params: list[Any],
        since: datetime,
        until: datetime,
        bucket_sec: float,
        max_rows: int,
        max_bins: int,
    ) -> dict[str, Any]:
        """Aggregated mode: fold the range's windows into time buckets.

        The grid is anchored to absolute epoch multiples of ``bucket_sec``
        (see the public docstring), so it has ``max_rows`` or
        ``max_rows + 1`` buckets and stays put while the range slides.
        """
        fold = avg_fold.WaterfallFold(since, until, bucket_sec, max_bins)
        async for rows in self._scan_avg_windows(
            avg_fold.WINDOW_WF_COLUMNS, where, params, chunk=2000
        ):
            fold.add_windows(rows)
        return fold.result()

    async def query_avg_stats(
        self,
        *,
        since: datetime,
        until: datetime,
        sdr_center_freq: float | None = None,
        sample_rate: float | None = None,
        gain: float | None = None,
        max_points: int = 600,
        bucket_sec: float | None = None,
    ) -> dict[str, Any]:
        """Scalar stats timeline for a range. Reads only the light columns, so
        it works after retention prunes PSD blobs and over any range.

        Adaptive like the waterfall: with ``max_points`` or fewer windows each
        is returned as its own point (no averaging); with more, the windows are
        folded into time buckets (mean-of-means, pwr_max max-of-maxes) anchored
        to absolute epoch multiples of ``bucket_sec`` so the timeline stays
        stable while a live range slides. ``bucket_sec`` forces the grid, as
        in ``query_avg_waterfall``.
        """
        assert self._db is not None
        span = (until - since).total_seconds()
        if span <= 0:
            return {"bucket_sec": 0.0, "min_pwr": 0.0, "max_pwr": 0.0, "points": []}
        forced_bucket = bucket_sec
        bucket_sec = span / max_points
        conditions, sdr_params = self._sdr_conditions(sdr_center_freq, sample_rate, gain)
        where = "WHERE start_time >= ? AND start_time < ?"
        if conditions:
            where += " AND " + " AND ".join(conditions)
        params: list[Any] = [since.isoformat(), until.isoformat()]
        params.extend(sdr_params)
        forced = forced_bucket is not None and forced_bucket > 0
        tier = await self._covering_tier(since, span, max_points, forced_bucket)
        if not forced:
            async with self._db.execute(f"SELECT COUNT(*) FROM avg_windows {where}", params) as cur:
                row = await cur.fetchone()
                window_count = int(row[0]) if row else 0
            if window_count == 0:
                return {"bucket_sec": bucket_sec, "min_pwr": 0.0, "max_pwr": 0.0, "points": []}
            if window_count <= max_points:
                return await self._stats_raw(where, params, bucket_sec)
        if tier is not None:
            level, tier_bucket = tier
            fold = avg_fold.StatsFold(since, until, tier_bucket)
            await self._fold_tiered(
                fold,
                avg_fold.WINDOW_STATS_COLUMNS,
                avg_fold.TIER_STATS_COLUMNS,
                where,
                params,
                conditions,
                sdr_params,
                since,
                until,
                level,
            )
            return fold.result()
        return await self._stats_aggregated(
            where,
            params,
            since,
            until,
            forced_bucket if forced and forced_bucket is not None else bucket_sec,
            max_points,
        )

    async def _stats_raw(self, where: str, params: list[Any], bucket_sec: float) -> dict[str, Any]:
        """Raw stats: one point per window (no averaging)."""
        assert self._db is not None
        columns = "start_time, pwr_avg, pwr_max, pwr_median, pwr_std, kurtosis"
        points: list[dict[str, Any]] = []
        gmin, gmax = float("inf"), float("-inf")
        async for rows in self._scan_avg_windows(columns, where, params, chunk=10000):
            for r in rows:
                points.append(
                    {
                        "start_time": r[0],
                        "count": 1,
                        "pwr_avg": float(r[1]),
                        "pwr_max": float(r[2]) if r[2] is not None else None,
                        "pwr_median": float(r[3]),
                        "pwr_std": float(r[4]),
                        "kurtosis": float(r[5]),
                    }
                )
                if r[2] is not None:
                    gmin = min(gmin, float(r[1]))
                    gmax = max(gmax, float(r[2]))
        return {
            "bucket_sec": bucket_sec,
            "min_pwr": gmin if gmin != float("inf") else 0.0,
            "max_pwr": gmax if gmax != float("-inf") else 0.0,
            "points": points,
        }

    async def _stats_aggregated(
        self,
        where: str,
        params: list[Any],
        since: datetime,
        until: datetime,
        bucket_sec: float,
        max_points: int,
    ) -> dict[str, Any]:
        """Aggregated stats: fold the range's windows into time buckets.

        Buckets are anchored to absolute epoch multiples of ``bucket_sec``
        (same grid as the waterfall), so the power/kurtosis timelines stay
        stable while a live range slides. ``max_points`` or
        ``max_points + 1`` points.
        """
        fold = avg_fold.StatsFold(since, until, bucket_sec)
        async for rows in self._scan_avg_windows(
            avg_fold.WINDOW_STATS_COLUMNS, where, params, chunk=10000
        ):
            fold.add_windows(rows)
        return fold.result()

    @_guarded_write
    async def upsert_avg_minutes(self, summaries: Sequence[MinuteSummary]) -> int:
        """Write minute summaries, replacing any existing row for the same key."""
        if not summaries:
            return 0
        assert self._db is not None
        await self._db.executemany(_UPSERT_AVG_MINUTE_SQL, [tuple(s) for s in summaries])
        await self._db.commit()
        return len(summaries)

    async def iter_rollup_windows(
        self, *, since: datetime, until: datetime, chunk: int = 5000
    ) -> AsyncIterator[list[WindowRow]]:
        """Yield the light columns the rollup folds, in chunks."""
        columns = (
            "start_time, sdr_center_freq_hz, sample_rate_hz, gain_db, pwr_max, pwr_median, pwr_avg"
        )
        where = "WHERE start_time >= ? AND start_time < ?"
        params: list[Any] = [since.isoformat(), until.isoformat()]
        async for rows in self._scan_avg_windows(columns, where, params, chunk=chunk):
            # _scan_avg_windows appends its keyset columns (start_time, id).
            yield [WindowRow(*r[:7]) for r in rows]

    async def query_avg_minute_peaks(
        self,
        *,
        since: datetime,
        until: datetime,
        metric: str,
        sdr_center_freq: float | None = None,
        sample_rate: float | None = None,
        gain: float | None = None,
        limit: int = 2000,
    ) -> list[tuple[str, float, float | None, float | None, float | None]]:
        """Top rollup minutes for a metric, strongest first.

        `metric` is interpolated into the ORDER BY, so it is whitelisted rather
        than parameterised. The minute bounds are widened to whole minutes and
        the caller re-checks each peak timestamp against the true range, since
        a minute at either edge may straddle it.
        """
        if metric not in METRICS:
            raise ValueError(f"unknown metric {metric!r}, expected one of {METRICS}")
        assert self._db is not None
        peak_col = PEAK_TIME_COLUMN[metric]
        conditions, params = self._sdr_conditions(sdr_center_freq, sample_rate, gain)
        where = [
            "minute_start >= ?",
            "minute_start <= ?",
            f"{metric} IS NOT NULL",
            f"{peak_col} IS NOT NULL",
            *conditions,
        ]
        args: list[Any] = [
            since.isoformat()[:16],
            until.isoformat()[:16],
            *params,
            limit,
        ]
        sql = (
            f"SELECT {peak_col}, {metric}, pwr_max, pwr_snr, pwr_avg FROM avg_minutes "
            f"WHERE {' AND '.join(where)} ORDER BY {metric} DESC LIMIT ?"
        )
        rows = await self._db.execute_fetchall(sql, args)
        return [(r[0], r[1], r[2], r[3], r[4]) for r in rows]

    async def oldest_avg_window_time(self) -> datetime | None:
        """Start time of the earliest averaged window, or None if there are none."""
        assert self._db is not None
        async with self._db.execute("SELECT MIN(start_time) FROM avg_windows") as cursor:
            row = await cursor.fetchone()
        if row is None or row[0] is None:
            return None
        return datetime.fromisoformat(row[0])

    async def avg_windows_after(self, after_id: int, limit: int) -> list[WindowStatsRow]:
        """Averaged windows with id > ``after_id``, oldest first."""
        assert self._db is not None
        async with self._db.execute(
            "SELECT id, start_time, duration_sec, sdr_center_freq_hz, sample_rate_hz, gain_db,"
            " pwr_avg, pwr_max, pwr_median, pwr_std, kurtosis"
            " FROM avg_windows WHERE id > ? ORDER BY id LIMIT ?",
            (after_id, limit),
        ) as cursor:
            rows = await cursor.fetchall()
        out = []
        for r in rows:
            start = datetime.fromisoformat(r[1])
            if start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            out.append(WindowStatsRow(r[0], start, *r[2:]))
        return out

    async def newest_avg_window_id(self) -> int:
        """Highest averaged-window id, or 0 when there are none."""
        assert self._db is not None
        async with self._db.execute("SELECT MAX(id) FROM avg_windows") as cursor:
            row = await cursor.fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    async def avg_window_configs(self) -> dict[str, Any]:
        """Distinct SDR tuning configs present in avg_windows + the most recent.

        Feeds the averaged-history page's tuning filter (default = latest).
        """
        assert self._db is not None
        raw = await self.get_config(AVG_CONFIGS_KEY)
        configs: list[dict[str, Any]]
        if raw is not None:
            # Kept by the pipeline's writer (_note_config): no table scan.
            configs = [
                {"sdr_center_freq_hz": c[0], "sample_rate_hz": c[1], "gain_db": c[2]}
                for c in json.loads(raw)
            ]
        else:
            self._db.row_factory = aiosqlite.Row
            async with self._db.execute(
                """SELECT DISTINCT sdr_center_freq_hz, sample_rate_hz, gain_db
                   FROM avg_windows
                   WHERE sdr_center_freq_hz IS NOT NULL
                   ORDER BY sdr_center_freq_hz, sample_rate_hz, gain_db"""
            ) as cursor:
                configs = [dict(row) for row in await cursor.fetchall()]
        self._db.row_factory = aiosqlite.Row
        async with self._db.execute(
            """SELECT sdr_center_freq_hz, sample_rate_hz, gain_db
               FROM avg_windows
               WHERE sdr_center_freq_hz IS NOT NULL
               ORDER BY start_time DESC LIMIT 1"""
        ) as cursor:
            row = await cursor.fetchone()
        return {"configs": configs, "latest": dict(row) if row else None}

    @staticmethod
    def _sdr_conditions(
        sdr_center_freq: float | None,
        sample_rate: float | None,
        gain: float | None,
    ) -> tuple[list[str], list[Any]]:
        """Build the exact-match SDR capture-context WHERE fragments.

        Shared by query_detections and duration_histogram so the two always
        scope detections by the same tuning-config filters.
        """
        conditions: list[str] = []
        params: list[Any] = []
        if sdr_center_freq is not None:
            conditions.append("sdr_center_freq_hz = ?")
            params.append(sdr_center_freq)
        if sample_rate is not None:
            conditions.append("sample_rate_hz = ?")
            params.append(sample_rate)
        if gain is not None:
            conditions.append("gain_db = ?")
            params.append(gain)
        return conditions, params

    @classmethod
    def _detection_conditions(
        cls,
        *,
        min_freq: float | None = None,
        max_freq: float | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        sdr_center_freq: float | None = None,
        sample_rate: float | None = None,
        gain: float | None = None,
        min_duration_ms: float | None = None,
        max_duration_ms: float | None = None,
        attributed: bool | None = None,
        model: str | None = None,
        status: str | None = None,
        hs_run: str | None = None,
    ) -> tuple[list[str], list[Any]]:
        """WHERE fragments shared by the detections table, histogram and CSV.

        since/until compare against the stored start_time ISO string. Writers
        store timezone-aware UTC (``...+00:00``), so callers should pass aware
        datetimes; they are normalized to UTC here so the string comparison
        lines up. In that format ``+`` sorts before ``.``, so a whole-second
        bound compares correctly against fractional-second rows.
        """
        conditions: list[str] = []
        params: list[Any] = []
        # A high-sensitivity run's rows ("any": every run's).
        if hs_run == "any":
            conditions.append("hs_run IS NOT NULL")
        elif hs_run is not None:
            conditions.append("hs_run = ?")
            params.append(hs_run)
        if min_freq is not None:
            conditions.append("center_freq_hz >= ?")
            params.append(min_freq)
        if max_freq is not None:
            conditions.append("center_freq_hz <= ?")
            params.append(max_freq)
        if since is not None:
            conditions.append("start_time >= ?")
            params.append(_utc_iso(since))
        if until is not None:
            conditions.append("start_time < ?")
            params.append(_utc_iso(until))
        # Exact-match SDR capture-context filters (categorize by tuning config).
        sdr_conditions, sdr_params = cls._sdr_conditions(sdr_center_freq, sample_rate, gain)
        if since is not None or until is not None:
            # A sensor's detections nearly all share one tuning config, so the
            # sdr_center index matches the whole table; with no stats SQLite
            # still prefers it to the time range. The unary + keeps the planner
            # on idx_detections_time (docs/debugging/2026-11-16_web-read-backlog-wal-pin.md).
            sdr_conditions = [
                "+" + c if c.startswith("sdr_center_freq_hz") else c for c in sdr_conditions
            ]
        conditions.extend(sdr_conditions)
        params.extend(sdr_params)
        # Half-open [min, max) duration range -- matches the histogram buckets so a
        # bar click drills the table to exactly that bucket.
        if min_duration_ms is not None:
            conditions.append("duration_ms >= ?")
            params.append(min_duration_ms)
        if max_duration_ms is not None:
            conditions.append("duration_ms < ?")
            params.append(max_duration_ms)
        # Attributed means rtl_433 decoded the burst (a non-empty model).
        # Tried-without-decode and never-tried both count as not attributed.
        if attributed is True:
            conditions.append("(model IS NOT NULL AND model != '')")
        elif attributed is False:
            conditions.append("(model IS NULL OR model = '')")
        # status splits not attributed as the Detections page's type rows do:
        # tried (rtl_433 ran, its record is stored) or not tried (no record).
        if status == "decoded":
            conditions.append("(model IS NOT NULL AND model != '')")
        elif status == "tried":
            conditions.append(
                "((model IS NULL OR model = '') AND attribution IS NOT NULL AND attribution != '')"
            )
        elif status == "not_tried":
            conditions.append(
                "((model IS NULL OR model = '') AND (attribution IS NULL OR attribution = ''))"
            )
        if model is not None:
            # The redundant terms repeat idx_detections_model's WHERE so the
            # planner can prove the partial index covers a bound parameter.
            conditions.append("(model = ? AND model IS NOT NULL AND model != '')")
            params.append(model)
        return conditions, params

    async def query_detections(
        self,
        limit: int = 100,
        offset: int = 0,
        min_freq: float | None = None,
        max_freq: float | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        sdr_center_freq: float | None = None,
        sample_rate: float | None = None,
        gain: float | None = None,
        min_duration_ms: float | None = None,
        max_duration_ms: float | None = None,
        attributed: bool | None = None,
        model: str | None = None,
        before: tuple[str, int] | None = None,
        status: str | None = None,
        hs_run: str | None = None,
    ) -> list[dict[str, Any]]:
        """Detections newest first (start_time DESC, id DESC as the tiebreak).

        ``before`` is a keyset cursor: the (start_time, id) of the last row of
        the previous page. Paging on it walks idx_detections_time instead of
        re-scanning skipped rows the way a growing OFFSET would.
        """
        assert self._db is not None
        conditions, params = self._detection_conditions(
            min_freq=min_freq,
            max_freq=max_freq,
            since=since,
            until=until,
            sdr_center_freq=sdr_center_freq,
            sample_rate=sample_rate,
            gain=gain,
            min_duration_ms=min_duration_ms,
            max_duration_ms=max_duration_ms,
            attributed=attributed,
            model=model,
            status=status,
            hs_run=hs_run,
        )
        if before is not None:
            # Row-value form: SQLite walks idx_detections_time (rowid is the
            # implicit tiebreak) with no temp sort. The equivalent OR form
            # makes the planner collect every older row and sort it per page.
            conditions.append("(start_time, id) < (?, ?)")
            params.extend([before[0], before[1]])

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        query = (
            f"SELECT * FROM detections {where} ORDER BY start_time DESC, id DESC LIMIT ? OFFSET ?"
        )
        params.extend([limit, offset])

        self._db.row_factory = aiosqlite.Row
        async with self._db.execute(query, params) as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]

    async def detection_columns(self) -> list[str]:
        """The detections table's column names, in table order (CSV header)."""
        assert self._db is not None
        async with self._db.execute("PRAGMA table_info(detections)") as cursor:
            return [row[1] for row in await cursor.fetchall()]

    async def count_detections_by_hour(
        self, since: int, until: int
    ) -> list[tuple[int, str, int, int]]:
        """(hour, model, tried, count) for detections starting in [since, until)
        (epoch seconds), grouped by hour on idx_detections_time.

        The hour is the stored UTC ISO string cut to its hour, not
        strftime('%s') of the whole value: SQLite 3.42+ rounds to whole
        milliseconds when it parses, so a start at hh:59:59.9995 or later
        would land in the next hour (and outside [since, until)), while older
        versions truncate. The string cut agrees with the range's own string
        comparison on every version."""
        assert self._db is not None
        bounds = (
            _utc_iso(datetime.fromtimestamp(since, tz=timezone.utc)),
            _utc_iso(datetime.fromtimestamp(until, tz=timezone.utc)),
        )
        query = (
            "SELECT CAST(strftime('%s', substr(start_time, 1, 13) || ':00:00') AS INTEGER) "
            "AS hour, "
            "COALESCE(model, '') AS m, "
            "CASE WHEN attribution IS NOT NULL THEN 1 ELSE 0 END AS tried, "
            "COUNT(*) FROM detections WHERE start_time >= ? AND start_time < ? "
            "AND hs_run IS NULL "
            "GROUP BY hour, m, tried"
        )
        async with self._db.execute(query, bounds) as cursor:
            return [(int(r[0]), str(r[1]), int(r[2]), int(r[3])) for r in await cursor.fetchall()]

    async def count_detections_by_bucket(
        self, since: int, until: int, bucket_sec: int
    ) -> list[tuple[int, str, int]]:
        """(bucket start, model, count) for detections starting in [since,
        until) (epoch seconds), in buckets of ``bucket_sec`` anchored to epoch
        multiples. High-sensitivity run rows are excluded; no model is ''.

        The bucket comes from the stored UTC ISO string cut to whole seconds,
        for the same reason as count_detections_by_hour: parsing the full
        value can round a start at ss.9995 or later into the next second."""
        assert self._db is not None
        bounds = (
            _utc_iso(datetime.fromtimestamp(since, tz=timezone.utc)),
            _utc_iso(datetime.fromtimestamp(until, tz=timezone.utc)),
        )
        b = int(bucket_sec)
        query = (
            "SELECT (CAST(strftime('%s', substr(start_time, 1, 19)) AS INTEGER) / ?) * ? "
            "AS bucket, COALESCE(model, '') AS m, COUNT(*) FROM detections "
            "WHERE start_time >= ? AND start_time < ? AND hs_run IS NULL "
            "GROUP BY bucket, m"
        )
        async with self._db.execute(query, (b, b, *bounds)) as cursor:
            return [(int(r[0]), str(r[1]), int(r[2])) for r in await cursor.fetchall()]

    # -- High-sensitivity runs --

    @_guarded_write
    async def hs_run_save(self, run: Mapping[str, Any]) -> None:
        """Insert or replace one run (``summary`` a dict or None), keeping the
        newest HS_RUNS_KEPT by start."""
        assert self._db is not None
        summary = run.get("summary")
        await self._db.execute(
            'INSERT OR REPLACE INTO hs_runs (id, source, start, "end", ended, end_reason, '
            "threshold_db, summary) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                run["id"],
                run["source"],
                float(run["start"]),
                float(run["end"]),
                run.get("ended"),
                run.get("end_reason"),
                float(run["threshold_db"]),
                None if summary is None else json.dumps(summary),
            ),
        )
        await self._db.execute(
            "DELETE FROM hs_runs WHERE id NOT IN "
            "(SELECT id FROM hs_runs ORDER BY start DESC LIMIT ?)",
            (HS_RUNS_KEPT,),
        )
        await self._db.commit()

    @_guarded_write
    async def hs_run_close_open(
        self, reason: str, ended: float, started_before: float | None = None
    ) -> int:
        """Close the runs a restart left open (only those started before
        ``started_before``, when given); returns how many."""
        assert self._db is not None
        cutoff = float("inf") if started_before is None else float(started_before)
        cur = await self._db.execute(
            'UPDATE hs_runs SET ended = MIN("end", ?), end_reason = ? '
            "WHERE ended IS NULL AND start < ?",
            (ended, reason, cutoff),
        )
        await self._db.commit()
        return int(cur.rowcount or 0)

    async def hs_runs(self, limit: int = HS_RUNS_KEPT) -> list[dict[str, Any]]:
        assert self._db is not None
        async with self._db.execute(
            'SELECT id, source, start, "end", ended, end_reason, threshold_db, summary '
            "FROM hs_runs ORDER BY start DESC LIMIT ?",
            (limit,),
        ) as cursor:
            return [_hs_run_dict(r) for r in await cursor.fetchall()]

    async def hs_run_get(self, run_id: str) -> dict[str, Any] | None:
        assert self._db is not None
        async with self._db.execute(
            'SELECT id, source, start, "end", ended, end_reason, threshold_db, summary '
            "FROM hs_runs WHERE id = ?",
            (run_id,),
        ) as cursor:
            row = await cursor.fetchone()
        return None if row is None else _hs_run_dict(row)

    async def hs_run_counts(self, run_id: str) -> dict[str, Any]:
        """A run's detections, SSM labels by source id, and tones."""
        assert self._db is not None
        async with self._db.execute(
            "SELECT COUNT(*) FROM detections WHERE hs_run = ?", (run_id,)
        ) as cursor:
            row = await cursor.fetchone()
        n = int(row[0]) if row else 0
        async with self._db.execute(
            "SELECT json_extract(attribution, '$.frames[0].src_id'), COUNT(*) FROM detections "
            "WHERE hs_run = ? AND model = 'SSM' GROUP BY 1",
            (run_id,),
        ) as cursor:
            ssm = {str(r[0]): int(r[1]) for r in await cursor.fetchall()}
        tones = []
        async with self._db.execute(
            "SELECT attribution FROM detections WHERE hs_run = ? AND model = 'Tone' "
            "ORDER BY start_time",
            (run_id,),
        ) as cursor:
            for (raw,) in await cursor.fetchall():
                try:
                    f = json.loads(raw)["frames"][0]
                except (TypeError, ValueError, KeyError, IndexError):
                    continue
                tones.append(
                    {
                        "freq_hz": f.get("tone_hz"),
                        "level_db": f.get("level_db"),
                        "snr_db": f.get("snr_db"),
                        "duration_ms": f.get("duration_ms"),
                    }
                )
        return {"detections": n, "ssm": ssm, "tones": tones}

    @_guarded_write
    async def store_detection_hours(
        self, since: int, until: int, rows: list[tuple[int, str, int, int]]
    ) -> None:
        """Replace the stored counts for the hours in [since, until)."""
        assert self._db is not None
        await self._db.execute(
            "DELETE FROM detection_hours WHERE hour >= ? AND hour < ?", (since, until)
        )
        await self._db.executemany(
            "INSERT INTO detection_hours (hour, model, tried, count) VALUES (?, ?, ?, ?)", rows
        )
        await self._db.commit()

    async def detection_hours(self, since: int, until: int) -> list[tuple[int, str, int, int]]:
        """Stored (hour, model, tried, count) rows for hours in [since, until)."""
        assert self._db is not None
        async with self._db.execute(
            "SELECT hour, model, tried, count FROM detection_hours "
            "WHERE hour >= ? AND hour < ? ORDER BY hour",
            (since, until),
        ) as cursor:
            return [(int(r[0]), str(r[1]), int(r[2]), int(r[3])) for r in await cursor.fetchall()]

    @_guarded_write
    async def add_collection_hours(self, rows: dict[int, dict[str, float]]) -> None:
        """Add each hour's figures to its collection_hours row."""
        from rfobserver.storage.collection import FIELDS

        assert self._db is not None
        cols = ", ".join(FIELDS)
        marks = ", ".join("?" for _ in FIELDS)
        sums = ", ".join(f"{f} = {f} + excluded.{f}" for f in FIELDS)
        integer = {f for f in FIELDS if not f.endswith("_seconds")}
        await self._db.executemany(
            f"INSERT INTO collection_hours (hour, {cols}) VALUES (?, {marks}) "
            f"ON CONFLICT(hour) DO UPDATE SET {sums}",
            [
                (
                    hour,
                    *(
                        int(round(v.get(f, 0))) if f in integer else float(v.get(f, 0.0))
                        for f in FIELDS
                    ),
                )
                for hour, v in rows.items()
            ],
        )
        await self._db.commit()

    async def collection_hours(self, since: int, until: int) -> list[dict[str, Any]]:
        """collection_hours rows for hours in [since, until), oldest first."""
        from rfobserver.storage.collection import FIELDS

        assert self._db is not None
        async with self._db.execute(
            f"SELECT hour, {', '.join(FIELDS)} FROM collection_hours "
            "WHERE hour >= ? AND hour < ? ORDER BY hour",
            (since, until),
        ) as cursor:
            return [dict(zip(("hour", *FIELDS), r, strict=True)) for r in await cursor.fetchall()]

    # --- scheduled captures ---

    @_guarded_write
    async def insert_schedule(self, s: Schedule) -> None:
        from rfobserver.schedules.model import to_json

        assert self._db is not None
        await self._db.execute(
            "INSERT INTO schedules (id, body, created_ms) VALUES (?, ?, ?)",
            (s.id, json.dumps(to_json(s)), s.created_ms),
        )
        await self._db.commit()

    async def list_schedules(self, include_deleted: bool = False) -> list[Schedule]:
        """Schedules oldest first; deleted ones only with ``include_deleted``."""
        from rfobserver.schedules.model import from_json

        assert self._db is not None
        where = "" if include_deleted else " WHERE deleted_ms IS NULL"
        async with self._db.execute(
            f"SELECT body FROM schedules{where} ORDER BY created_ms, id"
        ) as cursor:
            return [from_json(json.loads(r[0])) for r in await cursor.fetchall()]

    async def get_schedule(self, schedule_id: str) -> Schedule | None:
        """A schedule by id, deleted or not."""
        from rfobserver.schedules.model import from_json

        assert self._db is not None
        async with self._db.execute(
            "SELECT body FROM schedules WHERE id = ?", (schedule_id,)
        ) as cursor:
            row = await cursor.fetchone()
        return None if row is None else from_json(json.loads(row[0]))

    @_guarded_write
    async def delete_schedule(self, schedule_id: str, deleted_ms: int) -> bool:
        """Mark a schedule deleted; False if there is no such live schedule."""
        assert self._db is not None
        cursor = await self._db.execute(
            "UPDATE schedules SET deleted_ms = ? WHERE id = ? AND deleted_ms IS NULL",
            (deleted_ms, schedule_id),
        )
        await self._db.commit()
        return bool(cursor.rowcount)

    @_guarded_write
    async def upsert_run(
        self,
        schedule_id: str,
        run: int,
        status: str,
        *,
        start_ms: int,
        filename: str | None = None,
        reason: str | None = None,
        info: dict[str, Any] | None = None,
    ) -> None:
        assert self._db is not None
        await self._db.execute(
            "INSERT INTO schedule_runs "
            "(schedule_id, run, status, start_ms, filename, reason, info) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(schedule_id, run) DO UPDATE SET "
            "status = excluded.status, start_ms = excluded.start_ms, "
            "filename = excluded.filename, reason = excluded.reason, info = excluded.info",
            (
                schedule_id,
                run,
                status,
                start_ms,
                filename,
                reason,
                None if info is None else json.dumps(info),
            ),
        )
        await self._db.commit()

    @_guarded_write
    async def end_unfinished_runs(self) -> int:
        """Runs still marked recording or running (a high-sensitivity-only
        run; the process ended mid-run) become partial, reason stopped.
        Returns how many."""
        assert self._db is not None
        cursor = await self._db.execute(
            "UPDATE schedule_runs SET status = 'partial', reason = 'stopped' "
            "WHERE status IN ('recording', 'running')"
        )
        await self._db.commit()
        return int(cursor.rowcount or 0)

    async def list_runs(self, schedule_id: str, limit: int = 50) -> list[dict[str, Any]]:
        """A schedule's runs, newest first."""
        assert self._db is not None
        async with self._db.execute(
            "SELECT run, status, start_ms, filename, reason, info FROM schedule_runs "
            "WHERE schedule_id = ? ORDER BY run DESC LIMIT ?",
            (schedule_id, limit),
        ) as cursor:
            rows = await cursor.fetchall()
        return [
            {
                "run": int(r[0]),
                "status": r[1],
                "start_ms": int(r[2]),
                "filename": r[3],
                "reason": r[4],
                "info": None if r[5] is None else json.loads(r[5]),
            }
            for r in rows
        ]

    async def last_run(self, schedule_id: str) -> int | None:
        assert self._db is not None
        async with self._db.execute(
            "SELECT MAX(run) FROM schedule_runs WHERE schedule_id = ?", (schedule_id,)
        ) as cursor:
            row = await cursor.fetchone()
        return None if row is None or row[0] is None else int(row[0])

    @_guarded_write
    async def prune_runs(self, schedule_id: str, keep: int) -> None:
        """Keep a schedule's newest ``keep`` runs."""
        assert self._db is not None
        await self._db.execute(
            "DELETE FROM schedule_runs WHERE schedule_id = ? AND run NOT IN "
            "(SELECT run FROM schedule_runs WHERE schedule_id = ? ORDER BY run DESC LIMIT ?)",
            (schedule_id, schedule_id, keep),
        )
        await self._db.commit()

    async def detection_models(self) -> list[str]:
        """Distinct non-empty rtl_433 model names, sorted (Detections filter).

        Served by the partial index idx_detections_model, so this walks only
        the decoded rows' index entries rather than the table.
        """
        assert self._db is not None
        async with self._db.execute(
            "SELECT DISTINCT model FROM detections "
            "WHERE model IS NOT NULL AND model != '' ORDER BY model"
        ) as cursor:
            return [str(row[0]) for row in await cursor.fetchall()]

    async def duration_histogram(
        self,
        bin_width: float | None = None,
        sdr_center_freq: float | None = None,
        sample_rate: float | None = None,
        gain: float | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
        attributed: bool | None = None,
        model: str | None = None,
        status: str | None = None,
    ) -> dict[str, Any]:
        """Bucket detection pulse lengths (duration_ms) into fixed-width bins.

        Aggregates over the full set matching the filters (not the table's
        50-row page). bin_width None -> an auto width derived from the data range.
        Returns {min, max, count, bin_width, bins:[{lo, hi, count}, ...]} with each
        bin half-open [lo, hi); the final bin includes an exact-max sample.
        """
        assert self._db is not None
        conditions, params = self._detection_conditions(
            since=since,
            until=until,
            sdr_center_freq=sdr_center_freq,
            sample_rate=sample_rate,
            gain=gain,
            attributed=attributed,
            model=model,
            status=status,
        )
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        query = f"SELECT duration_ms FROM detections {where}"
        async with self._db.execute(query, params) as cursor:
            rows = await cursor.fetchall()

        durations = [float(r[0]) for r in rows if r[0] is not None]
        if not durations:
            return {"min": None, "max": None, "count": 0, "bin_width": bin_width, "bins": []}

        lo_d, hi_d = min(durations), max(durations)
        if bin_width is not None and bin_width > 0:
            width = bin_width
        else:
            width = _nice_bin_width(hi_d - lo_d)

        start = math.floor(lo_d / width) * width
        end = math.ceil(hi_d / width) * width
        n_bins = max(1, int(round((end - start) / width)))

        counts = [0] * n_bins
        for d in durations:
            idx = int((d - start) // width)
            idx = max(0, min(idx, n_bins - 1))  # clamp the exact-max into the last bin
            counts[idx] += 1

        bins = [
            {"lo": start + i * width, "hi": start + (i + 1) * width, "count": counts[i]}
            for i in range(n_bins)
        ]
        return {
            "min": lo_d,
            "max": hi_d,
            "count": len(durations),
            "bin_width": width,
            "bins": bins,
        }

    async def capture_configs(self) -> list[dict[str, Any]]:
        """Return the distinct SDR capture configs present in the detections.

        Feeds the History page filter dropdowns so they only offer tuning
        configurations that actually appear in the stored data.
        """
        assert self._db is not None
        self._db.row_factory = aiosqlite.Row
        async with self._db.execute(
            """SELECT DISTINCT sdr_center_freq_hz, sample_rate_hz, gain_db
               FROM detections
               WHERE sdr_center_freq_hz IS NOT NULL
               ORDER BY sdr_center_freq_hz, sample_rate_hz, gain_db"""
        ) as cursor:
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]

    async def count_detections(self) -> int:
        """Monotonic change-marker for the detections table (O(1)).

        Used only by the heartbeat as a "did a new detection arrive" trigger
        (clients refresh when it increments), so the exact value is
        irrelevant; MAX(id) is O(1) via the integer PK and stays monotonic
        (SQLite does not reuse rowids without VACUUM).
        """
        assert self._db is not None
        async with self._db.execute("SELECT MAX(id) FROM detections") as cursor:
            row = await cursor.fetchone()
            return int(row[0]) if row and row[0] is not None else 0

    @_guarded_write
    async def set_config(self, key: str, value: str) -> None:
        assert self._db is not None
        await self._db.execute(
            "INSERT OR REPLACE INTO config (key, value, updated_at) VALUES (?, ?, datetime('now'))",
            (key, value),
        )
        await self._db.commit()

    async def get_config(self, key: str) -> str | None:
        assert self._db is not None
        async with self._db.execute("SELECT value FROM config WHERE key = ?", (key,)) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else None

    @_guarded_write
    async def insert_stats(self, timestamp: datetime, data: dict[str, Any]) -> None:
        assert self._db is not None
        await self._db.execute(
            "INSERT INTO stats (timestamp, data) VALUES (?, ?)",
            (timestamp.isoformat(), json.dumps(data)),
        )
        await self._db.commit()

    @_guarded_write
    async def _prune_blob_chunk(self, cutoff: str, limit: int) -> tuple[int, int]:
        """Null one chunk of blobs after the watermark. Returns (rows scanned, nulled)."""
        assert self._db is not None
        after_time, after_rowid = self._blob_prune_mark
        async with self._db.execute(
            "SELECT rowid, start_time FROM avg_windows "
            "WHERE start_time < ? AND (start_time, rowid) > (?, ?) "
            "ORDER BY start_time, rowid LIMIT ?",
            (cutoff, after_time, after_rowid, limit),
        ) as cur:
            rows = list(await cur.fetchall())
        if not rows:
            return 0, 0
        ids = [r[0] for r in rows]
        marks = ",".join("?" * len(ids))
        cursor = await self._db.execute(
            "UPDATE avg_windows SET psd_powers = NULL, violations = NULL "
            f"WHERE rowid IN ({marks}) AND psd_powers IS NOT NULL",
            ids,
        )
        await self._db.commit()
        self._blob_prune_mark = (rows[-1][1], rows[-1][0])
        return len(rows), int(cursor.rowcount)

    async def _load_blob_prune_mark(self) -> None:
        """Read the persisted watermark once per process. A missing or garbled
        value falls back to a full scan from the start, which is always safe."""
        self._blob_prune_mark_loaded = True
        mark: tuple[str, int] = ("", 0)
        raw = await self.get_config(BLOB_PRUNE_MARK_CONFIG_KEY)
        if raw:
            try:
                value = json.loads(raw)
                if (
                    isinstance(value, list)
                    and len(value) == 2
                    and isinstance(value[0], str)
                    and isinstance(value[1], int)
                    and not isinstance(value[1], bool)
                ):
                    mark = (value[0], value[1])
                else:
                    logger.warning("Ignoring malformed %s: %r", BLOB_PRUNE_MARK_CONFIG_KEY, raw)
            except ValueError:
                logger.warning("Ignoring malformed %s: %r", BLOB_PRUNE_MARK_CONFIG_KEY, raw)
        self._blob_prune_mark = mark
        self._blob_prune_mark_saved = mark

    async def _save_blob_prune_mark(self) -> None:
        """Persist the watermark (one small guarded write), if it moved. A
        failed save is logged and the pass continues: the stored mark is
        older but still correct, so a restart merely rescans a little."""
        mark = self._blob_prune_mark
        if mark == self._blob_prune_mark_saved:
            return
        try:
            await self.set_config(BLOB_PRUNE_MARK_CONFIG_KEY, json.dumps([mark[0], mark[1]]))
        except Exception:
            logger.exception("Could not persist the blob-prune watermark; continuing")
            return
        self._blob_prune_mark_saved = mark

    async def prune_avg_psd_blobs(
        self, days: int = 7, *, chunk: int = RETENTION_CHUNK_ROWS, pause_sec: float = 0.05
    ) -> int:
        """Evict the PSD blobs of averaged windows older than ``days`` days.

        Only the heavy ``psd_powers``/``violations`` blobs are nulled out; the
        cheap stats row is kept (row retention is delete_older_than). Walks the
        start_time index in chunks from a watermark, so each statement is small
        and a pass after the first touches only the newly expired rows. The DB
        file does not shrink (auto_vacuum=0): freed pages are reused by later
        inserts. Returns how many blobs were nulled this pass.

        The watermark only ever advances past rows whose blobs were nulled and
        committed, and is persisted (config key ``blob_prune_mark``) so a new
        process resumes from it.
        """
        if not self._blob_prune_mark_loaded:
            await self._load_blob_prune_mark()
        cutoff = _retention_cutoff(days)
        pruned = 0
        chunks = 0
        while True:
            result: tuple[int, int] = await self._prune_blob_chunk(cutoff, chunk)
            scanned, nulled = result
            pruned += nulled
            chunks += 1
            if scanned < chunk:
                break
            if chunks % _BLOB_MARK_SAVE_EVERY_CHUNKS == 0:
                await self._save_blob_prune_mark()
            await asyncio.sleep(pause_sec)
        await self._save_blob_prune_mark()
        if pruned > 0:
            logger.info("Pruned PSD blobs for %d avg windows (cutoff: %s)", pruned, cutoff)
        # The tier periods' PSD follows the same retention as the windows'.
        tiers = 0
        while True:
            n: int = await self._prune_tier_blob_chunk(cutoff, chunk)
            tiers += n
            if n < chunk:
                break
            await asyncio.sleep(pause_sec)
        if tiers > 0:
            logger.info("Pruned PSD blobs for %d avg_tiers periods (cutoff: %s)", tiers, cutoff)
        return pruned

    @_guarded_write
    async def _prune_tier_blob_chunk(self, cutoff: str, limit: int) -> int:
        assert self._db is not None
        cursor = await self._db.execute(
            "UPDATE avg_tiers SET psd_mean = NULL WHERE rowid IN (SELECT rowid FROM avg_tiers "
            "WHERE bucket_start < ? AND psd_mean IS NOT NULL ORDER BY bucket_start LIMIT ?)",
            (cutoff, limit),
        )
        await self._db.commit()
        return int(cursor.rowcount)

    @_guarded_write
    async def _delete_older_chunk(self, table: str, cutoff: str, limit: int) -> int:
        assert self._db is not None
        col = _RETENTION_TABLES[table]
        cursor = await self._db.execute(
            f"DELETE FROM {table} WHERE rowid IN "
            f"(SELECT rowid FROM {table} WHERE {col} < ? ORDER BY {col} LIMIT ?)",
            (cutoff, limit),
        )
        await self._db.commit()
        return int(cursor.rowcount)

    async def delete_older_than(
        self,
        table: str,
        days: int,
        *,
        chunk: int = RETENTION_CHUNK_ROWS,
        pause_sec: float = 0.05,
    ) -> int:
        """Delete rows of ``table`` older than ``days`` days, ``chunk`` rows per
        statement with a pause between, so the pipeline's inserts interleave.
        Raises KeyError for a table outside _RETENTION_TABLES."""
        _RETENTION_TABLES[table]  # validate before building any SQL
        cutoff = _retention_cutoff(days)
        total = 0
        while True:
            n: int = await self._delete_older_chunk(table, cutoff, chunk)
            total += n
            if n < chunk:
                break
            await asyncio.sleep(pause_sec)
        if total:
            logger.info("Retention: deleted %d %s rows older than %d days", total, table, days)
        return total

    async def file_stats(self) -> tuple[int, int]:
        """(DB file plus WAL bytes, bytes of free pages reusable without growth)."""
        assert self._db is not None
        async with self._db.execute("PRAGMA page_size") as cur:
            page_row = await cur.fetchone()
        page_size = int(page_row[0]) if page_row is not None else 0
        async with self._db.execute("PRAGMA freelist_count") as cur:
            free_row = await cur.fetchone()
        free_pages = int(free_row[0]) if free_row is not None else 0
        size = 0
        for suffix in ("", "-wal"):
            with contextlib.suppress(OSError):
                size += os.stat(self._db_path + suffix).st_size
        return size, page_size * free_pages


def _hs_run_dict(r: Any) -> dict[str, Any]:
    return {
        "id": r[0],
        "source": r[1],
        "start": r[2],
        "end": r[3],
        "ended": r[4],
        "end_reason": r[5],
        "threshold_db": r[6],
        "summary": json.loads(r[7]) if r[7] else None,
    }
