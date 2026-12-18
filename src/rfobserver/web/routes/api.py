"""JSON API + HTMX fragment endpoints."""

from __future__ import annotations

import asyncio
import csv
import html
import io
import json
import logging
import math
import os
import re
import struct
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import numpy as np
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse, Response, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST

from rfobserver.__about__ import __version__
from rfobserver.metrics.prometheus import render_sdr_temperature
from rfobserver.storage.rollup import METRICS, ROLLUP_OLDEST_KEY, Candidate, select_peaks
from rfobserver.web.routes.config import _persist_settings
from rfobserver.web.uiprefs import THEME_VALUES, UI_PREFS_KEY

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

logger = logging.getLogger(__name__)

router = APIRouter()

# Binary averaged-waterfall format v3:
#   struct "<4i": magic 0x52464F42, version 3, row_count, num_bins
#   struct "<6d": bucket_sec, min_db, max_db, total_windows, freq_start_hz, freq_step_hz
#   row_count * num_bins int16 (row-major PSD means in 0.01 dB;
#                               -32768 = empty/pruned). v2 sent float32 here.
#   row_count * struct "<8d": start_epoch, duration_sec, count, pwr_avg, pwr_max,
#                             pwr_median, pwr_std, kurtosis
# Rows are individual windows when the range has few (no averaging) or time
# buckets when it has many; the client renders each row at its own
# [start_epoch, start_epoch + duration_sec] time span.
_WATERFALL_MAGIC = 0x52464F42
_WATERFALL_VERSION = 4
_WATERFALL_NAN = -32768
# Small LRU so repeated preset navigation (same range/tuning/rows/bins) is
# instant after the first ~5-10 s aggregation of a week.
_WATERFALL_CACHE: OrderedDict[tuple[Any, ...], bytes] = OrderedDict()
_WATERFALL_CACHE_MAX = 8

_PEAKS_CACHE: OrderedDict[tuple[Any, ...], dict[str, Any]] = OrderedDict()
_PEAKS_CACHE_MAX = 8
# At minute resolution this covers 33 hours of one event dominating the range
# before the separation rule can run out of candidates.
_PEAKS_CANDIDATE_LIMIT = 2000
_PEAK_WINDOW_SEC = (900, 1800, 3600, 10800)
_PEAK_COUNT_MAX = 20


def _get_processor(request: Request) -> Any:
    return getattr(request.app.state, "processor", None)


def _get_db(request: Request) -> Any:
    return getattr(request.app.state, "database", None)


def _get_write_db(request: Request) -> Any:
    """The pipeline's write connection; the web layer's reader is query_only.

    Falls back to ``database`` when no split is configured (tests, tools).
    """
    return getattr(request.app.state, "write_database", None) or _get_db(request)


@router.get("/status")
async def status(request: Request) -> dict[str, Any]:
    proc = _get_processor(request)
    db = _get_db(request)

    capture_count = 0
    pipeline_running = False
    if proc is not None:
        capture_count = getattr(proc, "_capture_count", 0)
        pipeline_running = getattr(proc, "_running", False)

    detection_count = 0
    if db is not None:
        try:
            import aiosqlite

            async with (
                aiosqlite.connect(db._db_path) as conn,
                conn.execute("SELECT COUNT(*) FROM detections") as cur,
            ):
                row = await cur.fetchone()
                detection_count = row[0] if row else 0
        except Exception:
            detection_count = 0

    return {
        "version": __version__,
        "pipeline_running": pipeline_running,
        "capture_count": capture_count,
        "detection_count": detection_count,
    }


@router.get("/status-fragment", response_class=HTMLResponse)
async def status_fragment(request: Request) -> str:
    """Return HTML fragment for HTMX dashboard status card."""
    proc = _get_processor(request)
    settings = request.app.state.settings

    capture_count = 0
    pipeline_running = False
    if proc is not None:
        capture_count = getattr(proc, "_capture_count", 0)
        pipeline_running = getattr(proc, "_running", False)

    detection_count = 0
    db = _get_db(request)
    if db is not None:
        try:
            import aiosqlite

            async with (
                aiosqlite.connect(db._db_path) as conn,
                conn.execute("SELECT COUNT(*) FROM detections") as cur,
            ):
                row = await cur.fetchone()
                detection_count = row[0] if row else 0
        except Exception:
            pass

    freq = settings.FREQUENCY_START / 1e6
    bw = settings.BANDWIDTH / 1e6
    status_text = "Running" if pipeline_running else "Stopped"
    status_class = "status-running" if pipeline_running else "status-stopped"

    return f"""
<div class="stat-row">
    <span class="stat-label">Frequency</span>
    <span class="stat-value">{freq:.1f} MHz</span>
</div>
<div class="stat-row">
    <span class="stat-label">Bandwidth</span>
    <span class="stat-value">{bw:.1f} MHz</span>
</div>
<div class="stat-row">
    <span class="stat-label">Pipeline</span>
    <span class="stat-value {status_class}">{status_text}</span>
</div>
<div class="stat-row">
    <span class="stat-label">Captures</span>
    <span class="stat-value">{capture_count:,}</span>
</div>
<div class="stat-row">
    <span class="stat-label">Detections</span>
    <span class="stat-value">{detection_count:,}</span>
</div>
"""


def build_status_bar_html(settings: Any, active: bool = True) -> str:
    """Render the dashboard status bar.

    Shared between the HTMX page-load fetch (``GET /api/status-bar``) and
    the WebSocket heartbeat that keeps the bar fresh while live (no polling).
    ``active`` reflects the Sensor Active state; when False the bar leads with a
    "Standby" badge.
    """
    # SENSOR_NAME is a user-facing display label; HOSTNAME is the machine
    # identifier used elsewhere (capture filenames, ZMS
    # metadata). The dashboard only ever shows the friendly label.
    display_name = settings.SENSOR_NAME or settings.HOSTNAME
    freq = settings.FREQUENCY_START / 1e6
    bw = settings.BANDWIDTH / 1e6
    dur = settings.DURATION_SEC

    prefix = (
        ""
        if active
        else '<span class="status-standby">Standby</span> <span class="status-sep">&middot;</span> '
    )
    return (
        prefix + f"{display_name} "
        f'<span class="status-sep">&middot;</span> '
        f'<span class="editable-val" data-field="frequency_start" '
        f'data-raw="{settings.FREQUENCY_START}" data-suffix=" MHz">'
        f"{freq:.1f} MHz</span> "
        f'<span class="status-sep">&middot;</span> '
        f'<span class="editable-val" data-field="bandwidth" '
        f'data-raw="{settings.BANDWIDTH}" data-suffix=" MHz BW">'
        f"{bw:.0f} MHz BW</span> "
        f'<span class="status-sep">&middot;</span> '
        f'<span class="editable-val" data-field="duration_sec" '
        f'data-raw="{dur}" data-suffix="s">'
        f"{dur}s</span> capture"
    )


@router.get("/status-bar", response_class=HTMLResponse)
async def status_bar(request: Request) -> str:
    """Compact inline status bar for graph header (HTML, one-shot)."""
    supervisor = getattr(request.app.state, "supervisor", None)
    active = bool(getattr(supervisor, "active", True))
    return build_status_bar_html(request.app.state.settings, active=active)


@router.get("/metrics/sdr", response_class=Response)
async def sdr_metrics(request: Request) -> Response:
    """The SDR temperature in Prometheus text format, for a scrape.

    In web-only mode (no pipeline) and while the sensor is in Standby there is
    no reading, so only rfobs_sdr_temperature_available (0) is served.
    """
    supervisor = getattr(request.app.state, "supervisor", None)
    reading = supervisor.sdr_temperature if supervisor is not None else None
    return Response(render_sdr_temperature(reading), media_type=CONTENT_TYPE_LATEST)


@router.get("/sensor")
async def sensor_state(request: Request) -> dict[str, Any]:
    """Current sensor-active state for initial UI render.

    ``available`` is False in web-only mode (no pipeline attached), where the
    toggle cannot act and the UI should disable it.
    """
    supervisor = getattr(request.app.state, "supervisor", None)
    if supervisor is not None:
        replay = getattr(supervisor, "replay_status", lambda: None)()
        return {"active": bool(supervisor.active), "available": True, "replay": replay}
    return {
        "active": bool(request.app.state.settings.SENSOR_ACTIVE),
        "available": False,
        "replay": None,
    }


def _page_url(request: Request, port: int) -> str:
    """The URL of the page on ``port`` at the host this request was sent to."""
    host = request.url.hostname or "localhost"
    if ":" in host:  # IPv6
        host = f"[{host}]"
    return f"{request.url.scheme}://{host}{'' if port == 80 else f':{port}'}/"


_PROC_CGROUP = Path("/proc/self/cgroup")


def _under_systemd_service() -> bool:
    """True when systemd runs this process as a service, so it restarts it.

    ``INVOCATION_ID`` alone is inherited by anything started from a service
    (a shell in a unit, ``systemd-run --scope``), so where /proc exists the
    last line of ``/proc/self/cgroup`` must also end in ``.service``.
    """
    if "INVOCATION_ID" not in os.environ:
        return False
    try:
        lines = _PROC_CGROUP.read_text().strip().splitlines()
    except FileNotFoundError:
        return True  # no /proc (not Linux): INVOCATION_ID is all there is
    except OSError:
        return False
    return bool(lines) and lines[-1].rstrip().endswith(".service")


@router.post("/restart", status_code=202)
async def restart(request: Request) -> dict[str, Any]:
    """Stop the pipeline cleanly and exit with RESTART_EXIT_CODE so systemd
    starts it again, picking up the FLEET_* settings.

    409 with the reason when not under systemd (nothing would restart it),
    while a replay is active, while a recording is in progress or while the
    trigger is armed (the arm is held in memory and a restart would lose it). The answer
    carries where to go once it is back: the fleet page when the fleet is on,
    and the sensor page at the port the restart will use (it moves from 80 to
    8080 when the fleet takes 80).
    """
    if not _under_systemd_service():
        raise HTTPException(status_code=409, detail="not running under systemd; restart it by hand")
    state = request.app.state
    supervisor = getattr(state, "supervisor", None)
    if supervisor is not None and getattr(supervisor, "replay_status", lambda: None)() is not None:
        raise HTTPException(status_code=409, detail="a replay is active; stop it before restarting")
    proc = _get_processor(request)
    recording = (
        _rec_status(proc).get("state")
        if proc is not None and hasattr(proc, "recording_status")
        else None
    )
    if recording in ("recording", "finalizing"):
        raise HTTPException(
            status_code=409, detail="a recording is in progress; stop it before restarting"
        )
    # An armed trigger is not refused: it is saved to .env (TRIGGER_CONTINUOUS)
    # and re-armed at start, so a restart loses nothing.
    request_restart = getattr(state, "request_restart", None)
    if request_restart is None:
        raise HTTPException(
            status_code=409, detail="no pipeline to restart (web-only mode); restart it by hand"
        )

    from rfobserver.pipeline.fleet_child import fleet_ports

    settings = state.settings
    web_port = settings.WEB_PORT
    fleet_url: str | None = None
    if settings.FLEET_ENABLED:
        web_port, refusal = fleet_ports(settings.WEB_PORT, settings.FLEET_PORT)
        if refusal is None:
            fleet_url = _page_url(request, settings.FLEET_PORT)
    request_restart()
    return {
        "restarting": True,
        "fleet_url": fleet_url,
        "sensor_url": _page_url(request, web_port),
    }


@router.post("/sensor")
async def sensor_set(request: Request) -> dict[str, Any]:
    """Enable/disable capture + streaming; returns the confirmed state.

    Persists the intent to .env so a disabled sensor stays disabled across
    restarts. Returns 409 when no pipeline is running (web-only mode).
    """
    from rfobserver.web.routes.config import _persist_settings

    supervisor = getattr(request.app.state, "supervisor", None)
    if supervisor is None:
        raise HTTPException(status_code=409, detail="Pipeline not running")

    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid JSON") from exc
    if not isinstance(body, dict) or "active" not in body:
        raise HTTPException(status_code=400, detail="Missing 'active'")
    want = bool(body["active"])
    settings = request.app.state.settings

    if not want:
        # Persist the stop intent BEFORE awaiting set_active: if a manual stop
        # of a hung pipeline takes long enough for the watchdog to exit the
        # process (code 90), systemd must still restart into Standby rather
        # than override this stop with the last-persisted active state.
        settings.SENSOR_ACTIVE = False
        _persist_settings(settings)

    try:
        confirmed = await supervisor.set_active(want)
    except Exception as exc:
        logger.exception("Sensor toggle failed")
        raise HTTPException(status_code=500, detail=f"toggle failed: {exc}") from exc

    # Idempotent for both directions: reconfirms the final state either way.
    settings.SENSOR_ACTIVE = confirmed
    _persist_settings(settings)
    logger.info("Sensor set active=%s via API (persisted)", confirmed)
    return {"active": confirmed, "detail": "active" if confirmed else "standby"}


def _resolve_replay_path(request: Request, path_str: str) -> Path:
    settings = request.app.state.settings
    roots = []
    if settings.REPLAY_SOURCE_DIR:
        roots.append(Path(settings.REPLAY_SOURCE_DIR).resolve())
    roots.append(Path(settings.STORAGE_PATH).resolve())
    p = Path(path_str).resolve()
    if not any(p.is_relative_to(r) for r in roots):
        raise HTTPException(status_code=400, detail="Path not in an allowed replay directory")
    if not p.exists():
        raise HTTPException(status_code=404, detail="Replay file not found")
    return p


@router.post("/replay/start")
async def replay_start(request: Request) -> dict[str, Any]:
    from rfobserver.capture.receiver import ReceiverConfig
    from rfobserver.capture.replay_receiver import FileReplayReceiver
    from rfobserver.capture.sigmf_reader import load_raw

    supervisor = getattr(request.app.state, "supervisor", None)
    if supervisor is None:
        raise HTTPException(status_code=503, detail="Pipeline not available")
    settings = request.app.state.settings
    body = await request.json()

    # Managed capture (filename) -> read params from its .json; else raw path.
    filename = body.get("filename")
    if filename:
        from rfobserver.web.routes.captures import _get_storage, _validate_filename

        storage = _get_storage(request)
        base = filename.replace(".sc16", "").replace(".json", "")
        sc16 = _validate_filename(base + ".sc16", storage)
        import json as _json

        try:
            meta_text = sc16.with_suffix(".json").read_text()
        except OSError as exc:
            raise HTTPException(status_code=404, detail="Capture metadata not found") from exc
        try:
            meta = _json.loads(meta_text)
        except _json.JSONDecodeError as exc:
            raise HTTPException(status_code=400, detail="Invalid capture metadata") from exc
        path = sc16
        sample_rate = float(meta["sample_rate_hz"])
        center = float(meta["center_freq_hz"])
        gain = float(meta.get("gain_db", settings.GAIN))
        datatype = "ci16_le"
    else:
        try:
            raw_path = body["path"]
        except KeyError as exc:
            raise HTTPException(status_code=400, detail="Missing 'path'") from exc
        path = _resolve_replay_path(request, raw_path)
        try:
            sample_rate = float(body["sample_rate_hz"])
        except KeyError as exc:
            raise HTTPException(status_code=400, detail="Missing 'sample_rate_hz'") from exc
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="Invalid 'sample_rate_hz'") from exc
        center = float(body.get("center_freq_hz", 0.0))
        gain = float(body.get("gain_db", settings.GAIN))
        datatype = body.get("datatype", "ci16_le")

    if sample_rate <= 0:
        raise HTTPException(status_code=400, detail="sample_rate_hz must be positive")

    speed = float(body.get("speed", 1.0))
    loop = bool(body.get("loop", False))
    cap = load_raw(path, datatype=datatype, sample_rate_hz=sample_rate, center_freq_hz=center)
    rx_cfg = ReceiverConfig(gain_db=int(gain), bandwidth_hz=int(sample_rate), duration_sec=1.0)
    receiver = FileReplayReceiver(
        cap, rx_cfg, paced=True, loop=loop, speed=speed, source_name=Path(path).name
    )

    # Snapshot the pre-replay tuning only on the first start of a replay session.
    # A second /replay/start without an intervening /replay/stop must NOT
    # overwrite the snapshot with the already-mutated (replay) tuning, or
    # /replay/stop would restore the wrong state and could unintentionally
    # re-activate the live SDR.
    if getattr(request.app.state, "_replay_snapshot", None) is None:
        snap = {
            k: getattr(settings, k)
            for k in ("BANDWIDTH", "FREQUENCY_START", "FREQUENCY_STEP", "FREQUENCY_END", "GAIN")
        }
        snap["_active"] = bool(supervisor.active)
        request.app.state._replay_snapshot = snap
    object.__setattr__(settings, "BANDWIDTH", int(sample_rate))
    object.__setattr__(settings, "FREQUENCY_START", int(center))
    object.__setattr__(settings, "FREQUENCY_STEP", 0)
    object.__setattr__(settings, "FREQUENCY_END", int(center))
    object.__setattr__(settings, "GAIN", int(gain))

    try:
        await supervisor.start_replay(receiver)
    except Exception as exc:
        # Don't leave `settings` mutated to the capture's tuning (and the
        # snapshot dangling) if the pipeline never actually started replaying.
        fail_snap = getattr(request.app.state, "_replay_snapshot", None)
        if fail_snap is not None:
            fail_snap.pop("_active", None)
            for k, v in fail_snap.items():
                object.__setattr__(settings, k, v)
            request.app.state._replay_snapshot = None
        logger.exception("start_replay failed; restored pre-replay settings")
        raise HTTPException(status_code=500, detail=f"start_replay failed: {exc}") from exc
    return {"replay": supervisor.replay_status()}


@router.post("/replay/stop")
async def replay_stop(request: Request) -> dict[str, Any]:
    supervisor = getattr(request.app.state, "supervisor", None)
    if supervisor is None:
        raise HTTPException(status_code=503, detail="Pipeline not available")
    await supervisor.stop_replay()
    settings = request.app.state.settings
    snap = getattr(request.app.state, "_replay_snapshot", None)
    prior_active = False
    if snap:
        prior_active = bool(snap.pop("_active", False))
        for k, v in snap.items():
            object.__setattr__(settings, k, v)
        request.app.state._replay_snapshot = None
        # Restore the pre-replay tuning to .env now. Any threshold edits made
        # via the replay banner while replaying were applied to `settings` in
        # memory but never persisted (see apply_config); persist here so they
        # survive a restart alongside the correct (pre-replay) tuning.
        from rfobserver.web.routes.config import _persist_settings

        _persist_settings(settings)
    if prior_active:
        await supervisor.set_active(True)
    return {"replay": None}


@router.post("/replay/speed")
async def replay_speed(request: Request) -> dict[str, Any]:
    supervisor = getattr(request.app.state, "supervisor", None)
    rx = getattr(supervisor, "receiver", None) if supervisor is not None else None
    if supervisor is None or supervisor.replay_status() is None or rx is None:
        raise HTTPException(status_code=409, detail="No active replay")
    body = await request.json()
    try:
        speed = float(body["speed"])
    except KeyError as exc:
        raise HTTPException(status_code=400, detail="Missing 'speed'") from exc
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail="Invalid 'speed'") from exc
    rx.set_speed(speed)
    return {"replay": supervisor.replay_status()}


@router.post("/replay/record")
async def replay_record(request: Request) -> dict[str, Any]:
    """Opt in/out of recording IQ during an active replay (manual record only).

    Lets a replay be recorded so the SSM `.dat` becomes a real capture on
    disk. 409 when no replay is active.
    """
    supervisor = getattr(request.app.state, "supervisor", None)
    if supervisor is None or supervisor.replay_status() is None:
        raise HTTPException(status_code=409, detail="No active replay")
    proc = _get_processor(request)
    if proc is None:
        raise HTTPException(status_code=409, detail="No active processor")
    body = await request.json()
    on = bool(body.get("on", False))
    if on:
        proc.set_replay_recording(True)
        # begin() snapshots the pre-trigger buffer — keep it off the event loop.
        await asyncio.to_thread(proc.start_recording)
        return _raise_if_refused(proc)
    await asyncio.to_thread(proc.stop_recording)
    proc.set_replay_recording(False)
    return _rec_status(proc)


@router.post("/trigger")
async def trigger_capture(request: Request) -> dict[str, str]:
    """Activate manual IQ capture trigger (backward compat)."""
    proc = _get_processor(request)
    if proc is not None and hasattr(proc, "manual_trigger"):
        await asyncio.to_thread(proc.manual_trigger)
        _raise_if_refused(proc)
        return {"status": "triggered"}
    return {"status": "not_supported", "detail": "Streaming mode not active"}


@router.post("/trigger/stop")
async def stop_trigger(request: Request) -> dict[str, str]:
    """Deactivate manual IQ capture trigger (backward compat)."""
    proc = _get_processor(request)
    if proc is not None and hasattr(proc, "stop_trigger"):
        # stop_recording waits for finalization — blocking file I/O, keep it
        # off the event loop.
        await asyncio.to_thread(proc.stop_trigger)
        return {"status": "stopped"}
    return {"status": "not_supported", "detail": "Streaming mode not active"}


# -- Recording API --


def _idle_status() -> dict[str, Any]:
    return {"state": "idle", "file": None, "bytes": 0, "duration_sec": 0}


def _rec_status(proc: Any) -> dict[str, Any]:
    result: dict[str, Any] = proc.recording_status()
    return result


def _raise_if_refused(proc: Any) -> dict[str, Any]:
    """The recording status, or 409 when storage refused the start/arm."""
    st = _rec_status(proc)
    refused = st.get("refused")
    # isinstance: a MagicMock processor (web route tests) returns a truthy mock.
    if isinstance(refused, str) and st.get("state") not in ("recording", "finalizing", "armed"):
        raise HTTPException(status_code=409, detail=refused)
    return st


@router.get("/recording/status")
async def recording_status(request: Request) -> dict[str, Any]:
    """Get current recording state."""
    proc = _get_processor(request)
    if proc is not None and hasattr(proc, "recording_status"):
        return _rec_status(proc)
    return _idle_status()


@router.post("/recording/start")
async def recording_start(request: Request) -> dict[str, Any]:
    """Start recording IQ data immediately."""
    proc = _get_processor(request)
    if proc is not None and hasattr(proc, "start_recording"):
        # begin() snapshots the pre-trigger buffer — keep it off the event loop.
        await asyncio.to_thread(proc.start_recording)
        return _raise_if_refused(proc)
    return _idle_status()


def _persist_arm(request: Request) -> None:
    """Persist the arm state (TRIGGER_CONTINUOUS) like a config change, so it
    survives a restart. Skipped during a replay, whose settings hold the
    capture's tuning; /api/replay/stop persists them afterwards."""
    supervisor = getattr(request.app.state, "supervisor", None)
    if supervisor is not None and getattr(supervisor, "replay_status", lambda: None)() is not None:
        return
    _persist_settings(request.app.state.settings)


@router.post("/recording/arm")
async def recording_arm(request: Request) -> dict[str, Any]:
    """Arm the power trigger: a capture starts whenever power exceeds the
    threshold, and the trigger stays armed until disarmed."""
    proc = _get_processor(request)
    if proc is not None and hasattr(proc, "arm_trigger"):
        proc.arm_trigger()
        _persist_arm(request)
        return _raise_if_refused(proc)
    return _idle_status()


@router.post("/recording/disarm")
async def recording_disarm(request: Request) -> dict[str, Any]:
    """Disarm the power trigger. A capture in progress keeps running."""
    proc = _get_processor(request)
    if proc is not None and hasattr(proc, "disarm_trigger"):
        proc.disarm_trigger()
        _persist_arm(request)
        return _rec_status(proc)
    return _idle_status()


@router.post("/recording/stop")
async def recording_stop(request: Request) -> dict[str, Any]:
    """Stop the capture in progress. The arm state is unchanged."""
    proc = _get_processor(request)
    if proc is not None and hasattr(proc, "stop_recording"):
        # Finalizing a recording does blocking file I/O; keep it off the event
        # loop so the WebSocket/heartbeat stay responsive.
        await asyncio.to_thread(proc.stop_recording)
        return _rec_status(proc)
    return _idle_status()


@router.post("/storage/set-path")
async def set_storage_path(request: Request) -> dict[str, Any]:
    """Set the storage path for IQ captures.

    Creates the directory if it doesn't exist. Validates write access
    by writing and removing a test file.
    """
    from pathlib import Path

    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid JSON") from exc

    new_path = body.get("path", "").strip()
    if not new_path:
        raise HTTPException(status_code=400, detail="Path is required")

    target = Path(new_path)

    # Create directory structure if it doesn't exist
    try:
        target.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Cannot create directory: {exc}",
        ) from exc

    # Verify write access with a test file
    test_file = target / ".rfobs_write_test"
    try:
        test_file.write_text("test")
        test_file.unlink()
    except OSError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"No write access to {new_path}: {exc}",
        ) from exc

    # Update settings and local storage
    settings = request.app.state.settings
    object.__setattr__(settings, "STORAGE_PATH", new_path)

    # Update LocalStorage instance on the processor if available
    proc = _get_processor(request)
    storage = getattr(request.app.state, "local_storage", None)
    if storage is None and proc is not None:
        storage = getattr(proc, "_storage", None)
    if storage is not None:
        # Re-points auto/ and manual/ too, and indexes the new location (one
        # scan, off the event loop).
        await asyncio.to_thread(storage.set_storage_path, target)

    # Persist to .env
    from rfobserver.web.routes.config import _persist_settings

    _persist_settings(settings)

    logger.info("Storage path set to: %s", new_path)
    return {"status": "ok", "path": new_path, "message": f"Storage path set to {new_path}"}


@router.post("/storage/clear-degraded")
async def storage_clear_degraded(request: Request) -> dict[str, Any]:
    """Acknowledge a storage failure: clears the sticky degraded flag (and the
    last write error). The flag stays set after space recovers until this is
    called, so the evidence survives until someone has seen it.

    Persisted at once (a restart right after a clear must not bring the flag
    back), with the governor's values after the clear rather than blanks: a
    write error reported in between is kept. A failed write is retried by the
    next storage tick."""
    from rfobserver.storage.governor import persist_degraded_change

    gov = getattr(request.app.state, "storage_governor", None)
    if gov is None:
        raise HTTPException(status_code=409, detail="Storage governor not running")
    gov.clear_degraded()
    wdb = getattr(request.app.state, "write_database", None)
    if wdb is not None:
        try:
            await persist_degraded_change(gov, wdb)
        except Exception:
            logger.exception("Could not persist the cleared storage flag; retrying next tick")
    result: dict[str, Any] = gov.state.to_health()
    return result


# -- ZMS status/toggle --


def build_zms_status_payload(settings: Any, proc: Any) -> dict[str, Any]:
    """Same shape as ``GET /api/zms/status`` — reused by the WS heartbeat.

    ``enabled`` reflects user intent (``settings.ZMS_ENABLED`` persisted via
    .env, AND ``settings.zms`` valid). ``connected`` reflects runtime state —
    whether a ZmsMonitor is currently attached to the processor.
    """
    zms = getattr(proc, "_zms_monitor", None) if proc else None
    enabled = bool(settings.ZMS_ENABLED and settings.zms)
    from rfobserver.zms.annotations import AnnotationSender

    sender = getattr(proc, "_annotations", None) if proc else None
    annotations: dict[str, Any] = {"enabled": bool(settings.ZMS_ANNOTATIONS_ENABLED)}
    if isinstance(sender, AnnotationSender):
        annotations.update(sender.status())
    if zms is None:
        return {
            "enabled": enabled,
            "connected": False,
            "message_count": 0,
            "last_sent": None,
            "monitor_id": settings.ZMS_MONITOR_ID,
            "missing": settings.zms_missing,
            "annotations": annotations,
        }
    return {
        "enabled": enabled,
        "connected": True,
        "message_count": zms.message_count,
        "last_sent": f"{zms.message_count} observations sent",
        "monitor_id": settings.ZMS_MONITOR_ID,
        "missing": settings.zms_missing,
        "op_status": getattr(zms, "_op_status", "unknown"),
        "annotations": annotations,
    }


@router.get("/zms/status")
async def zms_status(request: Request) -> dict[str, Any]:
    """Get ZMS connection status."""
    return build_zms_status_payload(request.app.state.settings, _get_processor(request))


@router.post("/zms/enable")
async def zms_enable(request: Request) -> dict[str, Any]:
    """Enable ZMS monitor + persist the intent to .env."""
    from rfobserver.web.routes.config import _persist_settings

    settings = request.app.state.settings
    proc = _get_processor(request)

    if proc is None:
        return {"status": "error", "detail": "Pipeline not running"}

    if settings.zms is None:
        missing = ", ".join(settings.zms_missing)
        return {"status": "error", "detail": f"ZMS settings incomplete: missing {missing}"}

    if getattr(proc, "_zms_monitor", None) is None:
        from rfobserver.zms.monitor import ZmsMonitor

        zms = ZmsMonitor(settings.zms)
        await zms.start()
        proc._zms_monitor = zms

    object.__setattr__(settings, "ZMS_ENABLED", True)
    _persist_settings(settings)
    logger.info("ZMS monitor enabled via API (persisted)")
    return {"status": "enabled"}


@router.post("/zms/disable")
async def zms_disable(request: Request) -> dict[str, Any]:
    """Disable ZMS monitor + persist the intent to .env."""
    from rfobserver.web.routes.config import _persist_settings

    settings = request.app.state.settings
    proc = _get_processor(request)
    if proc is None:
        return {"status": "error", "detail": "Pipeline not running"}

    zms = getattr(proc, "_zms_monitor", None)
    if zms is not None:
        await zms.stop()
        proc._zms_monitor = None

    object.__setattr__(settings, "ZMS_ENABLED", False)
    _persist_settings(settings)
    logger.info("ZMS monitor disabled via API (persisted)")
    return {"status": "disabled"}


def _format_capture(r: dict[str, Any]) -> str:
    """Compact SDR capture-context label, e.g. '915.0 MHz / 56 MHz / 40 dB'.

    Renders '--' when a capture has no SDR context (pre-migration detections).
    """
    center = r.get("sdr_center_freq_hz")
    if center is None:
        return "--"
    parts = [f"{center / 1e6:.1f} MHz"]
    sr = r.get("sample_rate_hz")
    if sr is not None:
        parts.append(f"{sr / 1e6:.0f} MHz")
    gain = r.get("gain_db")
    if gain is not None:
        parts.append(f"{gain:.0f} dB")
    return " / ".join(parts)


def _int_param(raw: str | None, default: int, name: str) -> int:
    """Parse an integer query param, or answer 400 if it is not one.

    A bare int() here raises ValueError, which Starlette turns into a 500, so a
    typo in a URL reads as a server fault. Unlike _opt_float below, a bad value
    is not silently treated as absent: these bound how much work the query does,
    so quietly substituting a default would hide the mistake.
    """
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"{name} must be an integer") from exc


def _bucket_param(raw: str | None, since: datetime, until: datetime, max_rows: int) -> float | None:
    """Parse the optional forced ``bucket_sec`` (the live poll's tail fetch).

    It must be a positive number giving at most ``max_rows + 1`` buckets over
    the range (one extra for an unaligned edge), so a URL cannot force a grid
    that allocates millions of buckets.
    """
    if raw is None or raw == "":
        return None
    try:
        value = float(raw)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="bucket_sec must be a number") from exc
    span = (until - since).total_seconds()
    if not math.isfinite(value) or value <= 0 or span / value > max_rows + 1:
        raise HTTPException(
            status_code=400, detail="bucket_sec must give at most max_rows + 1 buckets"
        )
    return value


def _opt_float(raw: str | None) -> float | None:
    """Parse an optional numeric query param; '' (the 'All' filter) → None."""
    if raw is None or raw == "":
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def _opt_dt(raw: str | None) -> datetime | None:
    """Parse an ISO 8601 timestamp query param, or None when empty/invalid.

    Browser ``toISOString()`` timestamps end in ``Z``, which Python 3.10's
    fromisoformat rejects (the Z suffix is accepted only from 3.11), so a
    trailing ``Z``/``z`` is normalized to ``+00:00`` first.
    """
    if raw is None or raw == "":
        return None
    if raw.endswith(("Z", "z")):
        raw = raw[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(raw)
    except ValueError:
        return None


class InvalidTimeFilterError(ValueError):
    """A non-empty Start/Stop filter value that is not an ISO 8601 time."""


# Fractional seconds of any length; Python 3.10's fromisoformat takes only 3 or 6.
_FRACTION_RE = re.compile(r"(\d{2}:\d{2}:\d{2})\.(\d+)")


def _opt_utc_dt(raw: str | None) -> datetime | None:
    """Parse a Detections-page Start/Stop (UTC) value into an aware UTC datetime.

    ``<input type="datetime-local">`` submits naive values such as
    ``2026-03-01T12:00`` or ``2026-03-01T12:00:30``. The page labels them UTC,
    so a naive value is taken as UTC; an explicit offset or ``Z`` is honoured
    and converted. Empty means no bound; anything else that does not parse
    raises InvalidTimeFilterError rather than silently dropping the bound.
    """
    if raw is None or raw.strip() == "":
        return None
    text = raw.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    text = _FRACTION_RE.sub(lambda m: f"{m.group(1)}.{(m.group(2) + '000000')[:6]}", text, 1)
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise InvalidTimeFilterError(f"invalid time: {raw!r}") from exc
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _opt_bool(raw: str | None) -> bool | None:
    """'true'/'false' filter value -> bool; '' (All) or anything else -> None."""
    if raw is None:
        return None
    v = raw.strip().lower()
    if v == "true":
        return True
    if v == "false":
        return False
    return None


def _opt_str(raw: str | None) -> str | None:
    """Optional string filter; '' (the 'All' option) -> None."""
    if raw is None or raw == "":
        return None
    return raw


def _detection_filters(
    *,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
    attributed: str | None = None,
    model: str | None = None,
    start: str | None = None,
    stop: str | None = None,
    status: str | None = None,
) -> dict[str, Any]:
    """query_detections / duration_histogram kwargs for the Detections filters.

    Raises InvalidTimeFilterError for an unparseable non-empty start/stop.
    """
    return {
        "status": _opt_str(status),
        "sdr_center_freq": _opt_float(sdr_center),
        "sample_rate": _opt_float(sample_rate),
        "gain": _opt_float(gain),
        "attributed": _opt_bool(attributed),
        "model": _opt_str(model),
        "since": _opt_utc_dt(start),
        "until": _opt_utc_dt(stop),
    }


def _is_attributed(r: dict[str, Any]) -> bool:
    """rtl_433 decoded the burst: its model is set and non-empty."""
    return bool(r.get("model"))


@router.get("/detections", response_class=HTMLResponse)
async def detections_fragment(
    request: Request,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
    duration_min: str | None = None,
    duration_max: str | None = None,
    attributed: str | None = None,
    model: str | None = None,
    start: str | None = None,
    stop: str | None = None,
    view: str | None = None,
) -> str:
    """Return HTML table rows for the HTMX detections tables.

    Optional query params filter by SDR capture context so detections can be
    categorized by tuning config; with none supplied the table is unfiltered
    (the dashboard's Recent Detections table relies on that). Params are strings
    so the filter form's empty 'All' option round-trips cleanly. duration_min/max
    narrow the table to a histogram bucket (half-open [min, max)). attributed,
    model and start/stop (UTC; start inclusive, stop exclusive) are the
    Detections page filters.

    ``view=full`` (the Detections page) adds the Attributed and Burst
    Attribution columns; without it the six dashboard columns are unchanged.
    """
    full = view == "full"
    ncols = 8 if full else 6
    db = _get_db(request)
    if db is None:
        return (
            f'<tr><td colspan="{ncols}" class="placeholder-text">Database not connected</td></tr>'
        )

    try:
        filters = _detection_filters(
            sdr_center=sdr_center,
            sample_rate=sample_rate,
            gain=gain,
            attributed=attributed,
            model=model,
            start=start,
            stop=stop,
        )
    except InvalidTimeFilterError:
        return (
            f'<tr><td colspan="{ncols}" class="placeholder-text">Invalid start/stop time</td></tr>'
        )

    try:
        rows = await db.query_detections(
            limit=50,
            min_duration_ms=_opt_float(duration_min),
            max_duration_ms=_opt_float(duration_max),
            **filters,
        )
    except Exception:
        return (
            f'<tr><td colspan="{ncols}" class="placeholder-text">Error loading detections</td></tr>'
        )

    if not rows:
        return f'<tr><td colspan="{ncols}" class="placeholder-text">No detections yet</td></tr>'

    esc = html.escape
    html_rows = []
    for r in rows:
        freq_mhz = r.get("center_freq_hz", 0) / 1e6
        bw_mhz = r.get("bandwidth_hz", 0) / 1e6
        dur = r.get("duration_ms", 0)
        peak = r.get("peak_power_db", 0)
        # The Detections page shows start_time, the field its Start/Stop (UTC)
        # filters range on; the dashboard keeps its detection timestamp.
        if full:
            ts = r.get("start_time", "--")
        else:
            ts = r.get("detection_timestamp", r.get("start_time", "--"))
        extra = ""
        if full:
            # model comes from rtl_433 decoding over-the-air data: untrusted.
            attributed_cell = "true" if _is_attributed(r) else "false"
            extra = f"<td>{attributed_cell}</td><td>{esc(str(r.get('model') or ''))}</td>"
        html_rows.append(
            f"<tr>"
            f"<td>{esc(str(ts))}</td>"
            f"<td>{freq_mhz:.2f} MHz</td>"
            f"<td>{bw_mhz:.2f} MHz</td>"
            f"<td>{dur:.2f} ms</td>"
            f"<td>{peak:.1f} dB</td>"
            f"<td>{esc(_format_capture(r))}</td>"
            f"{extra}"
            f"</tr>"
        )

    return "\n".join(html_rows)


# Rows fetched per DB round trip while streaming the CSV export.
CSV_PAGE_SIZE = 1000

# Spreadsheet apps evaluate a cell starting with one of these as a formula.
# Text fields can carry over-the-air data (the rtl_433 model and payload), so
# such values get a leading single quote. Numbers are never touched.
_CSV_FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")


def _csv_cell(v: Any) -> Any:
    if v is None:
        return ""
    # lstrip: spreadsheets also evaluate " =..." after trimming the space.
    if isinstance(v, str) and (
        v.startswith(_CSV_FORMULA_PREFIXES) or v.lstrip().startswith(_CSV_FORMULA_PREFIXES)
    ):
        return "'" + v
    return v


@router.get("/detections.csv", response_model=None)
async def detections_csv(
    request: Request,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
    duration_min: str | None = None,
    duration_max: str | None = None,
    attributed: str | None = None,
    model: str | None = None,
    start: str | None = None,
    stop: str | None = None,
    status: str | None = None,
) -> StreamingResponse:
    """Every detection matching the Detections page filters, as a CSV download.
    ``status`` (decoded, tried or not_tried) narrows as the page's type rows do.

    Streams newest first in CSV_PAGE_SIZE pages with a (start_time, id) keyset
    cursor, so a long history is never held in memory. Columns are every
    detections column plus the derived ``attributed`` (true/false) and
    ``burst_attribution`` (the rtl_433 model, or empty).
    """
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")

    try:
        filters = _detection_filters(
            sdr_center=sdr_center,
            sample_rate=sample_rate,
            gain=gain,
            attributed=attributed,
            model=model,
            start=start,
            stop=stop,
            status=status,
        )
    except InvalidTimeFilterError as exc:
        raise HTTPException(status_code=400, detail="Invalid start/stop time") from exc
    filters["min_duration_ms"] = _opt_float(duration_min)
    filters["max_duration_ms"] = _opt_float(duration_max)
    columns: list[str] = await db.detection_columns()
    page_size = CSV_PAGE_SIZE

    async def body() -> AsyncIterator[str]:
        buf = io.StringIO()
        writer = csv.writer(buf)

        def flush() -> str:
            out = buf.getvalue()
            buf.seek(0)
            buf.truncate(0)
            return out

        writer.writerow([*columns, "attributed", "burst_attribution"])
        yield flush()
        cursor: tuple[str, int] | None = None
        while True:
            try:
                rows = await db.query_detections(limit=page_size, before=cursor, **filters)
                for r in rows:
                    writer.writerow(
                        [
                            *(_csv_cell(r.get(c)) for c in columns),
                            "true" if _is_attributed(r) else "false",
                            _csv_cell(r.get("model") or ""),
                        ]
                    )
            except Exception:
                # Headers are already sent, so the status cannot change: mark
                # the file itself as incomplete instead of ending it silently.
                logger.exception("detections.csv export failed mid-stream")
                buf.seek(0)
                buf.truncate(0)
                yield "# export truncated: error\n"
                return
            if not rows:
                return
            yield flush()
            if len(rows) < page_size:
                return
            cursor = (rows[-1]["start_time"], rows[-1]["id"])

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return StreamingResponse(
        body(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="detections_{stamp}.csv"'},
    )


@router.get("/detections.json", response_model=None)
async def detections_json(
    request: Request,
    limit: int = 200,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    since: str | None = None,
    until: str | None = None,
    attributed: str | None = None,
    model: str | None = None,
    hs_run: str | None = None,
) -> dict[str, list[dict[str, Any]]] | Response:
    """JSON detections for external tooling (e.g. the OTA burst validator) and
    the fleet's Detections page.

    Sibling of the HTML ``/detections`` fragment so non-browser clients don't
    scrape HTML. Rows are ``query_detections`` dicts (center_freq_hz,
    peak_freq_hz, bandwidth_hz, duration_ms, peak_power_db, start/stop_time,
    sdr context, model and attribution), newest first. ``since``/``until``
    scope by detection start_time (``until`` exclusive, so the fleet pages
    with it); ``attributed`` ('true'/'false') and ``model`` as on the
    Detections page; ``hs_run`` limits to one high-sensitivity run's rows
    (``any``: every run's).
    """
    db = _get_db(request)
    if db is None:
        return {"detections": []}
    async with request.app.state.lists_sem:
        if await request.is_disconnected():
            return Response(status_code=499)
        try:
            rows = await db.query_detections(
                limit=limit,
                sdr_center_freq=_opt_float(sdr_center),
                sample_rate=_opt_float(sample_rate),
                since=_opt_dt(since),
                until=_opt_dt(until),
                attributed=_opt_bool(attributed),
                model=_opt_str(model),
                hs_run=_opt_str(hs_run),
            )
        except Exception:
            logger.exception("detections.json query failed")
            return {"detections": []}
    return {"detections": [dict(r) for r in rows]}


# The Detections page's colour for this sensor's series (the fleet gives each
# sensor its own).
_SENSOR_COLOUR = "#0a84ff"


def _sensor_meta(request: Request) -> dict[str, Any]:
    s = request.app.state.settings
    return {"id": s.HOSTNAME, "label": s.SENSOR_NAME or s.HOSTNAME, "colour": _SENSOR_COLOUR}


@router.get("/detections/list")
async def detections_list(
    request: Request,
    since: str,
    until: str,
    limit: int = 100,
    model: str | None = None,
    status: str | None = None,
    duration_min: str | None = None,
    duration_max: str | None = None,
) -> dict[str, Any]:
    """The Detections page's list: the newest ``limit`` detections in
    [since, until), shaped as the fleet's /fleet/api/detections (one sensor).
    ``status`` is decoded, tried or not_tried; duration_min/max narrow to a
    histogram bar, [min, max) ms. Page on with until = the response's
    next_before."""
    from rfobserver.fleet.detections import merge

    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    try:
        since_dt = _opt_utc_dt(since)
        until_dt = _opt_utc_dt(until)
    except InvalidTimeFilterError as exc:
        raise HTTPException(status_code=400, detail="Invalid since/until time") from exc
    limit = max(1, min(limit, 500))
    rows = await db.query_detections(
        limit=limit,
        since=since_dt,
        until=until_dt,
        model=_opt_str(model),
        status=_opt_str(status),
        min_duration_ms=_opt_float(duration_min),
        max_duration_ms=_opt_float(duration_max),
    )
    out = merge([(_sensor_meta(request), rows)], limit)
    more = len(out) >= limit
    return {"rows": out, "next_before": out[-1]["start_time"] if more else None, "errors": {}}


@router.get("/detection")
async def detection_one(
    request: Request, burst_id: str, start_time: str, download: bool = False
) -> Response:
    """One detection with its full attribution record, shaped as the fleet's
    /fleet/api/detection (the Detections page popup, and its download)."""
    from rfobserver.fleet.detections import detection_doc, download_headers

    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    try:
        start = datetime.fromisoformat(start_time)
    except ValueError:
        raise HTTPException(status_code=400, detail="invalid start_time") from None
    rows = await db.query_detections(limit=50, since=start, until=start + timedelta(milliseconds=1))
    row = next((r for r in rows if r.get("burst_id") == burst_id), None)
    if row is None:
        raise HTTPException(status_code=404, detail="detection not found (pruned?)")
    meta = _sensor_meta(request)
    doc = detection_doc({"id": meta["id"], "label": meta["label"]}, dict(row))
    headers = download_headers(meta["id"], burst_id) if download else {}
    return Response(
        content=json.dumps(doc, indent=2), media_type="application/json", headers=headers
    )


@router.get("/averaged")
async def averaged_list(
    request: Request,
    since: str | None = None,
    until: str | None = None,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
    limit: str | None = None,
) -> dict[str, Any]:
    """Averaged windows in a datetime/tuning range (no PSD blobs)."""
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    rows = await db.query_avg_windows(
        since=_opt_dt(since),
        until=_opt_dt(until),
        sdr_center_freq=_opt_float(sdr_center),
        sample_rate=_opt_float(sample_rate),
        gain=_opt_float(gain),
        limit=int(limit) if limit else 500,
    )
    return {"windows": rows}


def _pack_waterfall(result: dict[str, Any]) -> bytes:
    """Pack query_avg_waterfall output into the binary body format."""
    buckets = result["buckets"]
    rows = result["psd_rows"]
    n = len(buckets)
    nb = result["num_bins"]
    header = struct.pack("<4i", _WATERFALL_MAGIC, _WATERFALL_VERSION, n, nb)
    meta = struct.pack(
        "<6d",
        result["bucket_sec"],
        result["min_db"],
        result["max_db"],
        result["total_windows"],
        result["freq_start_hz"],
        result["freq_step_hz"],
    )
    # 0.1 dB steps, as Live sends: the readouts show one decimal. Finer steps
    # only carry noise that gzip cannot compress (0.01 dB made a 15 minute
    # range 3.4x larger on the wire).
    arr = np.asarray(rows, dtype=np.float64).reshape(n, nb)
    nan = np.isnan(arr)
    q = np.clip(np.round(np.where(nan, 0.0, arr) * 10.0), -32767, 32767)
    psd = bytes(np.where(nan, _WATERFALL_NAN, q).astype("<i2").tobytes())
    stats = b"".join(
        struct.pack(
            "<8d",
            b["start_epoch"],
            b["duration_sec"],
            float(b["count"]),
            b["pwr_avg"],
            b["pwr_max"],
            b["pwr_median"],
            b["pwr_std"],
            b["kurtosis"],
        )
        for b in buckets
    )
    return header + meta + psd + stats


def _waterfall_cached(key: tuple[Any, ...], result: dict[str, Any]) -> bytes:
    payload = _pack_waterfall(result)
    _WATERFALL_CACHE[key] = payload
    _WATERFALL_CACHE.move_to_end(key)
    while len(_WATERFALL_CACHE) > _WATERFALL_CACHE_MAX:
        _WATERFALL_CACHE.popitem(last=False)
    return payload


def _parse_range(since: str, until: str) -> tuple[datetime, datetime]:
    since_dt = _opt_dt(since)
    until_dt = _opt_dt(until)
    if since_dt is None or until_dt is None or since_dt >= until_dt:
        raise HTTPException(
            status_code=400, detail="since/until must be valid ISO times with since < until"
        )
    return since_dt, until_dt


@router.get("/averaged/waterfall")
async def averaged_waterfall(
    request: Request,
    since: str,
    until: str,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
    max_rows: str | None = None,
    max_bins: str | None = None,
    bucket_sec: str | None = None,
) -> Response:
    """Averaged-window waterfall over a range, as one binary body.

    The response is the header + meta + int16 centi-dB PSD rows + float64
    per-bucket stats (little-endian). Buckets are time-averaged on the server,
    so a full 600 x 512 range is ~0.65 MB before gzip. ``bucket_sec`` forces
    the grid for the live poll's tail fetch.
    """
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    since_dt, until_dt = _parse_range(since, until)
    mr = max(1, min(2000, _int_param(max_rows, 600, "max_rows")))
    mb = max(2, min(2048, _int_param(max_bins, 512, "max_bins")))
    forced = _bucket_param(bucket_sec, since_dt, until_dt, mr)
    key = (since, until, sdr_center, sample_rate, gain, mr, mb, forced)
    cached = _WATERFALL_CACHE.get(key)
    if cached is not None:
        return Response(content=cached, media_type="application/octet-stream")
    async with request.app.state.waterfall_sem:
        if await request.is_disconnected():
            return Response(status_code=499)
        cached = _WATERFALL_CACHE.get(key)
        if cached is not None:
            return Response(content=cached, media_type="application/octet-stream")
        result = await db.query_avg_waterfall(
            since=since_dt,
            until=until_dt,
            sdr_center_freq=_opt_float(sdr_center),
            sample_rate=_opt_float(sample_rate),
            gain=_opt_float(gain),
            max_rows=mr,
            max_bins=mb,
            bucket_sec=forced,
        )
    return Response(content=_waterfall_cached(key, result), media_type="application/octet-stream")


@router.get("/averaged/stats", response_model=None)
async def averaged_stats(
    request: Request,
    since: str,
    until: str,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
    max_points: str | None = None,
    bucket_sec: str | None = None,
) -> dict[str, Any] | Response:
    """Scalar stats timeline for a range (blob-independent, works after PSD
    retention prunes the blobs)."""
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    since_dt, until_dt = _parse_range(since, until)
    mp = _int_param(max_points, 600, "max_points")
    forced = _bucket_param(bucket_sec, since_dt, until_dt, mp)
    async with request.app.state.stats_sem:
        if await request.is_disconnected():
            return Response(status_code=499)
        result: dict[str, Any] = await db.query_avg_stats(
            since=since_dt,
            until=until_dt,
            sdr_center_freq=_opt_float(sdr_center),
            sample_rate=_opt_float(sample_rate),
            gain=_opt_float(gain),
            max_points=mp,
            bucket_sec=forced,
        )
    return result


def _as_utc(value: datetime) -> datetime:
    """Treat a naive datetime as UTC.

    Stored timestamps are timezone-aware, query parameters may not be, and
    comparing the two raises TypeError.
    """
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


# Must stay registered before the parameterised `/averaged/{window_id}` route
# below: Starlette matches routes in registration order, and `{window_id}` is
# typed int, so a later registration here would 422 on the literal "peaks".
@router.get("/averaged/peaks", response_model=None)
async def averaged_peaks(
    request: Request,
    since: str,
    until: str,
    window_sec: str | None = None,
    count: str | None = None,
    metric: str | None = None,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
) -> dict[str, Any] | Response:
    """Strongest separated events in a range, for the Dashboard's peak finder.

    Reads the avg_minutes rollup, so cost depends on the number of minutes in
    the range rather than on the number of windows.
    """
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    since_dt, until_dt = _parse_range(since, until)
    since_dt, until_dt = _as_utc(since_dt), _as_utc(until_dt)

    window = _int_param(window_sec, 1800, "window_sec")
    if window not in _PEAK_WINDOW_SEC:
        raise HTTPException(
            status_code=400, detail=f"window_sec must be one of {list(_PEAK_WINDOW_SEC)}"
        )
    n = _int_param(count, 10, "count")
    if not 1 <= n <= _PEAK_COUNT_MAX:
        raise HTTPException(status_code=400, detail=f"count must be 1 to {_PEAK_COUNT_MAX}")
    metric_name = metric or "pwr_max"
    if metric_name not in METRICS:
        raise HTTPException(status_code=400, detail=f"metric must be one of {list(METRICS)}")

    # Both `since` and `until` are quantised to the minute in the key (matching
    # the rollup's own minute buckets). averaged.js derives `since` from
    # `Date.now() - lookback`, so it is just as fresh to the millisecond as
    # `until` on every search; quantising only `until` left the key changing on
    # every request and the cache never hit. The exact since_dt/until_dt are
    # still what gets queried below.
    since_minute = since[:16]
    until_minute = until[:16]
    key = (since_minute, until_minute, window, n, metric_name, sdr_center, sample_rate, gain)
    hit = _PEAKS_CACHE.get(key)
    if hit is not None:
        return hit

    async with request.app.state.peaks_sem:
        if await request.is_disconnected():
            return Response(status_code=499)
        hit = _PEAKS_CACHE.get(key)
        if hit is not None:
            return hit
        rows = await db.query_avg_minute_peaks(
            since=since_dt,
            until=until_dt,
            metric=metric_name,
            sdr_center_freq=_opt_float(sdr_center),
            sample_rate=_opt_float(sample_rate),
            gain=_opt_float(gain),
            limit=_PEAKS_CANDIDATE_LIMIT,
        )
        covered_key = await db.get_config(ROLLUP_OLDEST_KEY)

    candidates: list[Candidate] = []
    for peak_time, value, pwr_max, pwr_snr, pwr_avg in rows:
        when = _as_utc(datetime.fromisoformat(peak_time))
        # An edge minute can straddle the requested range.
        if when < since_dt or when >= until_dt:
            continue
        candidates.append(
            Candidate(
                peak_time=when, value=value, pwr_max=pwr_max, pwr_snr=pwr_snr, pwr_avg=pwr_avg
            )
        )

    now = datetime.now(timezone.utc)
    peaks = select_peaks(candidates, window_sec=window, count=n, now=now)
    settings = request.app.state.settings
    psd_cutoff = now - timedelta(days=settings.DB_RETENTION_DAYS)
    covered = since_dt
    if covered_key:
        covered = max(covered, _as_utc(datetime.fromisoformat(covered_key + ":00")))

    payload: dict[str, Any] = {
        "metric": metric_name,
        "window_sec": window,
        "peaks": [
            {
                "rank": p.rank,
                "peak_time": p.peak_time.isoformat(),
                "since": p.since.isoformat(),
                "until": p.until.isoformat(),
                "value": p.value,
                "pwr_max": p.pwr_max,
                "pwr_snr": p.pwr_snr,
                "pwr_avg": p.pwr_avg,
                "psd_available": p.peak_time >= psd_cutoff,
            }
            for p in peaks
        ],
        "covered_since": covered.isoformat(),
        "psd_cutoff": psd_cutoff.isoformat(),
        "truncated": len(peaks) < n and len(rows) >= _PEAKS_CANDIDATE_LIMIT,
    }
    _PEAKS_CACHE[key] = payload
    _PEAKS_CACHE.move_to_end(key)
    while len(_PEAKS_CACHE) > _PEAKS_CACHE_MAX:
        _PEAKS_CACHE.popitem(last=False)
    return payload


@router.get("/iq-captures", response_model=None)
async def iq_captures(
    request: Request,
    since: str,
    until: str,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
) -> dict[str, Any] | Response:
    """IQ capture spans overlapping a range, for the Dashboard's availability
    highlights. Filtered by tuning to match the stats/detections on the plot."""
    db = _get_db(request)
    if db is None:
        return {"captures": []}
    since_dt, until_dt = _parse_range(since, until)
    async with request.app.state.lists_sem:
        if await request.is_disconnected():
            return Response(status_code=499)
        captures = await db.query_iq_captures(
            since=since_dt,
            until=until_dt,
            sdr_center_freq=_opt_float(sdr_center),
            sample_rate=_opt_float(sample_rate),
            gain=_opt_float(gain),
        )
    return {"captures": captures}


@router.get("/averaged/configs")
async def averaged_configs(request: Request) -> dict[str, Any]:
    """Distinct SDR tuning configs in avg_windows + the most recent one."""
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    result: dict[str, Any] = await db.avg_window_configs()
    return result


# UI display preferences (manual chart scales + color theme), persisted as one
# JSON document in the config key/value table so they survive restarts and are
# shared across browsers.
_SCALE_KEYS = (
    "wf_lo",
    "wf_hi",
    "psd_lo",
    "psd_hi",
    "pwr_lo",
    "pwr_hi",
    "kurt_lo",
    "kurt_hi",
)
_SCALE_PAIRS = (
    ("wf_lo", "wf_hi"),
    ("psd_lo", "psd_hi"),
    ("pwr_lo", "pwr_hi"),
    ("kurt_lo", "kurt_hi"),
)


def _validate_scale(raw: Any) -> dict[str, float | None]:
    if not isinstance(raw, dict):
        raise HTTPException(status_code=400, detail="'scale' must be an object")
    scale: dict[str, float | None] = {}
    for key, value in raw.items():
        if key not in _SCALE_KEYS:
            raise HTTPException(status_code=400, detail=f"unknown scale key '{key}'")
        if value is None:
            scale[key] = None
        elif (
            isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
        ):
            scale[key] = float(value)
        else:
            raise HTTPException(status_code=400, detail=f"scale '{key}' must be a number or null")
    for lo_key, hi_key in _SCALE_PAIRS:
        lo, hi = scale.get(lo_key), scale.get(hi_key)
        if lo is not None and hi is not None and lo >= hi:
            raise HTTPException(status_code=400, detail=f"'{lo_key}' must be less than '{hi_key}'")
    return scale


def _validate_theme(raw: Any) -> str:
    if not isinstance(raw, str) or raw not in THEME_VALUES:
        raise HTTPException(
            status_code=400, detail="'theme' must be one of 'auto', 'light', 'dark'"
        )
    return raw


# How the power and kurtosis plots draw: points (the default) or a line, and
# the dot size / line width in px.
PLOT_DEFAULT: dict[str, Any] = {"points": True, "size": 2.0}
PLOT_SIZE_RANGE = (1.0, 8.0)


def _validate_plot(raw: Any, current: Any) -> dict[str, Any]:
    """Merge a partial ``plot`` update ({"points": bool, "size": px}) into the
    stored one, so the chart switch and the thickness setting change only
    their own key."""
    if not isinstance(raw, dict):
        raise HTTPException(status_code=400, detail="'plot' must be an object")
    unknown = sorted(set(raw) - set(PLOT_DEFAULT))
    if unknown:
        raise HTTPException(status_code=400, detail=f"Unknown plot keys: {', '.join(unknown)}")
    out = {**PLOT_DEFAULT, **(current if isinstance(current, dict) else {})}
    if "points" in raw:
        if not isinstance(raw["points"], bool):
            raise HTTPException(status_code=400, detail="'plot.points' must be true or false")
        out["points"] = raw["points"]
    if "size" in raw:
        size = raw["size"]
        lo, hi = PLOT_SIZE_RANGE
        if isinstance(size, bool) or not isinstance(size, (int, float)) or not lo <= size <= hi:
            raise HTTPException(
                status_code=400, detail=f"'plot.size' must be a number from {lo:g} to {hi:g}"
            )
        out["size"] = float(size)
    return out


def _normalize_prefs(doc: Any) -> dict[str, Any]:
    """Shape a stored ui_prefs document into its full form with defaults."""
    out: dict[str, Any] = doc if isinstance(doc, dict) else {}
    out.setdefault("scale", {})
    out.setdefault("theme", "auto")
    plot = out.get("plot")
    out["plot"] = {**PLOT_DEFAULT, **(plot if isinstance(plot, dict) else {})}
    return out


@router.get("/ui-prefs")
async def get_ui_prefs(request: Request) -> dict[str, Any]:
    """Stored UI display preferences; {"scale": {}, "theme": "auto"} when never set."""
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    raw = await db.get_config(UI_PREFS_KEY)
    try:
        doc = json.loads(raw) if raw is not None else {}
    except ValueError:
        doc = {}
    return _normalize_prefs(doc)


@router.put("/ui-prefs")
async def put_ui_prefs(request: Request) -> dict[str, Any]:
    """Update the UI display preferences. Only the provided keys are merged
    into the stored document, so a scale change keeps the stored theme and a
    theme change keeps the stored scale. Scale values are per-chart low/high
    bounds (dBFS for waterfall/PSD, dB for power, unitless for kurtosis); null
    or omitted means auto-scale from the data. Theme is auto/light/dark.
    Plot is how the power and kurtosis plots draw ({"points", "size"}).

    The read and the write both go through the writer: merging a document read
    from the reader (possibly an older snapshot) and writing it back would
    silently undo a newer change to the other key."""
    db = _get_write_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid JSON body") from None
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="body must be an object")
    raw = await db.get_config(UI_PREFS_KEY)
    try:
        doc: dict[str, Any] = json.loads(raw) if raw is not None else {}
    except ValueError:
        doc = {}
    if not isinstance(doc, dict):
        doc = {}
    if "scale" in body:
        doc["scale"] = _validate_scale(body["scale"])
    if "theme" in body:
        doc["theme"] = _validate_theme(body["theme"])
    if "plot" in body:
        doc["plot"] = _validate_plot(body["plot"], doc.get("plot"))
    doc = _normalize_prefs(doc)
    await db.set_config(UI_PREFS_KEY, json.dumps(doc))
    return doc


@router.get("/averaged/{window_id}")
async def averaged_detail(request: Request, window_id: int) -> dict[str, Any]:
    """One averaged window with decoded PSD + reconstructed frequencies."""
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    row = await db.get_avg_window(window_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Averaged window not found")
    result: dict[str, Any] = row
    return result


@router.get("/averaged/{window_id}/detections")
async def averaged_detections(request: Request, window_id: int) -> dict[str, Any]:
    """Detections associated with an averaged window (time + tuning join)."""
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    row = await db.get_avg_window(window_id)
    if row is None:
        raise HTTPException(status_code=404, detail="Averaged window not found")
    return {"detections": await db.detections_for_window(row)}


@router.get("/tone-check")
async def tone_check_status(request: Request) -> dict[str, Any]:
    """Tone-check config + recent results (newest first)."""
    settings = request.app.state.settings
    db = _get_db(request)
    results = await db.query_tone_checks(limit=200) if db is not None else []
    return {
        "enabled": settings.TONE_CHECK_ENABLED,
        "freq_hz": settings.TONE_CHECK_FREQ_HZ,
        "threshold_db": settings.TONE_CHECK_THRESHOLD_DB,
        "results": results,
    }


@router.post("/tone-check")
async def tone_check_set(request: Request) -> dict[str, Any]:
    """Enable/disable the tone check and set its frequency/threshold.

    Applied live (the check only reads the PSD the pipeline already computes, so
    no reconfigure) and persisted to .env for restart survival.
    """
    settings = request.app.state.settings
    body = await request.json()
    if "enabled" in body:
        object.__setattr__(settings, "TONE_CHECK_ENABLED", bool(body["enabled"]))
    if "freq_hz" in body:
        object.__setattr__(settings, "TONE_CHECK_FREQ_HZ", float(body["freq_hz"]))
    if "threshold_db" in body:
        object.__setattr__(settings, "TONE_CHECK_THRESHOLD_DB", float(body["threshold_db"]))
    _persist_settings(settings)
    return {
        "enabled": settings.TONE_CHECK_ENABLED,
        "freq_hz": settings.TONE_CHECK_FREQ_HZ,
        "threshold_db": settings.TONE_CHECK_THRESHOLD_DB,
    }


def _fmt_ms(v: float, width: float) -> str:
    """Compact ms label: integer when the value and bin width are whole."""
    if width >= 1 and abs(v - round(v)) < 1e-9:
        return str(int(round(v)))
    return f"{v:.1f}"


def _fmt_count(v: float) -> str:
    """Compact count label for the histogram y-axis (e.g. 268002 -> '268k')."""
    n = int(v)
    if n >= 1_000_000:
        return f"{n / 1e6:.1f}M"
    if n >= 1_000:
        return f"{n / 1e3:.0f}k"
    return str(n)


# Unfinalized hours are counted live from detections; past this many the
# finalize pass has stalled, and a live count could load the sensor.
_HOURLY_LIVE_MAX_HOURS = 3


async def _hour_rows(
    db: Any, lo: int, hi: int
) -> tuple[list[tuple[int, str, int, int]], int | None, int | None]:
    """(hour, model, tried, count) rows for hours in [lo, hi), with the
    sensor's covered_since and finalized_until.

    Stored hours come from detection_hours; the last ones, not yet stored,
    are counted live (at most _HOURLY_LIVE_MAX_HOURS of them). Hours before
    covered_since are not returned: the caller decides whether to scan them.
    """
    from rfobserver.storage.database import DET_HOURS_DONE_KEY, DET_HOURS_SINCE_KEY

    covered_raw = await db.get_config(DET_HOURS_SINCE_KEY)
    done_raw = await db.get_config(DET_HOURS_DONE_KEY)
    if covered_raw is None or done_raw is None:
        return [], None, None
    covered, done = int(covered_raw), int(done_raw)
    lo = max(lo, covered)
    rows: list[tuple[int, str, int, int]] = []
    if lo < min(hi, done):
        rows += await db.detection_hours(lo, min(hi, done))
    live_lo = max(lo, done, hi - _HOURLY_LIVE_MAX_HOURS * 3600)
    if live_lo < hi:
        rows += await db.count_detections_by_hour(live_lo, hi)
    return rows, covered, done


@router.get("/detections/hourly")
async def detections_hourly(
    request: Request, since: str | None = None, until: str | None = None
) -> dict[str, Any]:
    """Detections per hour in [since, until), for the fleet's Detections page.

    Each hour: all, attributed (decoded by rtl_433), tried (attribution ran,
    nothing decoded), not tried, and a count per model. Stored hours come from
    detection_hours; the last ones, not yet stored, are counted live. Hours
    before ``covered_since`` (when the sensor started counting) are absent.
    """
    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    try:
        since_dt = _opt_utc_dt(since)
        until_dt = _opt_utc_dt(until)
    except InvalidTimeFilterError as exc:
        raise HTTPException(status_code=400, detail="Invalid since/until time") from exc
    if since_dt is None or until_dt is None:
        raise HTTPException(status_code=400, detail="since and until are required")
    lo = int(since_dt.timestamp()) // 3600 * 3600
    hi = -(-int(until_dt.timestamp()) // 3600) * 3600  # end of until's hour
    rows, covered, done = await _hour_rows(db, lo, hi)
    out: dict[str, Any] = {
        "bucket_sec": 3600,
        "covered_since": covered,
        "finalized_until": done,
        "hours": [],
    }

    hours: dict[int, dict[str, Any]] = {}
    for hour, model, tried, count in rows:
        h = hours.setdefault(
            hour, {"t": hour, "all": 0, "attributed": 0, "tried": 0, "not_tried": 0, "models": {}}
        )
        h["all"] += count
        if model:
            h["attributed"] += count
            h["models"][model] = h["models"].get(model, 0) + count
        elif tried:
            h["tried"] += count
        else:
            h["not_tried"] += count
    out["hours"] = [hours[k] for k in sorted(hours)]
    return out


# Bucket sizes for /api/detections/counts. No 900 or 1800: ranges past about
# 4 days go to whole hours, which read the detection_hours rollup instead of
# scanning millions of detection rows.
COUNT_BUCKETS = (1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 3600, 7200, 10800, 21600, 43200, 86400)
_COUNT_MAX_BUCKETS = 600
# Hours before the sensor began its hourly rollup are counted from the
# detection rows, but only the last 4 days of them: at HCRO rates (about
# 0.5 M rows a day) a longer scan takes seconds on a Jetson, past the fleet
# proxy's timeout. Fine buckets (under 1 h) only come with ranges under
# about 4.2 days, so they stay within the same bound.
COUNT_SCAN_MAX_SEC = 4 * 86400


def pick_count_bucket(span_sec: float) -> int:
    """The smallest bucket giving at most about 600 buckets over the span."""
    want = span_sec / _COUNT_MAX_BUCKETS
    return next((b for b in COUNT_BUCKETS if b >= want), COUNT_BUCKETS[-1])


@router.get("/detections/counts", response_model=None)
async def detections_counts(
    request: Request, since: str | None = None, until: str | None = None
) -> dict[str, Any] | Response:
    """Burst counts per time bucket and model in [since, until), for the
    Dashboard's Bursts chart.

    Each bucket: a count per model and the unattributed count (no model,
    whether or not a decoder was tried). High-sensitivity run rows are left
    out. Buckets of an hour or more read the detection_hours rollup (hours
    before the sensor began counting are scanned); shorter ones count the
    detection rows. Empty buckets are omitted; ``models`` is ordered by total.
    ``counted_since`` is where the counts start: the range's start, or later
    when hours before the rollup were too many to scan (COUNT_SCAN_MAX_SEC).
    """
    from rfobserver.storage.database import DET_HOURS_SINCE_KEY

    db = _get_db(request)
    if db is None:
        raise HTTPException(status_code=503, detail="Database not connected")
    try:
        since_dt = _opt_utc_dt(since)
        until_dt = _opt_utc_dt(until)
    except InvalidTimeFilterError as exc:
        raise HTTPException(status_code=400, detail="Invalid since/until time") from exc
    if since_dt is None or until_dt is None or since_dt >= until_dt:
        raise HTTPException(status_code=400, detail="since/until required with since < until")
    span = (until_dt - since_dt).total_seconds()
    bucket = pick_count_bucket(span)
    lo = int(since_dt.timestamp()) // bucket * bucket
    hi = -(-math.ceil(until_dt.timestamp()) // bucket) * bucket
    counts: dict[int, dict[str, int]] = {}

    def add(t: int, model: str, n: int) -> None:
        b = counts.setdefault(t // bucket * bucket, {})
        b[model] = b.get(model, 0) + n

    covered: int | None = None
    counted_since = lo
    async with request.app.state.counts_sem:
        if await request.is_disconnected():
            return Response(status_code=499)
        if bucket >= 3600:
            rows, covered, _done = await _hour_rows(db, lo, hi)
            for hour, model, _tried, n in rows:
                add(hour, model, n)
            scan_hi = hi if covered is None else min(hi, covered)
            scan_lo = max(lo, scan_hi - COUNT_SCAN_MAX_SEC)
            if lo < scan_hi:
                counted_since = scan_lo
                for hour, model, _tried, n in await db.count_detections_by_hour(scan_lo, scan_hi):
                    add(hour, model, n)
        else:
            for t, model, n in await db.count_detections_by_bucket(lo, hi, bucket):
                add(t, model, n)
            covered_raw = await db.get_config(DET_HOURS_SINCE_KEY)
            covered = int(covered_raw) if covered_raw else None
    totals: dict[str, int] = {}
    buckets = []
    for t in sorted(counts):
        models = {m: n for m, n in counts[t].items() if m}
        for m, n in models.items():
            totals[m] = totals.get(m, 0) + n
        buckets.append({"t": t, "models": models, "unattributed": counts[t].get("", 0)})
    return {
        "bucket_sec": bucket,
        "covered_since": covered,
        "counted_since": counted_since,
        "buckets": buckets,
        "models": sorted(totals, key=lambda m: (-totals[m], m)),
    }


@router.get("/detections/histogram", response_class=HTMLResponse)
async def detections_histogram_fragment(
    request: Request,
    bin_width: str | None = None,
    sdr_center: str | None = None,
    sample_rate: str | None = None,
    gain: str | None = None,
    attributed: str | None = None,
    model: str | None = None,
    start: str | None = None,
    stop: str | None = None,
    status: str | None = None,
) -> str:
    """Return the pulse-length (duration_ms) distribution as clickable HTML bars.

    Scoped by the same filters as the detections table (SDR capture context,
    attribution, model, status, start/stop UTC). Ignores any duration_min/max params:
    the histogram always shows the full distribution for that scope while a
    bar click narrows only the table.
    """
    db = _get_db(request)
    if db is None:
        return '<div class="placeholder-text">Database not connected</div>'

    try:
        filters = _detection_filters(
            sdr_center=sdr_center,
            sample_rate=sample_rate,
            gain=gain,
            attributed=attributed,
            model=model,
            start=start,
            stop=stop,
            status=status,
        )
    except InvalidTimeFilterError as exc:
        raise HTTPException(status_code=400, detail="Invalid start/stop time") from exc

    try:
        hist = await db.duration_histogram(bin_width=_opt_float(bin_width), **filters)
    except Exception:
        return '<div class="placeholder-text">Error loading histogram</div>'

    bins = hist["bins"]
    if not bins or hist["count"] == 0:
        return '<div class="placeholder-text">No detections yet</div>'

    width = hist["bin_width"]
    max_count = max(b["count"] for b in bins) or 1
    n = len(bins)
    # Label every bucket when they fit; thin with a uniform step only when there
    # are too many to read. Uniform step keeps the spacing consistent (no
    # odd-then-even mix). Labels are centered under their bar (see .hist-axis CSS).
    label_step = 1 if n <= 40 else max(1, round(n / 30))

    bars = []
    axis = []
    for i, b in enumerate(bins):
        pct = (b["count"] / max_count) * 100.0 if b["count"] else 0.0
        height = max(4.0, pct) if b["count"] else 0.0
        lo_lbl = _fmt_ms(b["lo"], width)
        hi_lbl = _fmt_ms(b["hi"], width)
        title = f"{lo_lbl}–{hi_lbl} ms · {b['count']:,}"
        bars.append(
            f'<div class="hist-bar" style="height:{height:.1f}%" '
            f'data-lo="{b["lo"]:.6g}" data-hi="{b["hi"]:.6g}" '
            f'data-count="{b["count"]}" title="{title}"></div>'
        )
        axis.append(f"<span>{lo_lbl if i % label_step == 0 else ''}</span>")

    # Vertical count scale: five ticks from max down to 0, aligned with the
    # gridlines drawn behind the bars.
    yticks = "".join(
        f"<span>{_fmt_count(round(max_count * f))}</span>" for f in (1.0, 0.75, 0.5, 0.25, 0.0)
    )

    return (
        f'<div class="hist-chart">'
        f'<div class="hist-yaxis">{yticks}</div>'
        f'<div class="hist-main">'
        f'<div class="histogram" data-bin-width="{width:.6g}">{"".join(bars)}</div>'
        f'<div class="hist-axis">{"".join(axis)}</div>'
        f"</div></div>"
    )
