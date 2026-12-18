"""FastAPI application for the local WebUI."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

from fastapi import FastAPI, WebSocket
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from rfobserver.__about__ import __version__
from rfobserver.config import AppSettings
from rfobserver.web.gzip import SafeGZipMiddleware
from rfobserver.web.websocket import LiveBroadcast, websocket_endpoint

if TYPE_CHECKING:
    from collections.abc import Callable

    from fastapi import Response

TEMPLATES_DIR = Path(__file__).parent / "templates"
STATIC_DIR = Path(__file__).parent / "static"


# Where fastapi is not installed (the CI lint job) mypy sees StaticFiles as Any;
# where it is, the ignore is unused, hence both codes.
class _RevalidatedStaticFiles(StaticFiles):  # type: ignore[misc,unused-ignore]
    """Static assets served with ``Cache-Control: no-cache``.

    With no Cache-Control, browsers cache the page scripts heuristically (from
    an old Last-Modified) and keep running a stale script after an update until
    a hard refresh. no-cache makes each page load revalidate; the ETag turns
    that into a cheap 304.
    """

    def file_response(self, *args: Any, **kwargs: Any) -> Response:
        response = super().file_response(*args, **kwargs)
        response.headers["Cache-Control"] = "no-cache"
        return response


# The health ``fleet`` keys after ``enabled`` and ``port``, from the child's status.
_FLEET_STATUS_KEYS = ("state", "pid", "restarts_total", "last_exit_code", "since_utc", "detail")


def enable_fleet(
    app: FastAPI, *, port: int, status: Callable[[], dict[str, Any]], link: bool
) -> None:
    """Mark this sensor as the fleet master: health reports ``status()`` under
    ``fleet``, and with ``link`` (the fleet is started, not refused) the nav
    bar gets a "Fleet" link to ``port`` on the host the browser used.

    Set once at start: ``FLEET_*`` changes on the Config page take effect at
    the next start, so health and the link describe the running fleet.
    """
    app.state.fleet_port = port
    app.state.fleet_status = status
    if link:
        app.state.templates.env.globals["fleet_port"] = port


def _fleet_health(app: FastAPI) -> dict[str, Any]:
    status = getattr(app.state, "fleet_status", None)
    if status is None:
        return {"enabled": False, "port": None, **dict.fromkeys(_FLEET_STATUS_KEYS)}
    try:
        st = status()
    except Exception as exc:  # health must answer whatever the fleet does
        st = {"detail": f"status unavailable: {exc}"}
    return {
        "enabled": True,
        "port": getattr(app.state, "fleet_port", None),
        **{k: st.get(k) for k in _FLEET_STATUS_KEYS},
    }


def create_app(settings: AppSettings | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    if settings is None:
        settings = AppSettings()

    # API docs page removed from the UI; the /api/* data routes stay available
    # for external automations.
    app = FastAPI(
        title="RFObserver",
        version=__version__,
        docs_url=None,
        redoc_url=None,
    )

    # Pages, static assets and API bodies go out gzipped; downloads do not.
    app.add_middleware(SafeGZipMiddleware)

    app.state.settings = settings
    # The collection statistics' time zone, looked up now rather than on the
    # first request (Config apply refreshes it when the location changes).
    from rfobserver.storage.collection import SensorZone

    app.state.collection_zone = SensorZone(settings)
    app.state.templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    app.state.processor = None
    app.state.database = None
    app.state.write_database = None
    app.state.storage_governor = None
    app.state.rfdb_writer = None
    app.state.broadcast = None
    # Set by the pipeline (pipeline/app.py::run): the fleet child's status on
    # a fleet master, and the callable behind POST /api/restart.
    app.state.fleet_status = None
    app.state.fleet_port = None
    app.state.request_restart = None

    # One heavy Dashboard aggregation of each kind at a time. On a field-size DB a
    # 24 h waterfall decodes ~74k PSD blobs on the shared event loop; four at once
    # pegged the loop and tripped the pipeline watchdog on nano-super. Extra tabs
    # wait their turn instead of starving the pipeline.
    app.state.waterfall_sem = asyncio.Semaphore(1)
    app.state.stats_sem = asyncio.Semaphore(1)
    # The peak search reads the rollup, not the blobs, so it is far lighter than
    # the two above; it still gets its own gate so a burst of panel opens cannot
    # queue behind a waterfall or starve the pipeline.
    app.state.peaks_sem = asyncio.Semaphore(1)
    # The detections and IQ capture lists the fleet's Live page polls with the
    # two above. Gated too, so a request its client gave up on while it queued
    # is dropped instead of run: abandoned polls once backed a sensor's reader
    # up by hours (docs/debugging/2026-11-16_web-read-backlog-wal-pin.md).
    app.state.lists_sem = asyncio.Semaphore(1)
    # The Dashboard's burst counts (/api/detections/counts): their own gate, so
    # a long count never holds up the stats the power chart polls.
    app.state.counts_sem = asyncio.Semaphore(1)

    if STATIC_DIR.exists():
        app.mount("/static", _RevalidatedStaticFiles(directory=str(STATIC_DIR)), name="static")

    from rfobserver.web.routes import (
        api,
        averaged,
        captures,
        collection,
        config,
        dashboard,
        detections,
        high_sensitivity,
        modules,
        schedules,
    )

    app.include_router(dashboard.router)
    app.include_router(config.router, prefix="/config")
    app.include_router(detections.router, prefix="/detections")
    # The page was called History and lived at /history; keep old links working.
    app.include_router(detections.legacy_router)
    app.include_router(captures.router, prefix="/captures")
    app.include_router(averaged.router)
    app.include_router(collection.router, prefix="/api/collection")
    app.include_router(schedules.router, prefix="/api/schedules")
    app.include_router(high_sensitivity.router, prefix="/api/high-sensitivity")
    app.include_router(api.router, prefix="/api")
    app.include_router(modules.router, prefix="/api")

    # Process start, so /api/health can report uptime: a Dashboard load that
    # fails mid-request needs to tell a restarted server (watchdog escalation,
    # OOM kill, a deploy) apart from a network drop.
    started_monotonic = time.monotonic()

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        body: dict[str, Any] = {
            "status": "ok",
            "version": __version__,
            "uptime_sec": round(time.monotonic() - started_monotonic, 1),
        }
        sup = getattr(app.state, "supervisor", None)
        if sup is not None:
            beacon = getattr(app.state, "beacon", None)
            proc = sup.processor
            # Overflow counters are per receiver instance: they reset when the
            # supervisor rebuilds the receiver.
            has_loss = proc is not None and hasattr(proc, "receive_loss")
            loss = proc.receive_loss() if has_loss else None
            # Averaged-window / tone-check writes dropped at the processor's
            # background DB writer queue (full). Per processor instance: it
            # resets when the supervisor rebuilds the processor.
            db_drops = getattr(proc, "db_writes_dropped", None) if proc is not None else None
            body["pipeline"] = {
                "active": sup.active,
                "gave_up": sup.gave_up,
                "consecutive_crashes": sup.consecutive_crashes,
                # Only meaningful while running; a stale age while active is a stall.
                "beacon_age_sec": round(beacon.age(), 1)
                if beacon is not None and sup.active
                else None,
                "overflow_events": loss["overflow_events"] if loss else None,
                "overflow_lost_samples": loss["overflow_lost_samples"] if loss else None,
                "db_writes_dropped": db_drops if isinstance(db_drops, int) else None,
            }
            if sup.gave_up:
                body["status"] = "degraded"
            reading = getattr(sup, "sdr_temperature", None)
            body["sdr_temperature"] = reading.to_health() if reading is not None else None
            if proc is not None and hasattr(proc, "isolation_status"):
                body["isolation"] = proc.isolation_status()
            if proc is not None and hasattr(proc, "tuning_status"):
                body["tuning"] = proc.tuning_status()
            if proc is not None and hasattr(proc, "tone_detector_status"):
                body["tone_detector"] = proc.tone_detector_status()
            if proc is not None and hasattr(proc, "cell_detector_status"):
                body["cell_detector"] = proc.cell_detector_status()
        hs = high_sensitivity.status(app)
        if hs is not None:
            body["high_sensitivity"] = hs
        gov = getattr(app.state, "storage_governor", None)
        if gov is not None:
            st = gov.state
            body["storage"] = st.to_health()
            # Steps 1-2 are the system working as designed: reported, not
            # degraded. Step >= 3 or the sticky flag is degraded.
            if st.degraded:
                body["status"] = "degraded"
        rfdb = getattr(app.state, "rfdb_writer", None)
        if rfdb is not None:
            body["rfdb"] = rfdb.status()
        # Reported only: a fleet that is down never makes the sensor degraded.
        body["fleet"] = _fleet_health(app)
        return body

    def _features(s: AppSettings, sup: Any) -> dict[str, bool | None]:
        """Which features are switched on, for the fleet's Sensors page."""
        return {
            "active": bool(sup.active) if sup is not None else None,
            "auto_iq_trigger": s.TRIGGER_ENABLED,
            "burst_detection": s.BURST_DETECTION_ENABLED,
            "burst_isolation": s.ISOLATION_ENABLED,
            "attribution": s.ATTRIBUTION_ENABLED,
            "rf_db": s.RFDB_ENABLED,
            "openzms": s.ZMS_ENABLED,
        }

    def _psd_backend(s: AppSettings) -> dict[str, str | None]:
        """The PSD backend asked for, the one in use (a GPU request falls back
        to the CPU when the library or device is missing, or after a GPU
        error), and why it fell back."""
        if s.PSD_BACKEND != "cuda":
            return {"configured": s.PSD_BACKEND, "in_use": "cpu", "reason": None}
        from rfobserver.processing import psd_cuda

        reason = psd_cuda.unavailable_reason()
        return {"configured": "cuda", "in_use": "cpu" if reason else "cuda", "reason": reason}

    @app.get("/api/identity")
    async def identity() -> dict[str, Any]:
        """Who this sensor is and how it is tuned, for a fleet server. ``id``
        is the hostname, the fleet's key for a sensor. Cheap: settings only."""
        s: AppSettings = app.state.settings
        sup = getattr(app.state, "supervisor", None)
        proc = sup.processor if sup is not None else None
        receiver = getattr(proc, "_receiver", None) if proc is not None else None
        return {
            "id": s.HOSTNAME,
            "hostname": s.HOSTNAME,
            "sensor_name": s.SENSOR_NAME,
            "version": __version__,
            "serial": getattr(receiver, "serial", None),
            "latitude": s.LATITUDE,
            "longitude": s.LONGITUDE,
            "center_freq_hz": float(s.FREQUENCY_START),
            "sample_rate_hz": float(s.BANDWIDTH),
            "gain_db": float(s.GAIN),
            "duration_sec": float(s.DURATION_SEC),
            "active": bool(sup.active) if sup is not None else None,
            "uptime_sec": round(time.monotonic() - started_monotonic, 1),
            "features": _features(s, sup),
            "psd_backend": _psd_backend(s),
        }

    @app.websocket("/ws/live")
    async def ws_live(websocket: WebSocket) -> None:
        broadcast: LiveBroadcast | None = getattr(app.state, "broadcast", None)
        if broadcast is None:
            await websocket.close(code=1011)
            return

        await websocket_endpoint(websocket, broadcast)

    return app
