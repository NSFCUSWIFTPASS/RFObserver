"""Main async orchestrator for the RFObserver pipeline.

Manages the full capture -> process -> detect -> store -> publish loop
with concurrent web server operation.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from rfobserver.storage.rollup import ROLLUP_NEWEST_KEY, ROLLUP_OLDEST_KEY, WindowRow, fold_windows
from rfobserver.web.websocket import LiveBroadcast

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

    import uvicorn

    from rfobserver.capture.receiver import IReceiver
    from rfobserver.config import AppSettings
    from rfobserver.pipeline.beacon import ProgressBeacon
    from rfobserver.pipeline.supervisor import PipelineSupervisor
    from rfobserver.storage.collection import CollectionStats
    from rfobserver.storage.database import SensorDatabase
    from rfobserver.transport.rfdb import RfdbWriter

logger = logging.getLogger(__name__)

# Process exit codes, each distinct so the journal says why the sensor exited.
# The pipeline watchdog exits with 90 when a restart misses its deadline
# (utils/watchdog.py); 91 is the supervisor giving up after repeated crashes
# (make_give_up_handler); 75 is POST /api/restart asking for a clean restart,
# so systemd (Restart=on-failure) starts the sensor again with the persisted
# settings, for example a FLEET_* change.
RESTART_EXIT_CODE = 75
_GIVE_UP_EXIT_CODE = 91
_GIVE_UP_EXIT_DELAY_SEC = 5.0
_STOP_SIGNALS = (signal.SIGINT, signal.SIGTERM)
_WEB_SHUTDOWN_TIMEOUT_SEC = 5.0
# uvicorn cancels its own request and websocket tasks (e.g. a quiet /ws/audio
# that never calls receive) before our 5s bound above, which stays as a backstop.
_WEB_GRACEFUL_SHUTDOWN_SEC = 3  # int: uvicorn types it as int | None
# iter_rollup_windows chunks each span into execute_fetchall calls on the writer
# connection, and aiosqlite serialises all operations on that connection through
# one worker thread. The streaming pipeline's insert_avg_window runs on that
# same connection, through a bounded background writer queue that drops
# (rather than blocks) once it falls behind, so one oversized rollup statement
# can stall the writer long enough to lose averaged windows. The span here is
# only an indirect cap on rows per statement; the explicit chunk= passed to
# iter_rollup_windows below is what actually bounds it regardless of span or
# DURATION_SEC.
_ROLLUP_SPAN = timedelta(minutes=15)
# Wall-clock budget per pass, so a cold backfill of a month finishes in minutes
# without any single pass blocking the loop.
_ROLLUP_BUDGET_SEC = 5.0


def make_give_up_handler(
    enabled: bool,
    exit_fn: Callable[[int], object] = os._exit,
    delay_sec: float = _GIVE_UP_EXIT_DELAY_SEC,
) -> Callable[[], None]:
    """Build the supervisor's give-up hook: exit for systemd after a short delay.

    The delay lets /api/health report the give-up and the log flush first. The
    SDR is already released by the supervisor's stop before this runs.
    """

    def handler() -> None:
        if not enabled:
            return
        logger.error(
            "Pipeline auto-restart gave up; exiting (code %d) in %.0fs so systemd "
            "starts a fresh process",
            _GIVE_UP_EXIT_CODE,
            delay_sec,
        )
        asyncio.get_running_loop().call_later(delay_sec, exit_fn, _GIVE_UP_EXIT_CODE)

    return handler


def install_stop_signals(
    loop: asyncio.AbstractEventLoop,
    stop: asyncio.Event,
    force_exit: Callable[[int], object] = os._exit,
) -> Callable[[], None]:
    """Route SIGINT and SIGTERM to ``stop`` so run() can tear down in order.

    Left to the defaults, uvicorn re-raises SIGTERM with SIG_DFL after serving
    (the process dies before run()'s cleanup), and on Python 3.10 a SIGINT's
    KeyboardInterrupt makes asyncio.run cancel every task, which aborts the
    cleanup before the DB close and hangs exit on aiosqlite's non-daemon
    thread. See docs/debugging/2026-09-14_shutdown-signals.md.

    The first signal sets ``stop``; a second one exits at once with
    128 + signal number. Returns a function that removes the handlers. Signal
    handlers can only be installed from the main thread: elsewhere this logs a
    warning and returns a no-op.
    """
    received: list[signal.Signals] = []

    def on_signal(sig: signal.Signals) -> None:
        if received:
            logger.error("Second %s during shutdown; exiting now", sig.name)
            force_exit(128 + sig.value)
            return
        received.append(sig)
        logger.info("Received %s; shutting down", sig.name)
        stop.set()

    def remove() -> None:
        for sig in _STOP_SIGNALS:
            loop.remove_signal_handler(sig)

    try:
        for sig in _STOP_SIGNALS:
            loop.add_signal_handler(sig, on_signal, sig)
    except (RuntimeError, ValueError):
        remove()
        logger.warning("Cannot install SIGINT/SIGTERM handlers outside the main thread")
        return lambda: None
    return remove


def _build_web_server(config: uvicorn.Config) -> uvicorn.Server:
    """A uvicorn server that leaves SIGINT and SIGTERM to run()."""
    import uvicorn

    # Where uvicorn is not installed (the CI lint job) mypy sees Server as Any;
    # where it is, the ignore is unused, hence both codes.
    class _AppSignalsServer(uvicorn.Server):  # type: ignore[misc,unused-ignore]
        @contextlib.contextmanager
        def capture_signals(self) -> Generator[None, None, None]:
            # The stock version re-raises the captured signal after serving;
            # for SIGTERM that is SIG_DFL, which kills the process before
            # run()'s cleanup. run() owns the signals (install_stop_signals).
            yield

    return _AppSignalsServer(config)


def _apply_fleet_ports(settings: AppSettings) -> str | None:
    """Apply the fleet port rule before the web server starts.

    With the fleet on and both pages on port 80, the sensor page moves to
    8080, and that is persisted to ``.env`` so the next start agrees. Returns
    the reason the fleet will not start when the ports clash otherwise, else
    None (also when the fleet is off, which changes nothing).
    """
    if not settings.FLEET_ENABLED:
        return None
    from rfobserver.pipeline.fleet_child import fleet_ports
    from rfobserver.web.routes.config import _persist_settings

    web_port, refusal = fleet_ports(settings.WEB_PORT, settings.FLEET_PORT)
    if refusal is not None:
        logger.warning("Fleet not started: %s", refusal)
    elif web_port != settings.WEB_PORT:
        logger.info(
            "Fleet takes port %d: the sensor page moves from %d to %d",
            settings.FLEET_PORT,
            settings.WEB_PORT,
            web_port,
        )
        settings.WEB_PORT = web_port
        _persist_settings(settings)
    return refusal


async def _guard_fleet(child: Any) -> None:
    """Run the fleet supervisor; an error is logged, never raised into run()."""
    try:
        await child.run()
    except Exception:
        logger.exception("Fleet supervisor ended with an error; the sensor keeps running")


def _uses_streaming(settings: AppSettings) -> bool:
    """Streaming for single-freq / trigger, batch for sweeps."""
    is_sweep = settings.FREQUENCY_STEP > 0 and settings.FREQUENCY_END > settings.FREQUENCY_START
    return settings.TRIGGER_ENABLED or not is_sweep


async def run(settings: AppSettings) -> int:
    """Start the full sensor pipeline.

    Returns the process exit code: 0 after a stop signal, RESTART_EXIT_CODE
    after POST /api/restart.
    """
    from rfobserver.capture.mock_receiver import MockReceiver
    from rfobserver.capture.receiver import ReceiverConfig
    from rfobserver.pipeline.beacon import ProgressBeacon
    from rfobserver.pipeline.supervisor import PipelineSupervisor
    from rfobserver.storage.collection import CollectionStats
    from rfobserver.storage.database import SensorDatabase
    from rfobserver.storage.local import LocalStorage

    logger.info("RFObserver pipeline starting (hostname=%s)", settings.HOSTNAME)

    # Before anything reads WEB_PORT: the sensor page may move aside for the fleet.
    fleet_refusal = _apply_fleet_ports(settings)

    beacon = ProgressBeacon()

    receiver_config = ReceiverConfig(
        gain_db=settings.GAIN,
        bandwidth_hz=settings.BANDWIDTH,
        duration_sec=settings.DURATION_SEC,
    )

    # The writer keeps the avg_tiers running sums the Dashboard reads for long
    # ranges (storage/psd_tiers.py).
    db = SensorDatabase(settings.DB_PATH, psd_tiers=True)
    await db.connect()

    # Web-layer reader (spec Cut 3b): Dashboard reads get their own connection so
    # they never queue pipeline writes. Connect after the writer (schema owner).
    # Only the web server and its heartbeat use it, so headless runs skip it.
    read_db: SensorDatabase | None = None
    if settings.WEB_PORT > 0:
        read_db = SensorDatabase(settings.DB_PATH, read_only=True)
        try:
            await read_db.connect()
        except BaseException:
            await db.close()
            raise

    # rf-db writer (optional). Its own read-only connection keeps its reads out
    # of the way of pipeline writes and Dashboard queries.
    rfdb_reader: SensorDatabase | None = None
    rfdb_writer: RfdbWriter | None = None
    if settings.RFDB_ENABLED and settings.rfdb is None:
        logger.warning("RFDB_ENABLED is set without RFDB_HOST/USER/PASSWORD; not writing to rf-db")
    elif settings.rfdb is not None and settings.RFDB_ENABLED:
        from rfobserver.transport.rfdb import RfdbClient, RfdbWriter

        rfdb_reader = SensorDatabase(settings.DB_PATH, read_only=True)
        try:
            await rfdb_reader.connect()
        except Exception:
            logger.exception("Opening the rf-db writer's reader failed; not writing to rf-db")
            with contextlib.suppress(Exception):
                await rfdb_reader.close()
            rfdb_reader = None
        except BaseException:
            if read_db is not None:
                await read_db.close()
            await db.close()
            raise
        else:
            rfdb_writer = RfdbWriter(
                client=RfdbClient(settings.rfdb),
                reader=rfdb_reader,
                store=db,
                hostname=settings.HOSTNAME,
                window_sec=lambda: settings.DURATION_SEC,
                flush_sec=settings.rfdb.flush_sec,
            )

    # Builds the capture index with one scan, before any streaming starts and
    # off the event loop (seconds on a sensor with tens of thousands of captures).
    try:
        local_storage = await asyncio.to_thread(
            LocalStorage, settings.STORAGE_PATH, max_gb=settings.ARCHIVE_MAX_GB
        )
    except BaseException:
        # An await point before the main try/finally: close what is open.
        if rfdb_reader is not None:
            await rfdb_reader.close()
        if read_db is not None:
            await read_db.close()
        await db.close()
        raise

    from rfobserver.storage.governor import StorageGovernor

    storage_governor = StorageGovernor()
    try:
        await _restore_storage_flag(storage_governor, db)
    except Exception:
        logger.exception("Could not read the persisted storage degraded flag")
    retention_wake = asyncio.Event()

    # Raw IQ recorded, IQ deleted automatically and live RF time per hour,
    # flushed into collection_hours by _collection_loop.
    collection = CollectionStats()
    local_storage.on_deleted = lambda reason, nbytes: collection.add_deleted(
        reason, nbytes, time.time()
    )

    # Scheduled IQ captures: persisted schedules, read by the processor's
    # receiver thread and changed through /api/schedules.
    from rfobserver.schedules.book import ScheduleBook

    schedules = ScheduleBook(db)
    schedules.bind_loop(asyncio.get_running_loop())
    try:
        await schedules.load()
    except Exception:
        logger.exception("Could not load the capture schedules")

    broadcast = LiveBroadcast()

    # ZMS monitor (optional). Two conditions both required:
    #   settings.zms       — all four URLs/tokens populated (settings valid)
    #   settings.ZMS_ENABLED — user has it toggled on (persisted in .env)
    zms_monitor = None
    if settings.zms and settings.ZMS_ENABLED:
        from rfobserver.zms.monitor import ZmsMonitor

        zms_monitor = ZmsMonitor(settings.zms)
        await zms_monitor.start()
        logger.info("ZMS monitor enabled (id=%s)", settings.zms.monitor_id)
    elif settings.ZMS_ENABLED:
        logger.warning("ZMS enabled but not started: missing %s", ", ".join(settings.zms_missing))

    # The receiver and processor are built lazily by the supervisor when the
    # sensor is activated, so a Standby start never claims the SDR.
    def build_receiver() -> IReceiver:
        if settings.MOCK_RECEIVER:
            logger.info("Using mock receiver")
            return MockReceiver(receiver_config)
        if settings.RECEIVER == "rtlsdr":
            from rfobserver.capture.rtlsdr_receiver import RtlSdrReceiver

            logger.info("Using RTL-SDR receiver (device %d)", settings.RTLSDR_DEVICE_INDEX)
            return RtlSdrReceiver(
                receiver_config,
                device_index=settings.RTLSDR_DEVICE_INDEX,
                ppm=settings.RTLSDR_PPM,
            )
        from rfobserver.capture.receiver import Receiver

        if settings.RECEIVER_PROCESS and _uses_streaming(settings):
            from rfobserver.capture.process_receiver import ProcessReceiver

            return ProcessReceiver(Receiver, receiver_config)
        return Receiver(receiver_config)

    def build_processor(receiver: IReceiver, *, replay_mode: bool = False) -> Any:
        if _uses_streaming(settings):
            from rfobserver.modules.manager import ModuleManager
            from rfobserver.pipeline.streaming import StreamingProcessor

            proc: Any = StreamingProcessor(
                receiver=receiver,
                database=db,
                local_storage=local_storage,
                settings=settings,
                broadcast=broadcast,
                zms_monitor=zms_monitor,
                replay_mode=replay_mode,
                beacon=beacon,
                storage_governor=storage_governor,
                collection=collection,
                schedules=schedules,
                # Names the replay-only outputs of isolation / attribution.
                replay_source=(getattr(receiver, "source_name", "") or "replay")
                if replay_mode
                else None,
            )
            # Attach module manager for upstream signal processing
            proc._module_manager = ModuleManager()
            logger.info("Using streaming pipeline")
            return proc
        from rfobserver.pipeline.continuous import ContinuousProcessor

        logger.info("Using batch pipeline (sweep mode)")
        return ContinuousProcessor(
            receiver=receiver,
            database=db,
            local_storage=local_storage,
            settings=settings,
            broadcast=broadcast,
            zms_monitor=zms_monitor,
            beacon=beacon,
        )

    supervisor = PipelineSupervisor(
        build_receiver=build_receiver,
        build_processor=build_processor,
        on_give_up=make_give_up_handler(settings.EXIT_ON_CRASH_GIVE_UP),
        sdr_temperature_interval_sec=settings.SDR_TEMPERATURE_INTERVAL_SEC,
    )
    if settings.SENSOR_ACTIVE:
        await supervisor.set_active(True)
    else:
        logger.info("Sensor starting in Standby (SENSOR_ACTIVE=false)")

    watchdog = None
    if settings.WATCHDOG_ENABLED:
        from rfobserver.utils.watchdog import PipelineWatchdog

        if settings.WATCHDOG_STOP_TIMEOUT_SEC + 3.0 >= settings.WATCHDOG_RESTART_DEADLINE_SEC:
            logger.warning(
                "WATCHDOG_STOP_TIMEOUT_SEC (%.1fs) + SDR re-init (~2.3s) leaves no "
                "room inside WATCHDOG_RESTART_DEADLINE_SEC (%.1fs); watchdog restarts "
                "will likely escalate to process exit",
                settings.WATCHDOG_STOP_TIMEOUT_SEC,
                settings.WATCHDOG_RESTART_DEADLINE_SEC,
            )

        watchdog = PipelineWatchdog(
            beacon,
            is_active=lambda: supervisor.active,
            restart=lambda: supervisor.restart(stop_timeout=settings.WATCHDOG_STOP_TIMEOUT_SEC),
            loop=asyncio.get_running_loop(),
            timeout_sec=settings.WATCHDOG_TIMEOUT_SEC,
            restart_deadline_sec=settings.WATCHDOG_RESTART_DEADLINE_SEC,
        )
        watchdog.start()
        logger.info("Pipeline watchdog enabled (timeout=%.0fs)", settings.WATCHDOG_TIMEOUT_SEC)

    stop = asyncio.Event()
    remove_stop_signals = install_stop_signals(asyncio.get_running_loop(), stop)

    restart_requested = False

    def request_restart() -> None:
        """POST /api/restart: stop as for a signal, then exit RESTART_EXIT_CODE."""
        nonlocal restart_requested
        restart_requested = True
        stop.set()

    # The fleet master: the fleet runs as a child process (pipeline/fleet_child.py),
    # never in this process. Built here, on the event loop's thread, because
    # PR_SET_PDEATHSIG is tied to the thread that forks the child.
    fleet_child: Any = None
    fleet_status: Callable[[], dict[str, Any]] | None = None
    if settings.FLEET_ENABLED:
        from rfobserver.pipeline.fleet_child import FleetChild, fleet_argv

        if fleet_refusal is not None:
            refused = FleetChild.refused(fleet_refusal)

            def _refused_status() -> dict[str, Any]:
                return refused

            fleet_status = _refused_status
        else:
            fleet_child = FleetChild(fleet_argv(settings, settings.WEB_PORT))
            fleet_status = fleet_child.status

    web_task: asyncio.Task[None] | None = None
    workers: list[asyncio.Task[Any]] = []
    if zms_monitor is not None:
        workers.append(asyncio.create_task(zms_monitor.run()))
    if read_db is not None:
        web_task = asyncio.create_task(
            _run_web_server(
                settings,
                supervisor,
                read_db,
                db,
                broadcast,
                beacon,
                stop,
                storage_governor=storage_governor,
                rfdb_writer=rfdb_writer,
                local_storage=local_storage,
                schedules=schedules,
                fleet_status=fleet_status,
                fleet_port=settings.FLEET_PORT,
                fleet_link=fleet_child is not None,
                request_restart=request_restart,
            )
        )
        workers.append(web_task)
        if settings.MDNS_ENABLED and settings.WEB_PORT > 0:
            from rfobserver.__about__ import __version__
            from rfobserver.mdns import Advertiser

            advertiser = Advertiser(
                hostname=settings.HOSTNAME,
                port=settings.WEB_PORT,
                version=__version__,
                bind_host=settings.WEB_HOST,
            )
            # A worker, so startup never waits on it and shutdown cancels it.
            # Never fatal: a sensor without mDNS can still be added by address.
            workers.append(asyncio.create_task(advertiser.run()))
        workers.append(
            asyncio.create_task(
                _heartbeat_loop(
                    settings,
                    supervisor,
                    read_db,
                    local_storage,
                    broadcast,
                    governor=storage_governor,
                )
            )
        )
    # Retention always runs: even with DB_RETENTION_DAYS=0 the storage governor
    # may need the step 2 pressure cutoffs.
    workers.append(
        asyncio.create_task(_cleanup_loop(settings, db, storage_governor, retention_wake))
    )
    workers.append(
        asyncio.create_task(
            _storage_loop(settings, storage_governor, db, local_storage, supervisor, retention_wake)
        )
    )
    if settings.PEAKS_ROLLUP_INTERVAL_SEC > 0:
        workers.append(asyncio.create_task(_rollup_loop(settings, db, supervisor)))
    workers.append(asyncio.create_task(_detection_hours_loop(db, read_db)))
    workers.append(asyncio.create_task(_collection_loop(collection, db)))
    if rfdb_writer is not None:
        workers.append(asyncio.create_task(rfdb_writer.run()))
    if fleet_child is not None:
        workers.append(asyncio.create_task(_guard_fleet(fleet_child)))
    # Serve until a stop signal. The supervisor owns the processor task
    # independently of these, so a Standby or headless run waits here too.
    stop_task = asyncio.create_task(stop.wait())

    try:
        pending: set[asyncio.Task[Any]] = {stop_task, *workers}
        while not stop.is_set():
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for finished in done:
                if finished is stop_task or finished.cancelled():
                    continue
                exc = finished.exception()
                if exc is not None:
                    raise exc
    finally:
        # The DB closes and remove_stop_signals() must run even if a step
        # below raises a BaseException (e.g. CancelledError): otherwise the
        # non-daemon aiosqlite thread hangs interpreter exit forever. Each
        # step inside this try is still isolated with except Exception so one
        # failure cannot skip the next; CancelledError is not caught here and
        # propagates after the closes below run.
        try:
            if watchdog is not None:
                watchdog.stop()
            # The fleet child first, while its run() task is still alive: that
            # task may be in a backoff sleep, which the cancel below ends.
            if fleet_child is not None:
                try:
                    await fleet_child.stop()
                except Exception:
                    logger.exception("Shutdown: stopping the fleet child failed; continuing")
            await _stop_workers(stop, stop_task, web_task, workers)
            # Each step is isolated so one failure cannot skip the DB close.
            try:
                await supervisor.set_active(False)
            except Exception:
                logger.exception("Shutdown: stopping the pipeline failed; continuing")
            try:
                await collection.flush(db, time.time())
            except Exception:
                logger.exception("Shutdown: flushing collection statistics failed; continuing")
            if zms_monitor is not None:
                try:
                    await zms_monitor.stop()
                except Exception:
                    logger.exception("Shutdown: stopping the ZMS monitor failed; continuing")
        finally:
            try:
                try:
                    try:
                        if rfdb_reader is not None:
                            await rfdb_reader.close()
                    finally:
                        if read_db is not None:
                            await read_db.close()
                finally:
                    await db.close()
                logger.info("Shutdown complete")
            finally:
                remove_stop_signals()
    if restart_requested:
        logger.info("Exiting with %d for the requested restart", RESTART_EXIT_CODE)
        return RESTART_EXIT_CODE
    return 0


async def _stop_workers(
    stop: asyncio.Event,
    stop_task: asyncio.Task[Any],
    web_task: asyncio.Task[None] | None,
    workers: list[asyncio.Task[Any]],
) -> None:
    """Let the web server finish (bounded), then cancel the other loops."""
    stop.set()  # _run_web_server turns this into uvicorn's should_exit
    if web_task is not None and not web_task.done():
        _, still_running = await asyncio.wait({web_task}, timeout=_WEB_SHUTDOWN_TIMEOUT_SEC)
        if still_running:
            logger.warning(
                "Web server did not stop within %.0fs; cancelling", _WEB_SHUTDOWN_TIMEOUT_SEC
            )
    for task in (stop_task, *workers):
        task.cancel()
    results = await asyncio.gather(stop_task, *workers, return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
            logger.warning("Worker ended with an error during shutdown: %r", result)


async def _heartbeat_loop(
    settings: AppSettings,
    supervisor: PipelineSupervisor,
    db: object,
    local_storage: object,
    broadcast: LiveBroadcast,
    interval_sec: float = 1.0,
    governor: Any = None,
) -> None:
    """Push slow-changing state to /ws/live so each page can stop polling.

    Carries one ``type: "heartbeat"`` message per ``interval_sec`` containing
    everything dashboard / config / captures / history used to fetch on a
    periodic timer. Two monotonic counters (``detection_count``,
    ``capture_count``) let clients trigger HTML-fragment refreshes only when
    the underlying state actually changes — REST endpoints stay intact for
    automations that aren't on a websocket. Reads the supervisor's current
    processor each tick so the state reflects Standby (no processor) live.
    """
    from rfobserver.web.routes.api import (
        build_status_bar_html,
        build_zms_status_payload,
    )
    from rfobserver.web.routes.modules import build_modules_payload

    while True:
        try:
            processor = supervisor.processor
            module_manager = getattr(processor, "_module_manager", None)
            if processor is not None and hasattr(processor, "recording_status"):
                rec_status: dict[str, object] = processor.recording_status()
            else:
                rec_status = {"state": "idle", "file": None, "bytes": 0, "duration_sec": 0}

            try:
                detection_count = (
                    await db.count_detections() if hasattr(db, "count_detections") else 0
                )
            except Exception:
                detection_count = 0

            # From the capture index: a directory walk here ran on the event
            # loop every second and starved the receiver on a large archive.
            try:
                capture_count = int(local_storage.capture_count())  # type: ignore[attr-defined]
            except Exception:
                capture_count = 0

            await broadcast.publish(
                {
                    "type": "heartbeat",
                    "status_bar_html": build_status_bar_html(settings, active=supervisor.active),
                    "recording": rec_status,
                    "replay": supervisor.replay_status(),
                    "zms": build_zms_status_payload(settings, processor),
                    "modules": build_modules_payload(module_manager),
                    "detection_count": detection_count,
                    "capture_count": capture_count,
                    "storage": governor.state.to_health() if governor is not None else None,
                }
            )
        except Exception:
            logger.exception("Heartbeat publish failed; continuing")

        await asyncio.sleep(interval_sec)


def _retention_days(configured: int, pressure_cap: int, pressure: bool) -> int:
    """Retention in days for one class of data: the configured value, cut to
    the pressure cap at storage step >= 2 (which applies even when the
    configured retention is disabled). 0 = do not prune."""
    if not pressure:
        return configured
    return pressure_cap if configured <= 0 else min(configured, pressure_cap)


async def _run_retention(settings: AppSettings, db: Any, *, pressure: bool) -> None:
    """One retention pass. Each part has its own try so one failure does not
    stop the rest, and the pipeline keeps running regardless."""
    from rfobserver.storage.governor import PRESSURE_DETECTION_DAYS, PRESSURE_PSD_DAYS

    parts: list[tuple[str, int]] = [
        ("blobs", _retention_days(settings.DB_RETENTION_DAYS, PRESSURE_PSD_DAYS, pressure)),
        (
            "detections",
            _retention_days(settings.STATS_RETENTION_DAYS, PRESSURE_DETECTION_DAYS, pressure),
        ),
        ("avg_windows", settings.STATS_RETENTION_DAYS),
        ("avg_minutes", settings.STATS_RETENTION_DAYS),
        ("avg_tiers", settings.STATS_RETENTION_DAYS),
    ]
    for what, days in parts:
        if days <= 0:
            continue
        try:
            if what == "blobs":
                await db.prune_avg_psd_blobs(days)
            else:
                await db.delete_older_than(what, days)
        except Exception:
            logger.exception("Retention of %s failed; continuing", what)


async def _restore_storage_flag(governor: Any, db: Any) -> None:
    """Load the persisted sticky flag and its last write error into the governor."""
    from rfobserver.storage.governor import DEGRADED_CONFIG_KEY, LAST_WRITE_ERROR_CONFIG_KEY

    governor.restore_degraded(
        await db.get_config(DEGRADED_CONFIG_KEY),
        await db.get_config(LAST_WRITE_ERROR_CONFIG_KEY),
    )


# Floor on the retention interval: 0 (or a tiny value) must not re-run
# retention back to back on the writer connection.
_MIN_CLEANUP_INTERVAL_SEC = 60.0


async def _cleanup_loop(
    settings: AppSettings,
    db: Any,
    governor: Any = None,
    wake: asyncio.Event | None = None,
) -> None:
    """Scheduled DB retention.

    PSD blobs expire after DB_RETENTION_DAYS; stats rows, detections and
    minute rollups after STATS_RETENTION_DAYS. At storage step >= 2 the blob
    and detection cutoffs tighten to the pressure caps. Runs one pass
    immediately, then every DB_CLEANUP_INTERVAL_SEC, or at once when ``wake``
    is set (the storage loop sets it on entering step 2). The interval is
    clamped to at least _MIN_CLEANUP_INTERVAL_SEC.
    """
    while True:
        pressure = governor is not None and governor.state.pressure
        await _run_retention(settings, db, pressure=pressure)
        interval = max(_MIN_CLEANUP_INTERVAL_SEC, float(settings.DB_CLEANUP_INTERVAL_SEC))
        if wake is None:
            await asyncio.sleep(interval)
            continue
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(wake.wait(), timeout=interval)
        wake.clear()


def _active_capture_names(supervisor: Any) -> set[str]:
    """The capture being recorded or finalized, which eviction must not take."""
    proc = getattr(supervisor, "processor", None)
    if proc is None or not hasattr(proc, "recording_status"):
        return set()
    st = proc.recording_status()
    name = st.get("file")
    if st.get("state") in ("recording", "finalizing") and name:
        return {str(name)}
    return set()


async def _storage_tick(
    settings: AppSettings,
    governor: Any,
    db: Any,
    local_storage: Any,
    supervisor: Any,
    retention_wake: asyncio.Event,
) -> None:
    """One governor tick: sample, decide, act, persist the sticky flag."""
    from rfobserver.storage.burst_archive import BurstArchive
    from rfobserver.storage.governor import GB, YOUNG_CAPTURE_SEC, persist_degraded_change

    # The active-capture snapshot and the tick's start time are taken together.
    # A capture begun after this point (file_stats can queue behind the writer
    # for tens of seconds) is caught at eviction by exclude_fn, and its fresh
    # mtime (>= not_after) keeps it out of both the eviction and the evictable count.
    active = _active_capture_names(supervisor)
    started = time.time()
    try:
        db_file, db_reusable = await db.file_stats()
    except Exception:
        # The disk decision, eviction and the tick count must not wait on the DB.
        logger.exception("Could not read the DB file size; sampling without it")
        db_file, db_reusable = 0, 0
    sample = await asyncio.to_thread(
        local_storage.sample,
        db_path=Path(settings.DB_PATH),
        active_names=active,
        db_file_bytes=db_file,
        db_reusable_bytes=db_reusable,
        not_after=started,
    )
    prev_step = governor.state.step
    actions = governor.tick(
        sample, min_free_gb=settings.DISK_MIN_FREE_GB, now=datetime.now(timezone.utc)
    )
    st = governor.state
    if st.step != prev_step:
        log = logger.warning if st.step > prev_step else logger.info
        log(
            "Storage step %d -> %d (%s): %.1f GB free, floor %.1f GB",
            prev_step,
            st.step,
            st.to_health()["step_text"],
            sample.data.free_bytes / 1024**3,
            st.floor_bytes / 1024**3,
        )
    # The burst cap and step-1 eviction reuse the sample's walk of bursts/:
    # bursts/ is walked again only when there is something in it to delete.
    burst_cap = int(float(settings.BURST_ARCHIVE_MAX_GB) * GB)
    if sample.bursts_bytes > burst_cap:
        await asyncio.to_thread(BurstArchive(local_storage.storage_path).enforce_cap, burst_cap)
    if actions.evict_to_free_bytes is not None:
        target = actions.evict_to_free_bytes
        # Isolated bursts go first. The capture eviction below then deletes
        # nothing when they alone met the target: it checks free space before
        # each delete.
        if sample.old_bursts_bytes > 0:
            await asyncio.to_thread(
                BurstArchive(local_storage.storage_path).evict_until_free, target
            )
        # on_evict runs on the worker thread; only collect ages there and call
        # the governor once the thread returns.
        young: list[tuple[str, float]] = []

        def on_evict(path: Path, age_sec: float) -> None:
            if age_sec < YOUNG_CAPTURE_SEC:
                young.append((path.name, age_sec))

        await asyncio.to_thread(
            local_storage.evict_until_free,
            target,
            exclude=active,
            exclude_fn=lambda: _active_capture_names(supervisor),
            not_after=started,
            on_evict=on_evict,
        )
        if young:
            names = ", ".join(f"{name} {age:.0f} s" for name, age in young)
            logger.warning(
                "Storage floor: evicted %d automatic captures within 10 minutes of "
                "recording (%s); free %.1f GB, floor %.1f GB",
                len(young),
                names,
                sample.data.free_bytes / 1024**3,
                st.floor_bytes / 1024**3,
            )
            # A fresh timestamp, not `started`: eviction runs after the tick's
            # own `now` (governor.tick() above) and can take a while under
            # asyncio.to_thread, so the window that note_young_evictions and
            # the later tick() compare against should start from when the
            # evictions actually happened, not when this tick began.
            governor.note_young_evictions(
                len(young),
                min(age for _, age in young),
                datetime.now(timezone.utc),
            )
    if actions.start_pressure_prune:
        retention_wake.set()
    try:
        await persist_degraded_change(governor, db)
    except Exception:
        logger.exception("Could not persist the storage degraded flag; retrying next tick")


async def _storage_loop(
    settings: AppSettings,
    governor: Any,
    db: Any,
    local_storage: Any,
    supervisor: Any,
    retention_wake: asyncio.Event,
) -> None:
    """Every STORAGE_CHECK_SEC: one governor tick. A failed tick is logged and
    the loop continues; the published state keeps its last value."""
    while True:
        try:
            await _storage_tick(settings, governor, db, local_storage, supervisor, retention_wake)
        except Exception:
            logger.exception("Storage check failed; continuing")
        await asyncio.sleep(max(1.0, float(settings.STORAGE_CHECK_SEC)))


def _minute_str(when: datetime) -> str:
    """Minute-resolution key, matching avg_minutes.minute_start."""
    return when.strftime("%Y-%m-%dT%H:%M")


def _parse_minute(key: str) -> datetime:
    return datetime.fromisoformat(key + ":00+00:00")


async def _rollup_span(db: SensorDatabase, since: datetime, until: datetime) -> int:
    """Fold one bounded span of windows into avg_minutes."""
    rows: list[WindowRow] = []
    async for chunk in db.iter_rollup_windows(since=since, until=until, chunk=1000):
        rows.extend(chunk)
    if not rows:
        return 0
    written: int = await db.upsert_avg_minutes(fold_windows(rows))
    return written


def _rollup_lag(settings: AppSettings) -> timedelta:
    """How far the forward rollup trails now. A window is inserted about one
    window after its start (it is persisted when it closes), so the last window
    of a minute can land after the minute ends; waiting a few windows lets it
    in before the minute is folded."""
    return timedelta(seconds=max(10.0, 4.0 * float(settings.DURATION_SEC)))


async def _rollup_forward(
    db: SensorDatabase,
    now: datetime,
    lag: timedelta = timedelta(0),
    pending_since: datetime | None = None,
) -> None:
    """Fold every minute that has closed (by ``lag``) since the last run.

    ``pending_since`` is the window start of the oldest averaged-window write
    still queued on the pipeline's background writer. The pass never folds that
    window's minute or later, since a backlog can land rows far past ``lag``
    and a folded minute is not revisited.
    """
    closed = (now - lag).replace(second=0, microsecond=0)
    if pending_since is not None:
        closed = min(closed, pending_since.replace(second=0, microsecond=0))
    key = await db.get_config(ROLLUP_NEWEST_KEY)
    if key is None:
        # First run: anchor at the current minute and let the backfill reach
        # back, so a fresh start does not scan the whole table up front.
        await db.set_config(ROLLUP_NEWEST_KEY, _minute_str(closed))
        return
    since = _parse_minute(key)
    deadline = time.monotonic() + _ROLLUP_BUDGET_SEC
    while since < closed and time.monotonic() < deadline:
        until = min(since + _ROLLUP_SPAN, closed)
        await _rollup_span(db, since, until)
        since = until
        await db.set_config(ROLLUP_NEWEST_KEY, _minute_str(since))


async def _rollup_backfill(db: SensorDatabase, now: datetime) -> None:
    """Extend the rollup backwards, newest history first."""
    oldest_window = await db.oldest_avg_window_time()
    if oldest_window is None:
        return
    key = await db.get_config(ROLLUP_OLDEST_KEY)
    if key is None:
        key = await db.get_config(ROLLUP_NEWEST_KEY)
        if key is None:
            return
        await db.set_config(ROLLUP_OLDEST_KEY, key)
    until = _parse_minute(key)
    floor = oldest_window.replace(second=0, microsecond=0)
    deadline = time.monotonic() + _ROLLUP_BUDGET_SEC
    while until > floor and time.monotonic() < deadline:
        since = max(until - _ROLLUP_SPAN, floor)
        await _rollup_span(db, since, until)
        until = since
        await db.set_config(ROLLUP_OLDEST_KEY, _minute_str(until))


def _pending_write_start(supervisor: Any) -> datetime | None:
    """The live processor's oldest unfinished averaged-window write start."""
    proc = getattr(supervisor, "processor", None) if supervisor is not None else None
    value = getattr(proc, "oldest_pending_write_start", None) if proc is not None else None
    return value if isinstance(value, datetime) else None


async def _rollup_loop(settings: AppSettings, db: SensorDatabase, supervisor: Any = None) -> None:
    """Keep avg_minutes in step with avg_windows.

    The forward pass folds minutes that have just closed (about 120 windows).
    The backfill pass deepens history newest-first, so the peak finder works on
    recent data immediately instead of waiting for a full pass over the table.
    """
    while True:
        try:
            now = datetime.now(timezone.utc)
            await _rollup_forward(
                db, now, _rollup_lag(settings), pending_since=_pending_write_start(supervisor)
            )
            await _rollup_backfill(db, now)
        except Exception:
            logger.exception("avg_minutes rollup pass failed")
        await asyncio.sleep(settings.PEAKS_ROLLUP_INTERVAL_SEC)


# An hour's detection counts are stored once it has been over this long:
# attribution (rtl_433) lands seconds after the detection row, and a stored
# hour is not revisited.
DET_HOURS_SETTLE = timedelta(minutes=15)
# Hours caught up per pass (after downtime), with a pause between, so a long
# catch-up never loads the sensor hard.
_DET_HOURS_PER_PASS = 24
_DET_HOURS_PAUSE_SEC = 1.0


async def _detection_hours_pass(
    db: SensorDatabase, read_db: SensorDatabase | None, now: datetime
) -> None:
    """Store the counts of every hour that has settled since the last pass.

    The first pass only records the current hour as the start: history before
    it is not counted (no backfill). The counting reads on ``read_db`` when
    there is one, so the pipeline's writer is held only for the small insert.
    """
    from rfobserver.storage.database import DET_HOURS_DONE_KEY, DET_HOURS_SINCE_KEY

    done_raw = await db.get_config(DET_HOURS_DONE_KEY)
    if done_raw is None:
        start = int(now.timestamp()) // 3600 * 3600
        await db.set_config(DET_HOURS_SINCE_KEY, str(start))
        await db.set_config(DET_HOURS_DONE_KEY, str(start))
        logger.info(
            "Detection hours: counting from %s", datetime.fromtimestamp(start, timezone.utc)
        )
        return
    done = int(done_raw)
    settled = (now - DET_HOURS_SETTLE).timestamp()
    reader = read_db if read_db is not None else db
    for _ in range(_DET_HOURS_PER_PASS):
        if done + 3600 > settled:
            return
        rows = await reader.count_detections_by_hour(done, done + 3600)
        await db.store_detection_hours(done, done + 3600, rows)
        done += 3600
        await db.set_config(DET_HOURS_DONE_KEY, str(done))
        await asyncio.sleep(_DET_HOURS_PAUSE_SEC)


async def _detection_hours_loop(db: SensorDatabase, read_db: SensorDatabase | None) -> None:
    while True:
        try:
            await _detection_hours_pass(db, read_db, datetime.now(timezone.utc))
        except Exception:
            logger.exception("Detection hours pass failed")
        await asyncio.sleep(60)


COLLECTION_FLUSH_SEC = 15.0


async def _collection_loop(stats: CollectionStats, db: SensorDatabase) -> None:
    """Flush the collection statistics every COLLECTION_FLUSH_SEC. A failed
    flush keeps its figures for the next one."""
    while True:
        try:
            await stats.flush(db, time.time())
        except Exception:
            logger.exception("Collection statistics flush failed")
        await asyncio.sleep(COLLECTION_FLUSH_SEC)


async def _run_web_server(
    settings: AppSettings,
    supervisor: PipelineSupervisor,
    database: object,
    write_database: object,
    broadcast: LiveBroadcast,
    beacon: ProgressBeacon,
    stop: asyncio.Event,
    storage_governor: Any = None,
    rfdb_writer: Any = None,
    local_storage: Any = None,
    schedules: Any = None,
    fleet_status: Callable[[], dict[str, Any]] | None = None,
    fleet_port: int | None = None,
    fleet_link: bool = False,
    request_restart: Callable[[], None] | None = None,
) -> None:
    """Run the FastAPI web server as an async task."""
    import uvicorn

    from rfobserver.web.app import create_app, enable_fleet

    app = create_app(settings)
    if fleet_status is not None and fleet_port is not None:
        enable_fleet(app, port=fleet_port, status=fleet_status, link=fleet_link)
    app.state.request_restart = request_restart
    app.state.supervisor = supervisor
    app.state.beacon = beacon
    app.state.database = database
    app.state.write_database = write_database
    app.state.storage_governor = storage_governor
    app.state.rfdb_writer = rfdb_writer
    app.state.local_storage = local_storage
    app.state.schedules = schedules
    app.state.broadcast = broadcast
    app.state.processor = supervisor.processor

    # Keep app.state.processor pointed at the live processor (or None in
    # Standby) as the supervisor starts/stops it.
    def _sync_processor(processor: object | None) -> None:
        app.state.processor = processor

    supervisor._on_processor_change = _sync_processor

    config = uvicorn.Config(
        app,
        host=settings.WEB_HOST,
        port=settings.WEB_PORT,
        log_level=settings.LOG_LEVEL.lower(),
        timeout_graceful_shutdown=_WEB_GRACEFUL_SHUTDOWN_SEC,
    )
    server = _build_web_server(config)

    async def _exit_on_stop() -> None:
        await stop.wait()
        server.should_exit = True

    watcher = asyncio.create_task(_exit_on_stop())
    try:
        await server.serve()
    finally:
        watcher.cancel()
