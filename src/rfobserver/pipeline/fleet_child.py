"""Fleet master support: the port rule and the child supervisor.

The fleet server runs as a separate child process of the sensor so a fleet
failure can never slow or stop capture. This module holds the port rule that
decides where the sensor page and the fleet page listen, the command line
that starts the fleet, and ``FleetChild``, the supervisor that starts,
restarts and stops the fleet child.

The supervisor logs every line the child prints under the
``rfobserver.fleet_child`` logger. When the child exits it restarts it after
a backoff that starts at 2 s, doubles while the child keeps exiting within
30 s of starting, is capped at 60 s and resets after 5 minutes up; it never
gives up. The child runs in its own session. It is started with
``--parent-pid`` and then sets ``PR_SET_PDEATHSIG`` to SIGTERM itself
(Linux), so a sensor that is SIGKILLed takes the fleet with it; it also runs
at nice 10 and off the sensor's writer core (``prepare_fleet_child``).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import signal
import sys
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from rfobserver.config import AppSettings

logger = logging.getLogger(__name__)
child_logger = logging.getLogger("rfobserver.fleet_child")

_SENSOR_FALLBACK_PORT = 8080

_BACKOFF_START_SEC = 2.0
_BACKOFF_MAX_SEC = 60.0
_QUICK_EXIT_SEC = 30.0  # an exit within this of starting doubles the backoff
_RESET_AFTER_SEC = 300.0  # up this long resets the backoff
_OUTPUT_DRAIN_SEC = 2.0  # how long to wait for the last output after an exit
_LINE_LIMIT_BYTES = 1 << 20  # longest output line kept whole; longer ones are dropped

_PR_SET_PDEATHSIG = 1


def fleet_ports(web_port: int, fleet_port: int) -> tuple[int, str | None]:
    """Return ``(web_port_to_use, refusal_reason)`` for the sensor and fleet pages.

    A headless sensor (``web_port`` 0) never clashes. When both want port 80
    the sensor page moves to 8080. Any other clash is refused: the sensor
    keeps its port and the reason says why the fleet will not start.
    """
    if web_port == 0 or web_port != fleet_port:
        return web_port, None
    if web_port == 80:
        return _SENSOR_FALLBACK_PORT, None
    return web_port, (
        f"fleet port {fleet_port} is the same as the sensor web port "
        f"{web_port}; set FLEET_PORT or WEB_PORT to differ "
        f"(the sensor page only moves aside from port 80, to {_SENSOR_FALLBACK_PORT})"
    )


def fleet_argv(settings: AppSettings, web_port: int) -> list[str]:
    """The command line of the fleet child, with the same interpreter as the sensor.

    The master's own sensor is passed as ``--self ADDR:PORT --self-id HOSTNAME``.
    ``ADDR`` is ``WEB_HOST``, or ``127.0.0.1`` when that is a wildcard; an
    IPv6 address is bracketed. A headless sensor (``web_port`` 0) has no page,
    so the pair is left out. ``--no-access-log`` keeps one line per HTTP
    request out of the sensor's log. ``--parent-pid`` is this process, so the
    child can tie its life to it.
    """
    argv = [
        sys.executable,
        "-m",
        "rfobserver",
        "fleet",
        "--host",
        settings.WEB_HOST,
        "--port",
        str(settings.FLEET_PORT),
        "--state-dir",
        settings.FLEET_STATE_DIR,
        "--no-access-log",
        "--parent-pid",
        str(os.getpid()),
    ]
    if web_port != 0:
        addr = settings.WEB_HOST
        if addr in ("0.0.0.0", "::"):
            addr = "127.0.0.1"
        elif ":" in addr and not addr.startswith("["):
            addr = f"[{addr}]"
        argv += ["--self", f"{addr}:{web_port}", "--self-id", settings.HOSTNAME]
    if not settings.FLEET_MDNS:
        argv.append("--no-mdns")
    return argv


def _set_pdeathsig() -> bool:
    """In the fleet child: get SIGTERM when the sensor dies (Linux).

    Done in the child after exec, not as ``preexec_fn``: with ``preexec_fn``
    CPython must fully fork() the sensor (gigabytes of RSS) instead of
    vfork, which stalls its capture threads. Returns False where ``prctl``
    is not available.
    """
    try:
        import ctypes

        prctl = ctypes.CDLL("libc.so.6", use_errno=True).prctl
        prctl.argtypes = [ctypes.c_int, ctypes.c_ulong]
        prctl.restype = ctypes.c_int
        return bool(prctl(_PR_SET_PDEATHSIG, int(signal.SIGTERM)) == 0)
    except (ImportError, OSError, AttributeError):
        return False


def _yield_to_sensor() -> None:
    """In the fleet child: run at nice 10 and off the last core.

    The sensor pins its file writer to the last core (``os.cpu_count() - 1``);
    the fleet stays off it where the box has more than one core. Errors are
    logged at debug and ignored.
    """
    try:
        os.nice(10)
    except (OSError, AttributeError) as exc:
        logger.debug("fleet child could not lower its priority: %s", exc)
    setaffinity = getattr(os, "sched_setaffinity", None)
    total = os.cpu_count() or 1
    if setaffinity is None or total < 2:
        return
    try:
        cores = set(os.sched_getaffinity(0)) - {total - 1}
        if cores:
            setaffinity(0, cores)
    except OSError as exc:
        logger.debug("fleet child could not leave the writer core: %s", exc)


def prepare_fleet_child(parent_pid: int) -> bool:
    """First thing in the fleet child: tie its life to the sensor and yield to it.

    Sets ``PR_SET_PDEATHSIG`` (SIGTERM), then returns False when the parent
    is no longer ``parent_pid`` (it died before the ``prctl``, so the signal
    will never come; the caller exits). Otherwise lowers the priority and
    leaves the writer core, and returns True.
    """
    _set_pdeathsig()
    if os.getppid() != parent_pid:
        return False
    _yield_to_sensor()
    return True


_ERROR_LINE = re.compile(
    r"^(ERROR|CRITICAL)\b|\s(ERROR|CRITICAL)\s|^Traceback|^\w+(Error|Exception):"
)


def _looks_like_error(line: str) -> bool:
    """A child output line worth reporting as the reason it exited: one logged
    at ERROR or CRITICAL (uvicorn's or ours), or a traceback's first or last line."""
    return _ERROR_LINE.search(line) is not None


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class FleetChild:
    """Start, watch, restart and stop the fleet child process.

    ``clock`` and ``sleep`` drive the restart backoff and are injectable so
    tests need not wait. ``run()`` never raises because the child failed: a
    failed spawn, or any other error while starting or watching the child,
    counts as an exit and is retried like one.

    An instance is single-use: once ``stop()`` has been called (or ``run()``
    cancelled) it never starts the child again. Build a new one per start.
    """

    def __init__(
        self,
        argv: list[str],
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._argv = list(argv)
        self._clock = clock
        self._sleep = sleep
        self._proc: asyncio.subprocess.Process | None = None
        self._stopping = False
        self._backoff = _BACKOFF_START_SEC
        self._last_line: str | None = None
        # The last line that reads as an error: uvicorn logs its shutdown
        # lines after a bind error, so the last line alone would hide it.
        self._last_error: str | None = None
        self._state = "stopped"
        self._since_utc: str | None = _now_iso()
        self._restarts_total = 0
        self._last_exit_code: int | None = None
        self._detail: str | None = None

    def _set_state(self, state: str, detail: str | None = None) -> None:
        self._state = state
        self._detail = detail
        self._since_utc = _now_iso()

    def status(self) -> dict[str, Any]:
        """The health keys except ``enabled`` and ``port``, which the caller adds."""
        proc = self._proc
        running = self._state == "running" and proc is not None and proc.returncode is None
        return {
            "state": self._state,
            "pid": proc.pid if running and proc is not None else None,
            "restarts_total": self._restarts_total,
            "last_exit_code": self._last_exit_code,
            "since_utc": self._since_utc,
            "detail": self._detail,
        }

    @staticmethod
    def refused(reason: str) -> dict[str, Any]:
        """The status of a fleet that is not started because of a port clash."""
        return {
            "state": "refused",
            "pid": None,
            "restarts_total": 0,
            "last_exit_code": None,
            "since_utc": _now_iso(),
            "detail": reason,
        }

    async def run(self) -> None:
        """Keep the child running until ``stop()`` is called or this is cancelled."""
        try:
            while not self._stopping:
                try:
                    code, up_sec = await self._run_once()
                except Exception as exc:  # never raise into the sensor's run()
                    logger.exception("fleet supervisor error")
                    self._last_line = self._last_error = f"supervisor error: {exc}"
                    code, up_sec = None, 0.0
                if self._stopping:
                    break
                await self._backoff_then_restart(code, up_sec)
        except asyncio.CancelledError:
            await self.stop()
            raise
        if self._state != "stopped":
            self._set_state("stopped")

    async def _run_once(self) -> tuple[int | None, float]:
        """Start the child and wait for it to exit: ``(exit code, seconds up)``.

        The exit code is None when the child could not be started at all.
        """
        self._last_line = None
        self._last_error = None
        started = self._clock()
        try:
            proc = await asyncio.create_subprocess_exec(
                *self._argv,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                start_new_session=True,
                limit=_LINE_LIMIT_BYTES,
            )
        except Exception as exc:  # OSError and the like
            logger.warning("fleet child failed to start: %s", exc)
            self._last_line = self._last_error = f"failed to start: {exc}"
            return None, self._clock() - started
        self._proc = proc
        if self._stopping:
            # stop() ran while the child was being spawned and could not see it.
            await self.stop()
            return proc.returncode, self._clock() - started
        self._set_state("running")
        logger.info("fleet child started (pid %d)", proc.pid)
        reader = asyncio.create_task(self._pump(proc))
        try:
            code = await proc.wait()
            # The pipe closes at exit; let the reader log the last lines.
            await asyncio.wait({reader}, timeout=_OUTPUT_DRAIN_SEC)
        finally:
            if not reader.done():
                reader.cancel()
            try:
                await reader
            except asyncio.CancelledError:
                pass
            except Exception as exc:  # retrieve it; the next start gets a new reader
                logger.warning("fleet child output reader failed: %r", exc)
        return code, self._clock() - started

    async def _pump(self, proc: asyncio.subprocess.Process) -> None:
        """Log each line of the child's output; keep the last one and the last error."""
        stream = proc.stdout
        if stream is None:
            return
        while True:
            try:
                raw = await stream.readline()
            except ValueError:
                # A line over the limit: asyncio has dropped what it buffered
                # of it, so log that and keep draining the pipe.
                child_logger.warning("(output line over %d bytes truncated)", _LINE_LIMIT_BYTES)
                continue
            if not raw:
                return
            line = raw.decode("utf-8", errors="replace").rstrip()
            if line:
                self._last_line = line
                if _looks_like_error(line):
                    self._last_error = line
                child_logger.info("%s", line)

    async def _backoff_then_restart(self, code: int | None, up_sec: float) -> None:
        self._last_exit_code = code
        self._restarts_total += 1
        if up_sec >= _RESET_AFTER_SEC:
            self._backoff = _BACKOFF_START_SEC
        delay = self._backoff
        if up_sec < _QUICK_EXIT_SEC:
            self._backoff = min(self._backoff * 2, _BACKOFF_MAX_SEC)
        detail = (
            self._last_error
            or self._last_line
            or (f"exited with code {code}" if code is not None else "failed to start")
        )
        self._set_state("restarting", detail)
        logger.warning(
            "fleet child exited (code %s) after %.1f s; restarting in %.0f s: %s",
            code,
            up_sec,
            delay,
            detail,
        )
        await self._sleep(delay)

    async def stop(self, timeout_sec: float = 5.0) -> None:
        """SIGTERM the child's process group, wait ``timeout_sec``, then SIGKILL."""
        self._stopping = True
        proc = self._proc
        if proc is not None and proc.returncode is None:
            self._signal(proc, signal.SIGTERM)
            try:
                await asyncio.wait_for(proc.wait(), timeout_sec)
            except asyncio.TimeoutError:
                logger.warning("fleet child ignored SIGTERM for %.1f s; killing it", timeout_sec)
                self._signal(proc, signal.SIGKILL)
                await proc.wait()
            self._last_exit_code = proc.returncode
        if self._state != "stopped":
            self._set_state("stopped")

    @staticmethod
    def _signal(proc: asyncio.subprocess.Process, sig: int) -> None:
        """Signal the child's whole session (it is its own group leader)."""
        try:
            os.killpg(proc.pid, sig)
        except (ProcessLookupError, PermissionError):
            with contextlib.suppress(ProcessLookupError):
                proc.send_signal(sig)
