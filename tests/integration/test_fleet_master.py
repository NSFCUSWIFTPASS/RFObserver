"""End to end: a fleet master started as a real ``python -m rfobserver run``.

Each run starts the sensor with the mock receiver and the fleet on, on free
ports from the OS, in a temporary working directory. Every process the run
starts (the sensor and its fleet child) carries a marker in its environment,
and the fixture SIGKILLs every process with that marker at the end, so
nothing is left behind even when a test fails.
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux only")

_SRC = str(Path(__file__).resolve().parents[2] / "src")
_HOST = "127.0.0.1"
_HOSTNAME = "fleet-it-master"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind((_HOST, 0))
        return int(s.getsockname()[1])


def _port_free(port: int) -> bool:
    """True when nothing listens on the port (a TIME_WAIT left by a client does not count)."""
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((_HOST, port))
        except OSError:
            return False
        return True


def _get(port: int, path: str) -> Any:
    """GET JSON, or None when the server does not answer."""
    try:
        with urllib.request.urlopen(f"http://{_HOST}:{port}{path}", timeout=2) as r:
            return json.loads(r.read())
    except (urllib.error.URLError, OSError, ValueError):
        return None


def _wait(cond: Any, timeout: float, what: str, interval: float = 0.2) -> Any:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = cond()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout} s waiting for {what} (last: {last!r})")


def _marked_pids(marker: str) -> list[int]:
    needle = f"RFOBS_IT_MARKER={marker}".encode()
    pids = []
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            env = (entry / "environ").read_bytes()
        except OSError:
            continue
        if needle in env.split(b"\0"):
            pids.append(int(entry.name))
    return pids


def _alive(pid: int) -> bool:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return False
    return stat.rsplit(")", 1)[1].split()[0] != "Z"  # a zombie is gone in all but name


class Master:
    """Starts sensors that are fleet masters; kills everything they started at the end."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.marker = uuid.uuid4().hex
        self.procs: list[subprocess.Popen[bytes]] = []
        self.logs: list[Path] = []

    def start(self, fleet_port: int, web_port: int) -> subprocess.Popen[bytes]:
        n = len(self.procs)
        cwd = self.tmp_path / f"run{n}"
        cwd.mkdir()
        # No RFOBS_* from this shell, and no INVOCATION_ID (not under systemd).
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith("RFOBS_") and k != "INVOCATION_ID"
        }
        env.update(
            {
                "PYTHONPATH": _SRC,
                "RFOBS_IT_MARKER": self.marker,
                "RFOBS_MOCK_RECEIVER": "true",
                "RFOBS_FLEET_ENABLED": "true",
                "RFOBS_FLEET_PORT": str(fleet_port),
                "RFOBS_FLEET_MDNS": "false",
                "RFOBS_MDNS_ENABLED": "false",
                "RFOBS_WEB_PORT": str(web_port),
                "RFOBS_WEB_HOST": _HOST,
                "RFOBS_HOSTNAME": _HOSTNAME,
                "RFOBS_STORAGE_PATH": str(cwd / "storage"),
                "RFOBS_DB_PATH": str(cwd / "storage" / "rfobserver.db"),
            }
        )
        log = cwd / "sensor.log"
        self.logs.append(log)
        with log.open("wb") as out:
            proc = subprocess.Popen(
                [sys.executable, "-m", "rfobserver", "run"],
                cwd=cwd,
                env=env,
                stdout=out,
                stderr=subprocess.STDOUT,
            )
        self.procs.append(proc)
        return proc

    def log_tail(self, lines: int = 40) -> str:
        out = []
        for log in self.logs:
            with contextlib.suppress(OSError):
                out.append(f"--- {log} ---\n" + "\n".join(log.read_text().splitlines()[-lines:]))
        return "\n".join(out)

    def kill_all(self) -> None:
        for proc in self.procs:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
        for pid in _marked_pids(self.marker):
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, signal.SIGKILL)
        for proc in self.procs:
            with contextlib.suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=5)


@pytest.fixture
def master(tmp_path: Path) -> Any:
    m = Master(tmp_path)
    try:
        yield m
    finally:
        m.kill_all()
        leftovers = [p for p in _marked_pids(m.marker) if _alive(p)]
        print(m.log_tail())  # pytest shows it only for a failed test
        assert not leftovers, f"processes left behind: {leftovers}"


def _health(port: int) -> dict[str, Any] | None:
    body = _get(port, "/api/health")
    return body if isinstance(body, dict) else None


def _fleet(port: int) -> dict[str, Any]:
    body = _health(port)
    return (body or {}).get("fleet") or {}


def _wait_running(master: Master, fleet_port: int, web_port: int) -> dict[str, Any]:
    _wait(lambda: _health(web_port), 45, "the sensor page")
    return _wait(
        lambda: _fleet(web_port) if _fleet(web_port).get("state") == "running" else None,
        30,
        "the fleet child to run",
    )


def test_master_runs_fleet_restarts_child_and_stops_it(master: Master) -> None:
    fleet_port, web_port = _free_port(), _free_port()
    proc = master.start(fleet_port, web_port)

    # 1. The fleet lists the master's own sensor; health reports it running.
    _wait_running(master, fleet_port, web_port)
    sensors = _wait(
        lambda: (_get(fleet_port, "/fleet/api/sensors") or {}).get("sensors"),
        30,
        "the fleet's sensor list",
    )
    assert len(sensors) == 1, sensors
    assert sensors[0]["source"] == "self"
    assert sensors[0]["id"] == _HOSTNAME
    fleet = _fleet(web_port)
    assert fleet["enabled"] is True
    assert fleet["port"] == fleet_port
    child_pid = fleet["pid"]
    assert isinstance(child_pid, int)

    # 2. A killed child comes back.
    os.kill(child_pid, signal.SIGKILL)
    back = _wait(
        lambda: (
            f
            if (f := _fleet(web_port)).get("state") == "running"
            and (f.get("restarts_total") or 0) >= 1
            and f.get("pid") != child_pid
            else None
        ),
        15,
        "the fleet child to restart",
    )
    assert back["restarts_total"] >= 1
    _wait(lambda: _get(fleet_port, "/fleet/api/sensors"), 15, "the restarted fleet to answer")

    # 3. Stopping the sensor stops the fleet too.
    proc.send_signal(signal.SIGTERM)
    _wait(
        lambda: _port_free(fleet_port) and _port_free(web_port),
        15,
        "both ports to free after SIGTERM",
    )
    proc.wait(timeout=15)
    assert not _alive(back["pid"])


def test_fleet_port_taken_leaves_sensor_up_and_reports_restarting(master: Master) -> None:
    fleet_port, web_port = _free_port(), _free_port()
    holder = socket.socket()
    try:
        holder.bind((_HOST, fleet_port))
        holder.listen()
        proc = master.start(fleet_port, web_port)
        _wait(lambda: _health(web_port), 45, "the sensor page")

        def bind_failure() -> dict[str, Any] | None:
            f = _fleet(web_port)
            detail = (f.get("detail") or "").lower()
            if f.get("state") == "restarting" and (
                "address already in use" in detail or "errno 98" in detail
            ):
                return f
            return None

        fleet = _wait(bind_failure, 20, "the fleet to report the port in use")
        assert fleet["enabled"] is True
        # The sensor itself is unaffected.
        assert _health(web_port) is not None
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=15)
    finally:
        holder.close()


def test_sigkilled_sensor_takes_the_fleet_with_it(master: Master) -> None:
    fleet_port, web_port = _free_port(), _free_port()
    proc = master.start(fleet_port, web_port)
    _wait_running(master, fleet_port, web_port)
    _wait(lambda: _get(fleet_port, "/fleet/api/sensors"), 30, "the fleet to answer")

    proc.kill()
    proc.wait(timeout=5)
    _wait(lambda: _port_free(fleet_port), 5, "the fleet port to free (pdeathsig)")
