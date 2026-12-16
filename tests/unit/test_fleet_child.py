import asyncio
import contextlib
import logging
import os
import sys

import pytest

from rfobserver.config import AppSettings
from rfobserver.pipeline.fleet_child import FleetChild, fleet_argv, fleet_ports


def test_fleet_settings_default_off():
    s = AppSettings(_env_file=None)
    assert (s.FLEET_ENABLED, s.FLEET_PORT, s.FLEET_STATE_DIR, s.FLEET_MDNS) == (
        False,
        80,
        "fleet",
        True,
    )


def test_sensor_moves_to_8080_when_both_on_80():
    assert fleet_ports(80, 80) == (8080, None)


def test_ports_already_apart_are_kept():
    assert fleet_ports(8080, 80) == (8080, None)
    assert fleet_ports(9000, 80) == (9000, None)


def test_fleet_on_8080_with_sensor_on_8080_is_refused():
    web, reason = fleet_ports(8080, 8080)
    assert web == 8080 and reason and "8080" in reason


def test_headless_sensor_keeps_port_zero():
    assert fleet_ports(0, 80) == (0, None)


# --- the child supervisor -------------------------------------------------

_LOGGER = "rfobserver.fleet_child"


def _py(code: str) -> list[str]:
    return [sys.executable, "-c", code]


class _FakeSleep:
    """Records backoff sleeps; returns at once until ``block_after`` sleeps,
    then blocks forever (the test stops the supervisor there)."""

    def __init__(self, block_after: int) -> None:
        self.sleeps: list[float] = []
        self.block_after = block_after
        self.reached = asyncio.Event()

    async def __call__(self, delay: float) -> None:
        self.sleeps.append(delay)
        if len(self.sleeps) >= self.block_after:
            self.reached.set()
            await asyncio.Event().wait()


@contextlib.asynccontextmanager
async def _running(child: FleetChild):
    task = asyncio.create_task(child.run())
    try:
        yield task
    finally:
        await child.stop(timeout_sec=0.5)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def _until(cond, timeout: float = 10.0) -> None:
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not cond():
        if loop.time() > end:
            raise AssertionError("timed out waiting for the condition")
        await asyncio.sleep(0.02)


def _logged(caplog, text: str) -> bool:
    return any(r.name == _LOGGER and text in r.getMessage() for r in caplog.records)


async def test_child_output_is_logged(caplog):
    caplog.set_level(logging.INFO, logger=_LOGGER)
    child = FleetChild(_py("import time; print('hello', flush=True); time.sleep(30)"))
    async with _running(child):
        await _until(lambda: _logged(caplog, "hello"))
        st = child.status()
        assert st["state"] == "running"
        assert isinstance(st["pid"], int)
        assert st["since_utc"]


async def test_exit_restarts_with_backoff():
    sleep = _FakeSleep(block_after=3)
    child = FleetChild(_py("import sys; sys.exit(3)"), sleep=sleep)
    async with _running(child):
        await asyncio.wait_for(sleep.reached.wait(), 10)
        assert sleep.sleeps == [2, 4, 8]
        st = child.status()
        assert st["restarts_total"] == 3
        assert st["last_exit_code"] == 3
        assert st["state"] == "restarting"
        assert st["pid"] is None


async def test_backoff_caps_at_60_and_resets_after_5_min_up():
    # The supervisor reads the clock once when a child starts and once when
    # it exits. Run 8 (index 7) stays up 301 s on this clock; every other
    # run exits at once.
    uptimes = [0.0] * 7 + [301.0] + [0.0] * 4
    reads: list[int] = []

    def clock() -> float:
        i = len(reads)
        reads.append(i)
        run = i // 2
        return run * 10_000.0 + (uptimes[run] if i % 2 else 0.0)

    sleep = _FakeSleep(block_after=9)
    child = FleetChild(_py("import sys; sys.exit(1)"), clock=clock, sleep=sleep)
    async with _running(child):
        await asyncio.wait_for(sleep.reached.wait(), 20)
    # The long run waits the reset 2 s and, being no quick exit, keeps it at
    # 2: the next quick exit also waits 2, as a fresh child's first one does.
    assert sleep.sleeps == [2, 4, 8, 16, 32, 60, 60, 2, 2]


async def test_backoff_holds_between_30_s_and_5_min_up():
    uptimes = [0.0, 0.0, 100.0, 0.0, 0.0]
    reads: list[int] = []

    def clock() -> float:
        i = len(reads)
        reads.append(i)
        run = i // 2
        return run * 10_000.0 + (uptimes[run] if i % 2 else 0.0)

    sleep = _FakeSleep(block_after=4)
    child = FleetChild(_py("import sys; sys.exit(1)"), clock=clock, sleep=sleep)
    async with _running(child):
        await asyncio.wait_for(sleep.reached.wait(), 10)
    # 2, 4, then the 100 s run waits 8 and neither doubles nor resets it, so
    # the next quick exit waits 8 again.
    assert sleep.sleeps == [2, 4, 8, 8]


async def test_failed_start_reports_last_line():
    sleep = _FakeSleep(block_after=1)
    child = FleetChild(
        _py("import sys; print('starting'); print('address already in use'); print(); sys.exit(1)"),
        sleep=sleep,
    )
    async with _running(child):
        await asyncio.wait_for(sleep.reached.wait(), 10)
        st = child.status()
        assert st["state"] == "restarting"
        assert st["detail"] == "address already in use"
        assert st["last_exit_code"] == 1


async def test_failed_start_detail_is_the_error_not_the_shutdown_lines():
    # uvicorn logs the bind error, then its lifespan shutdown lines, then exits 1.
    sleep = _FakeSleep(block_after=1)
    child = FleetChild(
        _py(
            "import sys; print('INFO:     Application startup complete.'); "
            'print("ERROR:    [Errno 98] error while attempting to bind on address '
            "('0.0.0.0', 80): address already in use\"); "
            "print('INFO:     Waiting for application shutdown.'); "
            "print('INFO:     Application shutdown complete.'); sys.exit(1)"
        ),
        sleep=sleep,
    )
    async with _running(child):
        await asyncio.wait_for(sleep.reached.wait(), 10)
        st = child.status()
        assert st["state"] == "restarting"
        assert "address already in use" in st["detail"]


async def test_spawn_error_never_raises():
    sleep = _FakeSleep(block_after=2)
    child = FleetChild(["/nonexistent/rfobserver-fleet-binary"], sleep=sleep)
    async with _running(child) as task:
        await asyncio.wait_for(sleep.reached.wait(), 10)
        assert not task.done()
        st = child.status()
        assert st["state"] == "restarting"
        assert st["detail"]


async def test_stop_terminates_then_kills(caplog):
    caplog.set_level(logging.INFO, logger=_LOGGER)
    child = FleetChild(
        _py(
            "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            "print('ready', flush=True); time.sleep(60)"
        )
    )
    task = asyncio.create_task(child.run())
    try:
        await _until(lambda: _logged(caplog, "ready"))
        pid = child.status()["pid"]
        assert isinstance(pid, int)
        await asyncio.wait_for(child.stop(timeout_sec=0.5), 5)
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
        assert child.status()["state"] == "stopped"
        assert child.status()["pid"] is None
        await asyncio.wait_for(task, 5)  # run() returns once stopped
    finally:
        await child.stop(timeout_sec=0.5)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def test_cancelled_run_stops_the_child(caplog):
    caplog.set_level(logging.INFO, logger=_LOGGER)
    child = FleetChild(_py("import time; print('up', flush=True); time.sleep(60)"))
    task = asyncio.create_task(child.run())
    try:
        await _until(lambda: _logged(caplog, "up"))
        pid = child.status()["pid"]
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, 10)
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
        assert child.status()["state"] == "stopped"
    finally:
        await child.stop(timeout_sec=0.5)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="PR_SET_PDEATHSIG is Linux")
async def test_child_sets_its_own_pdeathsig(caplog):
    """The spawn has no preexec_fn; prepare_fleet_child sets the signal in the child."""
    caplog.set_level(logging.INFO, logger=_LOGGER)
    code = (
        "import ctypes, os, time\n"
        "from rfobserver.pipeline.fleet_child import prepare_fleet_child\n"
        "libc = ctypes.CDLL('libc.so.6', use_errno=True)\n"
        "v = ctypes.c_int(0)\n"
        "libc.prctl(2, ctypes.byref(v))\n"
        "before = v.value\n"
        "ok = prepare_fleet_child(os.getppid())\n"
        "libc.prctl(2, ctypes.byref(v))\n"
        "print('pdeathsig', before, v.value, ok, os.nice(0), flush=True)\n"
        "time.sleep(30)\n"
    )
    child = FleetChild(_py(code))
    async with _running(child):
        await _until(lambda: _logged(caplog, "pdeathsig"))
    assert _logged(caplog, f"pdeathsig 0 15 True {min(os.nice(0) + 10, 19)}")


def test_spawn_has_no_preexec_fn(monkeypatch):
    """A preexec_fn forces a full fork() of the sensor instead of vfork."""
    seen: list[dict] = []

    async def fake_exec(*args, **kwargs):
        seen.append(kwargs)
        raise OSError("no spawn in this test")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)
    child = FleetChild(_py("pass"))
    asyncio.run(child._run_once())
    assert seen and seen[0].get("preexec_fn") is None
    assert seen[0]["start_new_session"] is True


def test_prepare_exits_when_the_parent_is_gone(monkeypatch):
    from rfobserver.pipeline import fleet_child as fc

    calls: list[str] = []
    monkeypatch.setattr(fc, "_set_pdeathsig", lambda: calls.append("pdeathsig") or True)
    monkeypatch.setattr(fc, "_yield_to_sensor", lambda: calls.append("yield"))
    monkeypatch.setattr(os, "getppid", lambda: 4242)
    assert fc.prepare_fleet_child(4242) is True
    assert calls == ["pdeathsig", "yield"]
    calls.clear()
    assert fc.prepare_fleet_child(999) is False  # reparented: the sensor is gone
    assert calls == ["pdeathsig"]


def test_yield_to_sensor_nices_and_leaves_the_writer_core(monkeypatch):
    from rfobserver.pipeline import fleet_child as fc

    nices: list[int] = []
    pinned: list[set[int]] = []
    monkeypatch.setattr(os, "nice", lambda n: nices.append(n) or n)
    monkeypatch.setattr(os, "cpu_count", lambda: 6)
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {0, 1, 2, 3, 4, 5}, raising=False)
    monkeypatch.setattr(
        os, "sched_setaffinity", lambda pid, c: pinned.append(set(c)), raising=False
    )
    fc._yield_to_sensor()
    assert nices == [10]
    assert pinned == [{0, 1, 2, 3, 4}]

    # One core: nothing to leave.
    pinned.clear()
    monkeypatch.setattr(os, "cpu_count", lambda: 1)
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {0}, raising=False)
    fc._yield_to_sensor()
    assert pinned == []


def test_yield_to_sensor_ignores_errors(monkeypatch):
    from rfobserver.pipeline import fleet_child as fc

    def fail(*a):
        raise OSError("denied")

    monkeypatch.setattr(os, "nice", fail)
    monkeypatch.setattr(os, "cpu_count", lambda: 4)
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {0, 1, 2, 3}, raising=False)
    monkeypatch.setattr(os, "sched_setaffinity", fail, raising=False)
    fc._yield_to_sensor()  # no raise


def test_fleet_cli_parent_pid(monkeypatch, tmp_path):
    import uvicorn

    from rfobserver import cli
    from rfobserver.pipeline import fleet_child as fc

    calls: list[dict] = []
    prepared: list[int] = []
    alive = {"v": True}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: calls.append(kw))
    monkeypatch.setattr(fc, "prepare_fleet_child", lambda pid: prepared.append(pid) or alive["v"])
    base = ["rfobserver", "fleet", "--state-dir", str(tmp_path), "--no-mdns"]

    monkeypatch.setattr(sys, "argv", base)
    cli.main()
    assert prepared == [] and len(calls) == 1  # no --parent-pid: run as a standalone fleet

    monkeypatch.setattr(sys, "argv", [*base, "--parent-pid", "123"])
    cli.main()
    assert prepared == [123] and len(calls) == 2

    alive["v"] = False
    with pytest.raises(SystemExit) as exc:
        cli.main()
    assert exc.value.code == 0 and len(calls) == 2  # parent gone: never serves


def test_refused_shape():
    st = FleetChild.refused("ports clash")
    assert set(st) == {
        "state",
        "pid",
        "restarts_total",
        "last_exit_code",
        "since_utc",
        "detail",
    }
    assert st["state"] == "refused" and st["detail"] == "ports clash"
    assert st["pid"] is None


def test_status_before_run_is_stopped():
    st = FleetChild(_py("pass")).status()
    assert set(st) == set(FleetChild.refused("x"))
    assert st["state"] == "stopped" and st["pid"] is None and st["restarts_total"] == 0


def _settings(**kw):
    base = {"HOSTNAME": "nano", "FLEET_PORT": 80, "FLEET_STATE_DIR": "fleet"}
    base.update(kw)
    return AppSettings(_env_file=None, **base)


def test_fleet_argv():
    head = [sys.executable, "-m", "rfobserver", "fleet"]

    # Wildcard host: the self address is loopback.
    s = _settings(WEB_HOST="0.0.0.0", FLEET_MDNS=True)
    assert fleet_argv(s, 8080) == head + [
        "--host", "0.0.0.0", "--port", "80", "--state-dir", "fleet", "--no-access-log",
        "--parent-pid", str(os.getpid()), "--self", "127.0.0.1:8080", "--self-id", "nano",
    ]  # fmt: skip
    assert fleet_argv(_settings(WEB_HOST="::"), 8080)[-3] == "127.0.0.1:8080"

    # Specific host: used as is; IPv6 is bracketed for the address parser.
    assert "192.168.1.5:9000" in fleet_argv(_settings(WEB_HOST="192.168.1.5"), 9000)
    v6 = fleet_argv(_settings(WEB_HOST="fe80::1"), 9000)
    assert v6[v6.index("--self") + 1] == "[fe80::1]:9000"
    assert v6[v6.index("--host") + 1] == "fe80::1"

    # No mDNS.
    assert "--no-mdns" in fleet_argv(_settings(FLEET_MDNS=False), 8080)
    assert "--no-mdns" not in fleet_argv(_settings(FLEET_MDNS=True), 8080)

    # Headless sensor: no --self pair.
    headless = fleet_argv(_settings(FLEET_MDNS=False), 0)
    assert "--self" not in headless and "--self-id" not in headless
    assert headless == head + [
        "--host", "0.0.0.0", "--port", "80", "--state-dir", "fleet", "--no-access-log",
        "--parent-pid", str(os.getpid()), "--no-mdns",
    ]  # fmt: skip


async def test_stop_during_spawn_still_stops_the_child(monkeypatch):
    child = FleetChild(_py("import time; time.sleep(60)"))
    real_exec = asyncio.create_subprocess_exec
    spawned: list[int] = []

    async def exec_then_stop(*args, **kwargs):
        proc = await real_exec(*args, **kwargs)
        spawned.append(proc.pid)
        child._stopping = True  # stop() arrived before run() saw the process
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", exec_then_stop)
    task = asyncio.create_task(child.run())
    try:
        await asyncio.wait_for(task, 10)
        with pytest.raises(ProcessLookupError):
            os.kill(spawned[0], 0)
        assert child.status()["state"] == "stopped"
    finally:
        await child.stop(timeout_sec=0.5)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


def test_fleet_cli_no_access_log(monkeypatch, tmp_path):
    import uvicorn

    from rfobserver import cli

    calls: list[dict] = []
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: calls.append(kw))
    for extra, want in (([], True), (["--no-access-log"], False)):
        argv = ["rfobserver", "fleet", "--state-dir", str(tmp_path), "--no-mdns", *extra]
        monkeypatch.setattr(sys, "argv", argv)
        cli.main()
        assert calls[-1]["access_log"] is want
        # An orphaned fleet must not hold the port on a long-lived connection.
        assert calls[-1]["timeout_graceful_shutdown"] == 5


async def test_long_output_line_keeps_the_child_drained(caplog):
    # One 100,000-byte line (over asyncio's 64 KiB default), one over the
    # supervisor's own limit, then many short lines: all must be drained.
    caplog.set_level(logging.INFO, logger=_LOGGER)
    code = (
        "import sys, time\n"
        "w = sys.stdout.write\n"
        "w('a' * 100_000 + '\\n')\n"
        "w('b' * (2 << 20) + '\\n')\n"
        "for i in range(3000): w('line %d\\n' % i)\n"
        "w('after\\n'); sys.stdout.flush()\n"
        "time.sleep(30)\n"
    )
    child = FleetChild(_py(code))
    async with _running(child):
        await _until(lambda: _logged(caplog, "after"))
        assert _logged(caplog, "a" * 100_000)
        assert _logged(caplog, "truncated")
        assert child.status()["state"] == "running"


async def test_unexpected_supervisor_error_backs_off(monkeypatch):
    sleep = _FakeSleep(block_after=2)
    child = FleetChild(_py("pass"), sleep=sleep)

    async def broken() -> tuple[int | None, float]:
        raise RuntimeError("watch broke")

    monkeypatch.setattr(child, "_run_once", broken)
    async with _running(child) as task:
        await asyncio.wait_for(sleep.reached.wait(), 10)
        assert not task.done()
        st = child.status()
        assert st["state"] == "restarting"
        assert "watch broke" in st["detail"]
        assert sleep.sleeps == [2, 4]


async def test_run_after_stop_does_not_start():
    child = FleetChild(_py("import time; time.sleep(30)"))
    await child.stop()
    await asyncio.wait_for(child.run(), 5)
    assert child.status()["state"] == "stopped"
    assert child.status()["pid"] is None


@pytest.mark.parametrize(
    ("line", "is_error"),
    [
        ("ERROR:    [Errno 98] error while attempting to bind: address already in use", True),
        ("2026-12-16 11:34:56,411 rfobserver.fleet.app ERROR could not open state", True),
        ("Traceback (most recent call last):", True),
        ("OSError: [Errno 98] Address already in use", True),
        ("INFO:     Application shutdown complete.", False),
        ("2026-12-16 11:34:56,492 httpx WARNING poll error for sensor-2", False),
    ],
)
def test_error_line_detection(line, is_error):
    from rfobserver.pipeline.fleet_child import _looks_like_error

    assert _looks_like_error(line) is is_error
