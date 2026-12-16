"""The fleet master wiring: health, restart, the port rule in run() and the nav link."""

from __future__ import annotations

import asyncio
import os
import signal
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from rfobserver.config import AppSettings
from rfobserver.pipeline import app as app_mod
from rfobserver.pipeline.fleet_child import FleetChild
from rfobserver.web.app import create_app, enable_fleet

if TYPE_CHECKING:
    from pathlib import Path

_FLEET_KEYS = (
    "enabled",
    "port",
    "state",
    "pid",
    "restarts_total",
    "last_exit_code",
    "since_utc",
    "detail",
)


@pytest.fixture
def settings() -> AppSettings:
    return AppSettings(_env_file=None)


def _running_status() -> dict[str, Any]:
    return {
        "state": "running",
        "pid": 4242,
        "restarts_total": 0,
        "last_exit_code": None,
        "since_utc": "2026-12-16T00:00:00+00:00",
        "detail": None,
    }


# -- health ------------------------------------------------------------------


def test_health_fleet_off(settings: AppSettings) -> None:
    data = TestClient(create_app(settings)).get("/api/health").json()
    assert data["fleet"] == {"enabled": False, **{k: None for k in _FLEET_KEYS[1:]}}
    assert data["status"] == "ok"


def test_health_fleet_running(settings: AppSettings) -> None:
    app = create_app(settings)
    enable_fleet(app, port=80, status=_running_status, link=True)
    data = TestClient(app).get("/api/health").json()
    assert data["fleet"] == {"enabled": True, "port": 80, **_running_status()}
    assert tuple(data["fleet"]) == _FLEET_KEYS
    assert data["status"] == "ok"


def test_health_fleet_down_is_not_degraded(settings: AppSettings) -> None:
    app = create_app(settings)
    status = {**_running_status(), "state": "restarting", "pid": None, "detail": "in use"}
    enable_fleet(app, port=80, status=lambda: status, link=True)
    data = TestClient(app).get("/api/health").json()
    assert data["fleet"]["state"] == "restarting"
    assert data["status"] == "ok"


# -- restart -----------------------------------------------------------------


@pytest.fixture(autouse=True)
def _service_cgroup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Restart tests run as if in a systemd service's cgroup unless they say otherwise."""
    from rfobserver.web.routes import api

    cgroup = tmp_path / "cgroup"
    cgroup.write_text("0::/system.slice/rfobserver.service\n")
    monkeypatch.setattr(api, "_PROC_CGROUP", cgroup)
    return cgroup


def _restart_app(
    settings: AppSettings, *, replay: Any = None, recording: str = "idle"
) -> tuple[TestClient, MagicMock]:
    app = create_app(settings)
    app.state.supervisor = MagicMock(
        active=True, gave_up=False, consecutive_crashes=0, processor=None
    )
    app.state.supervisor.replay_status.return_value = replay
    proc = MagicMock()
    proc.recording_status.return_value = {"state": recording}
    app.state.processor = proc
    request_restart = MagicMock()
    app.state.request_restart = request_restart
    return TestClient(app, base_url="http://sensor-a.local:8080"), request_restart


def test_restart_refused_outside_systemd(
    settings: AppSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("INVOCATION_ID", raising=False)
    client, request_restart = _restart_app(settings)
    resp = client.post("/api/restart")
    assert resp.status_code == 409
    assert "systemd" in resp.json()["detail"]
    request_restart.assert_not_called()


def test_restart_refused_outside_a_service_cgroup(
    settings: AppSettings, monkeypatch: pytest.MonkeyPatch, _service_cgroup: Path
) -> None:
    # INVOCATION_ID leaks into anything started from a unit; a shell or a
    # transient scope is not a service systemd would restart.
    monkeypatch.setenv("INVOCATION_ID", "abc")
    for line in ("0::/user.slice/user-1000.slice/session-3.scope", ""):
        _service_cgroup.write_text(line + "\n")
        client, request_restart = _restart_app(settings)
        resp = client.post("/api/restart")
        assert resp.status_code == 409
        assert resp.json()["detail"] == "not running under systemd; restart it by hand"
        request_restart.assert_not_called()


def test_restart_ok_in_a_service_cgroup_v1(
    settings: AppSettings, monkeypatch: pytest.MonkeyPatch, _service_cgroup: Path
) -> None:
    monkeypatch.setenv("INVOCATION_ID", "abc")
    _service_cgroup.write_text(
        "12:pids:/system.slice/rfobserver.service\n1:name=systemd:/system.slice/rfobserver.service\n"
    )
    client, request_restart = _restart_app(settings)
    assert client.post("/api/restart").status_code == 202
    request_restart.assert_called_once_with()


def test_restart_without_proc_trusts_invocation_id(
    settings: AppSettings, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from rfobserver.web.routes import api

    monkeypatch.setenv("INVOCATION_ID", "abc")
    monkeypatch.setattr(api, "_PROC_CGROUP", tmp_path / "no-proc" / "cgroup")
    client, request_restart = _restart_app(settings)
    assert client.post("/api/restart").status_code == 202


def test_restart_allowed_while_armed(
    settings: AppSettings, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An armed trigger is saved to .env (TRIGGER_CONTINUOUS) and re-armed at
    start, so a restart loses nothing; refusing would block every armed sensor."""
    from rfobserver.web.routes import api

    monkeypatch.setenv("INVOCATION_ID", "abc")
    monkeypatch.setattr(api, "_PROC_CGROUP", tmp_path / "no-proc" / "cgroup")
    client, request_restart = _restart_app(settings, recording="armed")
    assert client.post("/api/restart").status_code == 202
    request_restart.assert_called_once()


def test_restart_refused_while_recording(
    settings: AppSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("INVOCATION_ID", "abc")
    client, request_restart = _restart_app(settings, recording="recording")
    resp = client.post("/api/restart")
    assert resp.status_code == 409
    assert "recording" in resp.json()["detail"]
    request_restart.assert_not_called()


def test_restart_refused_while_replaying(
    settings: AppSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("INVOCATION_ID", "abc")
    client, request_restart = _restart_app(settings, replay={"source": "x.sigmf"})
    resp = client.post("/api/restart")
    assert resp.status_code == 409
    assert "replay" in resp.json()["detail"]
    request_restart.assert_not_called()


def test_restart_ok(settings: AppSettings, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INVOCATION_ID", "abc")
    # The fleet was just switched on with the sensor still on 80: the restart
    # moves the sensor page to 8080 and starts the fleet on 80.
    settings.FLEET_ENABLED = True
    settings.FLEET_PORT = 80
    settings.WEB_PORT = 80
    client, request_restart = _restart_app(settings)
    resp = client.post("/api/restart")
    assert resp.status_code == 202
    assert resp.json() == {
        "restarting": True,
        "fleet_url": "http://sensor-a.local/",
        "sensor_url": "http://sensor-a.local:8080/",
    }
    request_restart.assert_called_once_with()


def test_restart_ok_fleet_off(settings: AppSettings, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INVOCATION_ID", "abc")
    settings.WEB_PORT = 9000
    client, request_restart = _restart_app(settings)
    resp = client.post("/api/restart")
    assert resp.status_code == 202
    assert resp.json()["fleet_url"] is None
    assert resp.json()["sensor_url"] == "http://sensor-a.local:9000/"
    request_restart.assert_called_once_with()


def test_restart_refused_without_a_pipeline(
    settings: AppSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("INVOCATION_ID", "abc")
    resp = TestClient(create_app(settings)).post("/api/restart")
    assert resp.status_code == 409


# -- port rule and nav -------------------------------------------------------


def test_run_moves_sensor_port_and_persists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("RFOBS_WEB_PORT", "RFOBS_FLEET_ENABLED", "RFOBS_FLEET_PORT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text("RFOBS_WEB_PORT=80\nRFOBS_FLEET_ENABLED=true\n")
    s = AppSettings()
    assert (s.WEB_PORT, s.FLEET_PORT, s.FLEET_ENABLED) == (80, 80, True)

    assert app_mod._apply_fleet_ports(s) is None

    assert s.WEB_PORT == 8080
    assert "RFOBS_WEB_PORT=80\n" not in (tmp_path / ".env").read_text()
    assert AppSettings().WEB_PORT == 8080, "the moved port survives a restart"


def test_apply_fleet_ports_refusal_keeps_the_port(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    s = AppSettings(_env_file=None)
    s.FLEET_ENABLED = True
    s.FLEET_PORT = 8080
    s.WEB_PORT = 8080
    reason = app_mod._apply_fleet_ports(s)
    assert reason and "8080" in reason
    assert s.WEB_PORT == 8080
    assert not (tmp_path / ".env").exists()


def test_apply_fleet_ports_fleet_off_does_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    s = AppSettings(_env_file=None)
    s.WEB_PORT = 80
    assert app_mod._apply_fleet_ports(s) is None
    assert s.WEB_PORT == 80
    assert not (tmp_path / ".env").exists()


def test_nav_has_fleet_link_only_on_master(settings: AppSettings) -> None:
    off = TestClient(create_app(settings)).get("/").text
    assert "nav-fleet" not in off and "data-fleet-port" not in off

    app = create_app(settings)
    enable_fleet(app, port=80, status=_running_status, link=True)
    on = TestClient(app).get("/").text
    assert 'id="nav-fleet"' in on
    assert 'data-fleet-port="80"' in on
    assert "location.hostname" in on


def test_nav_has_no_fleet_link_when_refused(settings: AppSettings) -> None:
    app = create_app(settings)
    enable_fleet(app, port=8080, status=lambda: {"state": "refused"}, link=False)
    assert "data-fleet-port" not in TestClient(app).get("/").text


# -- run(): the child as a worker, restart exit code -------------------------


class _FakeChild:
    instances: list[_FakeChild] = []
    raise_in_run = False

    def __init__(self, argv: list[str], **_: Any) -> None:
        self.argv = argv
        self.stopped = False
        self.stopped_before_web_exit = False
        _FakeChild.instances.append(self)

    def status(self) -> dict[str, Any]:
        return _running_status()

    async def run(self) -> None:
        if _FakeChild.raise_in_run:
            raise RuntimeError("fleet supervisor blew up")
        await asyncio.Event().wait()

    async def stop(self, timeout_sec: float = 5.0) -> None:
        self.stopped = True

    refused = staticmethod(FleetChild.refused)


@pytest.fixture
def run_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, Any]:
    env: dict[str, Any] = {"kwargs": None, "web_exited": False}
    _FakeChild.instances = []
    _FakeChild.raise_in_run = False

    class FakeDB:
        def __init__(self, *_: Any, **__: Any) -> None:
            pass

        async def connect(self) -> None:
            pass

        async def close(self) -> None:
            pass

    async def fake_web_server(*args: Any, **kwargs: Any) -> None:
        env["kwargs"] = kwargs
        stop = args[-1]
        await stop.wait()
        env["web_exited"] = True

    async def heartbeat(*_: Any, **__: Any) -> None:
        try:
            await asyncio.Event().wait()
        finally:  # cancelled by _stop_workers
            env["child_stopped_at_worker_cancel"] = all(c.stopped for c in _FakeChild.instances)

    async def fake_set_active(self: Any, active: bool) -> None:
        pass

    monkeypatch.setattr("rfobserver.storage.database.SensorDatabase", FakeDB)
    monkeypatch.setattr("rfobserver.pipeline.fleet_child.FleetChild", _FakeChild)
    monkeypatch.setattr(app_mod, "_run_web_server", fake_web_server)
    monkeypatch.setattr(app_mod, "_heartbeat_loop", heartbeat)
    monkeypatch.setattr(
        "rfobserver.pipeline.supervisor.PipelineSupervisor.set_active", fake_set_active
    )
    monkeypatch.chdir(tmp_path)
    return env


def _run_settings(tmp_path: Path) -> AppSettings:
    s = AppSettings(_env_file=None)
    s.WEB_PORT = 80
    s.FLEET_ENABLED = True
    s.MDNS_ENABLED = False
    s.DB_PATH = str(tmp_path / "db.sqlite")
    s.STORAGE_PATH = str(tmp_path / "storage")
    s.DB_RETENTION_DAYS = 0
    s.SENSOR_ACTIVE = False
    s.WATCHDOG_ENABLED = False
    s.ZMS_ENABLED = False
    return s


async def _wait_for(cond: Any) -> None:
    for _ in range(200):
        if cond():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition never became true")


async def test_run_restart_returns_exit_code_and_stops_child_first(
    run_env: dict[str, Any], tmp_path: Path
) -> None:
    settings = _run_settings(tmp_path)
    task = asyncio.create_task(app_mod.run(settings))
    await _wait_for(lambda: run_env["kwargs"] is not None and _FakeChild.instances)

    assert settings.WEB_PORT == 8080
    (child,) = _FakeChild.instances
    assert "--self" in child.argv and child.argv[child.argv.index("--self") + 1].endswith(":8080")
    assert run_env["kwargs"]["fleet_status"]() == _running_status()
    assert run_env["kwargs"]["fleet_port"] == 80

    run_env["kwargs"]["request_restart"]()
    code = await asyncio.wait_for(task, timeout=10)

    assert code == app_mod.RESTART_EXIT_CODE == 75
    assert child.stopped
    assert run_env["child_stopped_at_worker_cancel"], "the child stops before the workers"


async def test_run_fleet_worker_error_never_ends_run(
    run_env: dict[str, Any], tmp_path: Path
) -> None:
    _FakeChild.raise_in_run = True
    task = asyncio.create_task(app_mod.run(_run_settings(tmp_path)))
    await _wait_for(lambda: run_env["kwargs"] is not None and _FakeChild.instances)
    for _ in range(20):
        await asyncio.sleep(0.01)
    assert not task.done(), "a fleet failure must not end run()"
    run_env["kwargs"]["request_restart"]()
    assert await asyncio.wait_for(task, timeout=10) == app_mod.RESTART_EXIT_CODE


async def test_run_refused_fleet_starts_no_child(run_env: dict[str, Any], tmp_path: Path) -> None:
    settings = _run_settings(tmp_path)
    settings.WEB_PORT = 9000
    settings.FLEET_PORT = 9000
    task = asyncio.create_task(app_mod.run(settings))
    await _wait_for(lambda: run_env["kwargs"] is not None)
    assert _FakeChild.instances == []
    st = run_env["kwargs"]["fleet_status"]()
    assert st["state"] == "refused" and "9000" in st["detail"]
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_run_fleet_off_returns_zero(run_env: dict[str, Any], tmp_path: Path) -> None:
    settings = _run_settings(tmp_path)
    settings.FLEET_ENABLED = False
    settings.WEB_PORT = 8888
    task = asyncio.create_task(app_mod.run(settings))
    await _wait_for(lambda: run_env["kwargs"] is not None)
    assert run_env["kwargs"]["fleet_status"] is None
    assert _FakeChild.instances == []
    os.kill(os.getpid(), signal.SIGTERM)
    assert await asyncio.wait_for(task, timeout=10) == 0
