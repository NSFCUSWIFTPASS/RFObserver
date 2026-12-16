"""Fleet retune: one frequency sent to several sensors' /config/apply."""

from __future__ import annotations

import json
from pathlib import Path as _Path
from typing import TYPE_CHECKING, Any

import httpx
import pytest
from fastapi.testclient import TestClient

from rfobserver.fleet.app import create_fleet_app
from rfobserver.fleet.sensors import SensorHub

if TYPE_CHECKING:
    from pathlib import Path

HOSTS = {"10.0.0.1": "a", "10.0.0.2": "b"}
RETUNE = {
    "applied": "radio",
    "requested_hz": 941000000,
    "center_freq_hz": 941000000,
    "lo_locked": True,
    "lo_lock_ms": 5.0,
    "stall_ms": 6.0,
    "valid_from_utc": "2026-12-14T10:00:00.000Z",
    "stream_position": 1000,
    "error": None,
}
DOC = _Path(__file__).resolve().parents[2] / "docs" / "retune-api.md"


class Sensors:
    def __init__(self) -> None:
        self.down: set[str] = set()
        self.no_block: set[str] = set()
        # host -> (status, raw body) answered to /config/apply instead.
        self.replies: dict[str, tuple[int, bytes]] = {}
        self.posted: list[tuple[str, str, dict[str, Any]]] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        host, path = request.url.host, request.url.path
        if host in self.down:
            raise httpx.ConnectError("refused", request=request)
        if path == "/api/identity":
            return httpx.Response(200, json={"id": HOSTS[host]})
        if path == "/config/apply" and request.method == "POST":
            self.posted.append((HOSTS[host], path, json.loads(request.content)))
            if host in self.replies:
                status, raw = self.replies[host]
                return httpx.Response(status, content=raw)
            out: dict[str, Any] = {"status": "ok", "changed": ["frequency_start"]}
            if host not in self.no_block:
                out["retune"] = RETUNE
            return httpx.Response(200, json=out)
        return httpx.Response(404, json={"detail": "nope"})


@pytest.fixture
def fleet(tmp_path: Path) -> Any:
    sensors = Sensors()
    app = create_fleet_app(tmp_path, mdns=False, transport=httpx.MockTransport(sensors.handler))
    app.state.registry.add("a", "10.0.0.1", 80, source="manual")
    app.state.registry.add("b", "10.0.0.2", 80, source="manual")
    with TestClient(app) as client:
        yield client, sensors


def test_retune_fans_out_and_reports_each(fleet: Any) -> None:
    client, sensors = fleet
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 941000000})
    assert r.status_code == 200, r.text
    body = r.json()
    assert list(body["results"]) == ["a", "b"]
    for res in body["results"].values():
        assert res["ok"] is True and res["status"] == 200
        assert res["retune"]["applied"] == "radio"
        assert res["elapsed_ms"] >= 0
    assert body["warnings"] == []
    assert sorted(n for n, _, _ in sensors.posted) == ["a", "b"]
    want = {"frequency_start": 941000000, "frequency_end": 941000000}
    assert all(b == want for _, _, b in sensors.posted)


def test_retune_partial_failure(fleet: Any) -> None:
    client, sensors = fleet
    sensors.down.add("10.0.0.2")
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 941000000})
    assert r.status_code == 200
    res = r.json()["results"]
    assert res["a"]["ok"] is True
    assert res["b"]["ok"] is False and res["b"]["status"] == 502


def test_retune_unknown_sensor_400(fleet: Any) -> None:
    client, _ = fleet
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "zz"], "frequency_start": 1})
    assert r.status_code == 400 and "zz" in r.json()["detail"]
    for sensors in (None, []):
        body: dict[str, Any] = {"frequency_start": 1}
        if sensors is not None:
            body["sensors"] = sensors
        assert client.post("/fleet/api/retune", json=body).status_code == 400


@pytest.mark.parametrize("bad", ["941000000", True, 1.5, None])
def test_retune_bad_frequency_400(fleet: Any, bad: Any) -> None:
    client, _ = fleet
    r = client.post("/fleet/api/retune", json={"sensors": ["a"], "frequency_start": bad})
    assert r.status_code == 400


def test_retune_frequency_end_is_passed(fleet: Any) -> None:
    client, sensors = fleet
    client.post(
        "/fleet/api/retune",
        json={"sensors": ["a"], "frequency_start": 900000000, "frequency_end": 902000000},
    )
    assert sensors.posted[0][2] == {"frequency_start": 900000000, "frequency_end": 902000000}


def test_retune_uses_long_timeout(fleet: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    client, _ = fleet
    seen: list[Any] = []
    real = SensorHub.send

    async def spy(self: Any, sensor: Any, method: str, path: str, body: Any = None, **kw: Any):
        seen.append(kw.get("timeout"))
        return await real(self, sensor, method, path, body, **kw)

    monkeypatch.setattr(SensorHub, "send", spy)
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 941000000})
    assert r.status_code == 200
    assert seen == [8.0, 8.0]


def test_retune_without_block_warns(fleet: Any) -> None:
    client, sensors = fleet
    sensors.no_block.add("10.0.0.1")
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 941000000})
    assert r.status_code == 200
    assert r.json()["warnings"] == [
        "a: retuned with a full reconfigure (sweeping or other settings changed)"
    ]


def test_retune_api_doc_lists_fields() -> None:
    text = DOC.read_text()
    for word in (
        "/fleet/api/retune",
        "/config/apply",
        "valid_from_utc",
        "lo_locked",
        "stall_ms",
        "applied",
    ):
        assert word in text, word
    assert "—" not in text


def _detail(msg: str) -> bytes:
    return json.dumps({"detail": msg}).encode()


def test_retune_all_rejected_is_400(fleet: Any) -> None:
    client, sensors = fleet
    for host in HOSTS:
        sensors.replies[host] = (400, _detail("frequency_start is outside the range"))
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 1})
    assert r.status_code == 400
    for res in r.json()["results"].values():
        assert res["ok"] is False and res["status"] == 400
        assert res["detail"] == "frequency_start is outside the range"


def test_retune_all_failed_is_502(fleet: Any) -> None:
    client, sensors = fleet
    sensors.replies["10.0.0.1"] = (502, _detail("Retune failed: tune failed"))
    sensors.down.add("10.0.0.2")
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 941000000})
    assert r.status_code == 502
    res = r.json()["results"]
    assert res["a"]["status"] == 502 and res["a"]["detail"] == "Retune failed: tune failed"
    assert res["b"]["status"] == 502 and res["b"]["detail"].startswith("ConnectError")


def test_retune_all_timed_out_is_502(fleet: Any) -> None:
    """Every sensor answering 504 (the tune still in progress) is a fleet 502."""
    client, sensors = fleet
    for host in HOSTS:
        sensors.replies[host] = (504, _detail("Retune did not complete within 5 s"))
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 941000000})
    assert r.status_code == 502
    for res in r.json()["results"].values():
        assert res["status"] == 504
        assert res["detail"] == "Retune did not complete within 5 s"


def test_retune_sensor_error_passes_through(fleet: Any) -> None:
    client, sensors = fleet
    sensors.replies["10.0.0.2"] = (502, _detail("Retune failed: PLL did not lock"))
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 941000000})
    assert r.status_code == 200
    res = r.json()["results"]
    assert res["a"]["ok"] is True
    assert res["b"] == {
        "ok": False,
        "status": 502,
        "detail": "Retune failed: PLL did not lock",
        "retune": None,
        "elapsed_ms": res["b"]["elapsed_ms"],
    }


def test_retune_non_json_body(fleet: Any) -> None:
    """A 200 whose body does not parse is reported ok without a retune block
    and without the full-reconfigure warning (nothing says it reconfigured);
    a non-JSON error body reports the HTTP status."""
    client, sensors = fleet
    sensors.replies["10.0.0.1"] = (200, b"<html>proxy</html>")
    sensors.replies["10.0.0.2"] = (502, b"Bad Gateway")
    r = client.post("/fleet/api/retune", json={"sensors": ["a", "b"], "frequency_start": 941000000})
    assert r.status_code == 200
    body = r.json()
    assert body["results"]["a"]["ok"] is True and body["results"]["a"]["retune"] is None
    assert body["results"]["b"]["detail"] == "HTTP 502"
    assert body["warnings"] == []
