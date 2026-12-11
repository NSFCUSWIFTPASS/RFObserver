"""SDR temperature: the sampler, its lifecycle in the supervisor, and where it is served.

The reading must never outlive the receiver it came from (the supervisor stops
the sampler before closing the SDR), and a stale or missing reading is reported
as absent rather than repeated.
"""

from __future__ import annotations

import asyncio
import math
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from rfobserver.capture import temperature
from rfobserver.capture.temperature import SdrTemperature, SdrTemperatureSampler
from rfobserver.config import AppSettings
from rfobserver.metrics.prometheus import render_sdr_temperature
from rfobserver.pipeline.supervisor import PipelineSupervisor
from rfobserver.web.app import create_app


class TempReceiver:
    """Receiver stub whose temperature read fails loudly once it is closed."""

    def __init__(self, celsius: Any = 41.5, serial: str = "323E282") -> None:
        self.celsius = celsius
        self._serial = serial
        self.closed = False
        self.reads = 0

    @property
    def serial(self) -> str:
        return self._serial

    def initialize(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True

    async def get_temperature(self) -> float | None:
        assert not self.closed, "temperature read after the receiver was closed"
        self.reads += 1
        if isinstance(self.celsius, Exception):
            raise self.celsius
        return self.celsius


class IdleProcessor:
    def __init__(self) -> None:
        self._stop = asyncio.Event()

    async def run(self) -> None:
        await self._stop.wait()

    def stop(self) -> None:
        self._stop.set()


def _reading(celsius: float = 30.5) -> SdrTemperature:
    return SdrTemperature(
        celsius=celsius,
        sampled_at_unix=1_797_013_374.3,
        sampled_at_monotonic=0.0,
        read_sec=0.0044,
        sdr_serial="323E282",
    )


@pytest.mark.asyncio
async def test_sampler_keeps_a_good_reading() -> None:
    sampler = SdrTemperatureSampler(TempReceiver(41.5), interval_sec=15)
    await sampler.read_once()
    reading = sampler.latest()
    assert reading is not None
    assert reading.celsius == 41.5
    assert reading.sdr_serial == "323E282"
    assert reading.read_sec >= 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "receiver",
    [
        TempReceiver(None),
        TempReceiver(math.nan),
        TempReceiver(41.5, serial=""),
        TempReceiver(RuntimeError("sensor gone")),
    ],
    ids=["none", "nan", "no-serial", "raises"],
)
async def test_sampler_drops_unusable_readings(receiver: TempReceiver) -> None:
    sampler = SdrTemperatureSampler(TempReceiver(41.5), interval_sec=15)
    await sampler.read_once()
    sampler._receiver = receiver  # the next read fails: the old value must go
    await sampler.read_once()
    assert sampler.latest() is None


@pytest.mark.asyncio
async def test_reading_older_than_two_intervals_is_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [1000.0]
    monkeypatch.setattr(temperature.time, "monotonic", lambda: now[0])
    sampler = SdrTemperatureSampler(TempReceiver(), interval_sec=15)
    await sampler.read_once()
    now[0] += 30.0
    assert sampler.latest() is not None
    now[0] += 0.1
    assert sampler.latest() is None


def _supervisor(receiver: TempReceiver, interval_sec: float) -> PipelineSupervisor:
    return PipelineSupervisor(
        build_receiver=lambda: receiver,
        build_processor=lambda r, **kwargs: IdleProcessor(),
        sdr_temperature_interval_sec=interval_sec,
    )


@pytest.mark.asyncio
async def test_supervisor_reads_while_active_and_stops_before_close() -> None:
    receiver = TempReceiver(39.0)
    sup = _supervisor(receiver, interval_sec=15)
    assert sup.sdr_temperature is None
    await sup.set_active(True)
    await asyncio.sleep(0.01)  # let the sampler's first read run
    reading = sup.sdr_temperature
    assert reading is not None and reading.celsius == 39.0
    await sup.set_active(False)  # TempReceiver asserts no read after close
    assert receiver.closed
    assert sup.sdr_temperature is None


@pytest.mark.asyncio
async def test_supervisor_interval_zero_never_reads() -> None:
    receiver = TempReceiver()
    sup = _supervisor(receiver, interval_sec=0)
    await sup.set_active(True)
    await asyncio.sleep(0.01)
    assert receiver.reads == 0
    assert sup.sdr_temperature is None
    await sup.set_active(False)


@pytest.mark.asyncio
async def test_supervisor_does_not_read_in_replay() -> None:
    live = TempReceiver()
    replay = TempReceiver()
    sup = _supervisor(live, interval_sec=15)
    await sup.start_replay(replay)
    await asyncio.sleep(0.01)
    assert replay.reads == 0
    assert sup.sdr_temperature is None
    await sup.stop_replay()


def test_render_with_a_reading() -> None:
    text = render_sdr_temperature(_reading(30.5)).decode()
    assert "rfobs_sdr_temperature_available 1.0" in text
    assert 'rfobs_sdr_temperature_celsius{sdr_serial="323E282"} 30.5' in text
    assert 'rfobs_sdr_temperature_sampled_at_seconds{sdr_serial="323E282"}' in text


def test_render_without_a_reading() -> None:
    text = render_sdr_temperature(None).decode()
    assert "rfobs_sdr_temperature_available 0.0" in text
    assert "rfobs_sdr_temperature_celsius" not in text


def test_metrics_route_without_a_pipeline() -> None:
    client = TestClient(create_app(AppSettings(_env_file=None)))
    r = client.get("/api/metrics/sdr")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/plain")
    assert "rfobs_sdr_temperature_available 0.0" in r.text


def test_health_and_metrics_with_a_reading() -> None:
    app = create_app(AppSettings(_env_file=None))
    app.state.supervisor = SimpleNamespace(
        active=True,
        gave_up=False,
        consecutive_crashes=0,
        processor=None,
        sdr_temperature=_reading(30.5),
    )
    client = TestClient(app)
    block = client.get("/api/health").json()["sdr_temperature"]
    assert block == {
        "celsius": 30.5,
        "sampled_at_utc": "2026-12-11T18:22:54.300000+00:00",
        "read_sec": 0.0044,
        "sdr_serial": "323E282",
    }
    assert 'sdr_serial="323E282"} 30.5' in client.get("/api/metrics/sdr").text
