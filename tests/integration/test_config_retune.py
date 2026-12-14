"""Integration: a frequency-only /config/apply retunes the running stream."""
# ruff: noqa: F811

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING
from unittest.mock import patch

import pytest

from rfobserver.capture.mock_receiver import MockReceiver
from tests.integration.test_config_live import _wait_for_chunks, live_app, settings  # noqa: F401

if TYPE_CHECKING:
    from httpx import AsyncClient

    from rfobserver.config import AppSettings
    from rfobserver.pipeline.streaming import StreamingProcessor

    LiveApp = tuple[AsyncClient, StreamingProcessor, AppSettings]


@pytest.mark.asyncio
async def test_frequency_apply_retunes_fast(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    with patch.object(MockReceiver, "initialize") as init:
        r = await client.post(
            "/config/apply", json={"frequency_start": 941000000, "frequency_end": 941000000}
        )
        assert r.status_code == 200, r.text
        assert r.json()["retune"]["applied"] == "radio"
        init.assert_not_called()
    assert "RFOBS_FREQUENCY_START=941000000" in Path(".env").read_text()
    ident = (await client.get("/api/identity")).json()
    assert ident["center_freq_hz"] == 941e6


@pytest.mark.asyncio
async def test_frequency_plus_gain_reconfigures(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    before = processor.tuning_status()["full_reconfigures_total"]
    r = await client.post(
        "/config/apply",
        json={"frequency_start": 941000000, "frequency_end": 941000000, "gain": 40},
    )
    assert r.status_code == 200, r.text
    assert "retune" not in r.json()
    await _wait_for_chunks(processor, 2, timeout=10.0)
    assert processor.tuning_status()["full_reconfigures_total"] == before + 1


@pytest.mark.asyncio
async def test_start_only_body_is_fast_path(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    object.__setattr__(cfg, "FREQUENCY_END", 930_000_000)
    object.__setattr__(cfg, "FREQUENCY_STEP", 0)
    r = await client.post("/config/apply", json={"frequency_start": 941000000})
    assert r.status_code == 200, r.text
    assert r.json()["retune"]["applied"] == "radio"


@pytest.mark.asyncio
async def test_out_of_range_rejected_before_mutation(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    gain = cfg.GAIN
    with patch.object(MockReceiver, "rx_freq_range", return_value=(70e6, 6e9)):
        r = await client.post("/config/apply", json={"gain": 40, "frequency_start": 7000000000})
    assert r.status_code == 400
    assert r.json()["detail"] == (
        "frequency_start 7000000000 Hz is outside this receiver's range (70e6-6e9 Hz)"
    )
    assert gain == cfg.GAIN
    assert cfg.FREQUENCY_START == 915_000_000


@pytest.mark.asyncio
async def test_failed_retune_reverts_and_is_not_persisted(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    real = MockReceiver.start_streaming

    def flaky(self: MockReceiver, center_freq_hz: int) -> None:
        if center_freq_hz == 2_450_000_000:
            raise RuntimeError("tune failed")
        real(self, center_freq_hz)

    with patch.object(MockReceiver, "start_streaming", flaky):
        r = await client.post(
            "/config/apply", json={"frequency_start": 2450000000, "frequency_end": 2450000000}
        )
    assert r.status_code == 502, r.text
    assert cfg.FREQUENCY_START == 915_000_000
    assert cfg.FREQUENCY_END == 915_000_000
    assert not Path(".env").exists() or "2450000000" not in Path(".env").read_text()


@pytest.mark.asyncio
async def test_retune_timeout_504(live_app: LiveApp) -> None:
    client, processor, cfg = live_app

    async def slow(freq_hz: int, timeout_sec: float = 5.0) -> None:
        raise TimeoutError

    with patch.object(processor, "retune", slow):
        r = await client.post(
            "/config/apply", json={"frequency_start": 941000000, "frequency_end": 941000000}
        )
    assert r.status_code == 504
    assert cfg.FREQUENCY_START == 941_000_000
    assert "RFOBS_FREQUENCY_START=941000000" in Path(".env").read_text()


@pytest.mark.asyncio
async def test_replay_frequency_change_is_not_fast_path(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    client._transport.app.state.supervisor = SimpleNamespace(  # type: ignore[attr-defined]
        replay_status=lambda: {"active": True}, receiver=None, processor=processor
    )
    r = await client.post(
        "/config/apply", json={"frequency_start": 941000000, "frequency_end": 941000000}
    )
    assert r.status_code == 200, r.text
    assert "retune" not in r.json()
    assert not Path(".env").exists()


@pytest.mark.asyncio
async def test_health_has_tuning(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    client._transport.app.state.supervisor = SimpleNamespace(  # type: ignore[attr-defined]
        active=True,
        gave_up=False,
        consecutive_crashes=0,
        processor=processor,
        receiver=None,
        sdr_temperature=None,
        replay_status=lambda: None,
    )
    client._transport.app.state.beacon = None  # type: ignore[attr-defined]
    body = (await client.get("/api/health")).json()
    assert body["tuning"]["center_freq_hz"] == 915e6
    assert set(body["tuning"]) == set(processor.tuning_status())


@pytest.mark.asyncio
async def test_failed_retune_persists_other_edits(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    real = MockReceiver.start_streaming

    def flaky(self: MockReceiver, center_freq_hz: int) -> None:
        if center_freq_hz == 2_450_000_000:
            raise RuntimeError("tune failed")
        real(self, center_freq_hz)

    with patch.object(MockReceiver, "start_streaming", flaky):
        r = await client.post(
            "/config/apply",
            json={
                "zms_monitor_name": "edited-name",
                "latitude": 40.8,
                "frequency_start": 2450000000,
                "frequency_end": 2450000000,
            },
        )
    assert r.status_code == 502, r.text
    assert cfg.FREQUENCY_START == 915_000_000
    env = Path(".env").read_text()
    assert "edited-name" in env
    assert "40.8" in env
    assert "2450000000" not in env
    assert "RFOBS_FREQUENCY_START=915000000" in env
