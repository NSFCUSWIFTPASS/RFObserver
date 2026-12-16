"""Integration: a frequency-only /config/apply retunes the running stream."""
# ruff: noqa: F811

from __future__ import annotations

import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest

from rfobserver.capture.mock_receiver import MockReceiver
from rfobserver.config import AppSettings
from rfobserver.web.routes import config as config_routes
from tests.integration.test_config_live import _wait_for_chunks, live_app, settings  # noqa: F401

if TYPE_CHECKING:
    from httpx import AsyncClient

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
async def test_fast_path_persists_after_the_reply(
    live_app: LiveApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, processor, cfg = live_app
    transport = client._transport
    app = transport.app  # type: ignore[attr-defined]
    replied = {"done": False}

    async def watch_reply(scope: Any, receive: Any, send: Any) -> None:
        async def send_and_note(message: Any) -> None:
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body"):
                replied["done"] = True

        await app(scope, receive, send_and_note)

    persisted_after_reply: list[bool] = []
    real_persist = config_routes._persist_settings

    def persist(settings: Any) -> None:
        persisted_after_reply.append(replied["done"])
        real_persist(settings)

    monkeypatch.setattr(transport, "app", watch_reply)
    monkeypatch.setattr(config_routes, "_persist_settings", persist)
    r = await client.post(
        "/config/apply", json={"frequency_start": 941000000, "frequency_end": 941000000}
    )
    assert r.status_code == 200, r.text
    assert r.json()["retune"]["applied"] == "radio"
    # The ASGI transport runs background tasks before returning the response.
    assert persisted_after_reply == [True]
    assert "RFOBS_FREQUENCY_START=941000000" in Path(".env").read_text()


def test_persist_settings_is_serialized(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A persist that read old values cannot overwrite a later one."""
    monkeypatch.chdir(tmp_path)
    cfg = AppSettings(FREQUENCY_START=915_000_000, FREQUENCY_END=915_000_000, _env_file=None)
    real_write = Path.write_text
    writing = threading.Event()
    active = {"now": 0, "max": 0}
    calls = {"n": 0}

    def slow_write(self: Path, data: str, *a: Any, **k: Any) -> int:
        active["now"] += 1
        active["max"] = max(active["max"], active["now"])
        calls["n"] += 1
        if calls["n"] == 1:
            writing.set()
            time.sleep(0.2)
        try:
            return real_write(self, data, *a, **k)
        finally:
            active["now"] -= 1

    monkeypatch.setattr(Path, "write_text", slow_write)
    first = threading.Thread(target=config_routes._persist_settings, args=(cfg,))
    first.start()
    assert writing.wait(5.0)
    object.__setattr__(cfg, "FREQUENCY_START", 941_000_000)
    object.__setattr__(cfg, "FREQUENCY_END", 941_000_000)
    second = threading.Thread(target=config_routes._persist_settings, args=(cfg,))
    second.start()
    first.join(5.0)
    second.join(5.0)

    assert active["max"] == 1, "two persists wrote .env at once"
    env = (tmp_path / ".env").read_text()
    assert "RFOBS_FREQUENCY_START=941000000" in env
    assert "RFOBS_FREQUENCY_END=941000000" in env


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
async def test_fast_path_with_a_fleet_change_says_restart_needed(live_app: LiveApp) -> None:
    client, processor, cfg = live_app
    r = await client.post(
        "/config/apply",
        json={"frequency_start": 941000000, "frequency_end": 941000000, "fleet_enabled": True},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["retune"]["applied"] == "radio"
    assert body["restart_needed"] is True
    assert cfg.FLEET_ENABLED is True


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


def _apply(freq: int) -> dict[str, int]:
    return {"frequency_start": freq, "frequency_end": freq}


async def _until(cond: Any, timeout: float, what: str) -> None:
    import asyncio

    deadline = time.monotonic() + timeout
    while not cond():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_coalesced_failed_retunes_end_at_the_radio_frequency(
    live_app: LiveApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A (915 -> 941 MHz) and B (941 -> 960 MHz) are taken together and fail;
    the old frequency is restored. Settings end at the radio's frequency, not
    at A's old value that B's revert would write."""
    import asyncio

    client, processor, cfg = live_app
    rx = processor._receiver
    real_recv, real_start = rx.recv_chunk, rx.start_streaming
    hold = threading.Event()
    held = threading.Event()

    def recv(buf: Any, *, stop: Any = None) -> int:
        if not hold.is_set():
            held.set()
            hold.wait(5.0)
        return real_recv(buf, stop=stop)

    def flaky(freq: int) -> None:
        if freq != 915_000_000:
            raise RuntimeError("tune failed")
        real_start(freq)

    held.clear()
    monkeypatch.setattr(rx, "recv_chunk", recv)
    monkeypatch.setattr(rx, "start_streaming", flaky)
    await _until(held.is_set, 5.0, "the receiver to hold")
    a = asyncio.create_task(client.post("/config/apply", json=_apply(941_000_000)))
    await _until(lambda: len(processor._tune_waiters) == 1, 5.0, "A's retune")
    b = asyncio.create_task(client.post("/config/apply", json=_apply(960_000_000)))
    await _until(lambda: len(processor._tune_waiters) == 2, 5.0, "B's retune")
    hold.set()
    ra, rb = await asyncio.wait_for(asyncio.gather(a, b), 10.0)

    assert ra.status_code == 502, ra.text
    assert rb.status_code == 502, rb.text
    assert processor._tuned_hz == 915_000_000
    assert processor._tuned_hz == cfg.FREQUENCY_START
    assert processor._tuned_hz == cfg.FREQUENCY_END
    env = Path(".env").read_text() if Path(".env").exists() else ""
    assert "941000000" not in env and "960000000" not in env


@pytest.mark.asyncio
async def test_timeout_then_failure_ends_at_the_old_frequency(
    live_app: LiveApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The route answers 504 and keeps the target; the tune then fails and
    the old frequency is restored: settings and .env follow the radio."""
    client, processor, cfg = live_app
    rx = processor._receiver
    real_stop, real_start = rx.stop_streaming, rx.start_streaming
    real_retune = processor.retune

    def slow_stop() -> None:
        time.sleep(0.4)
        real_stop()

    def flaky(freq: int) -> None:
        if freq == 941_000_000:
            raise RuntimeError("tune failed")
        real_start(freq)

    async def short(freq_hz: int, timeout_sec: float = 5.0) -> Any:
        return await real_retune(freq_hz, timeout_sec=0.1)

    monkeypatch.setattr(rx, "stop_streaming", slow_stop)
    monkeypatch.setattr(rx, "start_streaming", flaky)
    monkeypatch.setattr(processor, "retune", short)
    r = await client.post("/config/apply", json=_apply(941_000_000))
    assert r.status_code == 504, r.text
    assert "RFOBS_FREQUENCY_START=941000000" in Path(".env").read_text()

    await _until(lambda: cfg.FREQUENCY_START == 915_000_000, 5.0, "the revert")
    assert cfg.FREQUENCY_END == 915_000_000
    assert processor._tuned_hz == 915_000_000
    await _until(lambda: "941000000" not in Path(".env").read_text(), 5.0, "the .env revert")


@pytest.mark.asyncio
async def test_error_before_the_tune_answers_502(
    live_app: LiveApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop that raises before the tune answers 502 at once (not a 504
    after 5 s), with the old frequency kept."""
    client, processor, cfg = live_app

    def wedged() -> None:
        raise RuntimeError("usb wedged")

    monkeypatch.setattr(processor._receiver, "stop_streaming", wedged)
    t0 = time.monotonic()
    r = await client.post("/config/apply", json=_apply(941_000_000))

    assert time.monotonic() - t0 < 2.0
    assert r.status_code == 502, r.text
    assert "usb wedged" in r.json()["detail"]
    assert cfg.FREQUENCY_START == 915_000_000
    assert cfg.FREQUENCY_END == 915_000_000
    assert not Path(".env").exists() or "941000000" not in Path(".env").read_text()
