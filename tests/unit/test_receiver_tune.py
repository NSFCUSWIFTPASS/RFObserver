"""Receivers report tune info at LO lock; USRP stop_streaming drains old samples."""

from __future__ import annotations

import sys
from types import SimpleNamespace
from typing import Any

import pytest

from rfobserver.capture import receiver as receiver_mod
from rfobserver.capture.mock_receiver import MockReceiver
from rfobserver.capture.receiver import Receiver, ReceiverConfig
from rfobserver.capture.rtlsdr_receiver import RtlSdrReceiver
from tests.unit.test_rtlsdr_receiver import FakeLib

NONE = "none"


class _Sensor:
    def __init__(self, value: bool) -> None:
        self._value = value

    def to_bool(self) -> bool:
        return self._value


class _TimeSpec:
    def __init__(self, secs: float) -> None:
        self._secs = secs

    def get_real_secs(self) -> float:
        return self._secs


class _Usrp:
    def __init__(self, calls: list[str], lock_on_poll: int | None) -> None:
        self.calls = calls
        self.lock_on_poll = lock_on_poll
        self.polls = 0

    def set_rx_freq(self, req: Any, chan: int) -> None:
        self.calls.append("set_rx_freq")

    def get_rx_sensor(self, name: str, chan: int) -> _Sensor:
        self.polls += 1
        return _Sensor(self.lock_on_poll is not None and self.polls >= self.lock_on_poll)

    def get_rx_freq(self, chan: int) -> float:
        return 915000123.0

    def get_time_now(self) -> _TimeSpec:
        self.calls.append("get_time_now")
        return _TimeSpec(1000.5)


class _Metadata:
    def __init__(self) -> None:
        self.error_code = NONE
        self.end_of_burst = False


class _Streamer:
    def __init__(self, calls: list[str], queued: int = 0, eob: bool = False) -> None:
        self.calls = calls
        self.queued = queued
        # Mark the last two queued packets end_of_burst, as UHD does after
        # stop_cont on the B200mini (a full packet, then a short one).
        self.eob = eob
        self.recv_timeouts: list[float] = []
        self.reads = 0

    def issue_stream_cmd(self, cmd: Any) -> None:
        self.calls.append(cmd.mode)

    def get_max_num_samps(self) -> int:
        return 64

    def recv(self, buf: Any, md: Any, timeout: float) -> int:
        assert len(buf) >= 64
        self.recv_timeouts.append(timeout)
        md.end_of_burst = False
        if self.queued:
            self.queued -= 1
            self.reads += 1
            md.end_of_burst = self.eob and self.queued <= 1
            return 32 if self.eob and self.queued == 0 else 64
        return 0


class _StreamCMD:
    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.stream_now = False


@pytest.fixture
def fake_uhd(monkeypatch: pytest.MonkeyPatch) -> None:
    types = SimpleNamespace(
        RXMetadata=_Metadata,
        RXMetadataErrorCode=SimpleNamespace(none=NONE),
        StreamCMD=_StreamCMD,
        StreamMode=SimpleNamespace(start_cont="start", stop_cont="stop"),
    )
    libpyuhd = SimpleNamespace(types=SimpleNamespace(tune_request=lambda freq: freq))
    monkeypatch.setitem(sys.modules, "uhd", SimpleNamespace(types=types, libpyuhd=libpyuhd))


def _usrp_receiver(
    calls: list[str], lock_on_poll: int | None, queued: int = 0, eob: bool = False
) -> tuple[Receiver, _Streamer]:
    rx = Receiver(ReceiverConfig(gain_db=30, bandwidth_hz=1000, duration_sec=1.0))
    rx.usrp = _Usrp(calls, lock_on_poll)
    streamer = _Streamer(calls, queued, eob)
    rx.rx_streamer = streamer
    return rx, streamer


def test_usrp_start_streaming_records_tune_info(fake_uhd: None) -> None:
    calls: list[str] = []
    rx, _ = _usrp_receiver(calls, lock_on_poll=3)
    rx.start_streaming(915_000_000)
    tune = rx.last_tune
    assert tune is not None
    assert tune.requested_hz == 915_000_000
    assert tune.center_freq_hz == 915000123.0
    assert tune.lo_locked is True
    assert tune.lo_lock_ms is not None and tune.lo_lock_ms >= 0
    assert tune.locked_device_time == 1000.5
    assert tune.locked_host_time > 0
    assert calls.index("get_time_now") < calls.index("start")


def test_usrp_lock_timeout_sets_unlocked(fake_uhd: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(receiver_mod, "_LO_LOCK_MAX_WAIT_SEC", 0.01)
    calls: list[str] = []
    rx, _ = _usrp_receiver(calls, lock_on_poll=None)
    rx.start_streaming(915_000_000)
    assert rx.last_tune is not None and rx.last_tune.lo_locked is False
    assert "start" in calls


def test_usrp_stop_streaming_drains(fake_uhd: None) -> None:
    calls: list[str] = []
    rx, streamer = _usrp_receiver(calls, lock_on_poll=1, queued=3)
    rx.start_streaming(915_000_000)
    rx.stop_streaming()
    assert streamer.reads == 3 and streamer.queued == 0
    # No end_of_burst: the call that returns 0 ends the drain, as before.
    assert len(streamer.recv_timeouts) == 4
    assert set(streamer.recv_timeouts) == {receiver_mod._DRAIN_RECV_TIMEOUT} == {0.1}
    assert calls.index("stop") < len(calls)


def test_usrp_drain_reads_past_end_of_burst_until_quiet(fake_uhd: None) -> None:
    calls: list[str] = []
    rx, streamer = _usrp_receiver(calls, lock_on_poll=1, queued=2, eob=True)
    rx.start_streaming(915_000_000)
    rx.stop_streaming()
    # Full packet (end_of_burst), short packet (end_of_burst), then 0.
    assert streamer.reads == 2 and streamer.queued == 0, "nothing is left queued"
    assert streamer.recv_timeouts == [
        receiver_mod._DRAIN_RECV_TIMEOUT,
        receiver_mod._DRAIN_AFTER_EOB_TIMEOUT,
        receiver_mod._DRAIN_AFTER_EOB_TIMEOUT,
    ]
    assert receiver_mod._DRAIN_AFTER_EOB_TIMEOUT == 0.002


def test_mock_and_rtl_tune_info_nullable() -> None:
    mock = MockReceiver(ReceiverConfig(gain_db=30, bandwidth_hz=1000, duration_sec=1.0))
    assert mock.last_tune is None
    mock.start_streaming(433_920_000)
    assert mock.last_tune is not None
    assert mock.last_tune.lo_locked is None
    assert mock.last_tune.locked_device_time is None
    assert mock.last_tune.center_freq_hz == 433_920_000

    lib = FakeLib()
    lib.freq = 0
    lib.rtlsdr_get_center_freq = lambda dev: lib.freq + 7  # type: ignore[method-assign]
    rtl = RtlSdrReceiver(
        ReceiverConfig(gain_db=30, bandwidth_hz=2_400_000, duration_sec=0.1), ppm=0, lib=lib
    )
    rtl.initialize()
    rtl.start_streaming(101_000_000)
    try:
        assert rtl.last_tune is not None
        assert rtl.last_tune.requested_hz == 101_000_000
        assert rtl.last_tune.lo_locked is None
        assert rtl.last_tune.center_freq_hz == 101_000_007
    finally:
        rtl.stop_streaming()
        rtl.close()


def test_rx_freq_range_defaults() -> None:
    cfg = ReceiverConfig(gain_db=30, bandwidth_hz=2_400_000, duration_sec=0.1)
    assert Receiver(cfg).rx_freq_range() == (70e6, 6e9)
    assert MockReceiver(cfg).rx_freq_range() == (0.0, 1e12)
    assert RtlSdrReceiver(cfg, ppm=0, lib=FakeLib()).rx_freq_range() == (24e6, 1.766e9)


def test_usrp_rx_freq_range_from_device() -> None:
    cfg = ReceiverConfig(gain_db=30, bandwidth_hz=1000, duration_sec=1.0)
    rx = Receiver(cfg)
    rng = SimpleNamespace(start=lambda: 70e6, stop=lambda: 6e9 - 1)
    rx.usrp = SimpleNamespace(get_rx_freq_range=lambda chan: rng)
    assert rx.rx_freq_range() == (70e6, 6e9 - 1)
