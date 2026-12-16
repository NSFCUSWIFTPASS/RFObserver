"""Receiver.recv_chunk measures UHD overflow gaps from packet time_spec ticks.

See docs/debugging/2026-09-14_recording-overflow-accounting.md.
"""

from __future__ import annotations

import sys
from types import SimpleNamespace
from typing import Any

import numpy as np
import pytest

from rfobserver.capture.mock_receiver import MockReceiver
from rfobserver.capture.receiver import Receiver, ReceiverConfig

NONE, OVERFLOW = "none", "overflow"
RATE = 1000.0


class _TimeSpec:
    def __init__(self, tick: int) -> None:
        self._tick = tick

    def to_ticks(self, rate: float) -> int:
        assert rate == RATE, "gap ticks must use the stream rate"
        return self._tick

    def get_real_secs(self) -> float:  # pragma: no cover - must not be used
        raise AssertionError("gap math must use integer ticks, not float seconds")


class _Metadata:
    def __init__(self) -> None:
        self.error_code = NONE
        self.has_time_spec = False
        self.time_spec = _TimeSpec(0)

    def strerror(self) -> str:
        return "fake error"


class _Streamer:
    """Replays (n, error_code, tick) packets; tick None means no time_spec."""

    def __init__(self, packets: list[tuple[int, str, int | None]], spp: int = 100) -> None:
        self._packets = list(packets)
        self._spp = spp
        self.requests: list[int] = []

    def get_max_num_samps(self) -> int:
        return self._spp

    def recv(self, buf: Any, md: _Metadata, timeout: float) -> int:
        self.requests.append(len(buf))
        n, err, tick = self._packets.pop(0)
        n = min(n, len(buf))
        md.error_code = err
        md.has_time_spec = tick is not None
        md.time_spec = _TimeSpec(tick if tick is not None else 0)
        return n


class _StreamCMD:
    def __init__(self, mode: str) -> None:
        self.mode = mode
        self.stream_now = False


@pytest.fixture
def fake_uhd(monkeypatch: pytest.MonkeyPatch) -> None:
    types = SimpleNamespace(
        RXMetadata=_Metadata,
        RXMetadataErrorCode=SimpleNamespace(none=NONE, overflow=OVERFLOW),
        StreamCMD=_StreamCMD,
        StreamMode=SimpleNamespace(start_cont="start", stop_cont="stop"),
    )
    libpyuhd = SimpleNamespace(types=SimpleNamespace(tune_request=lambda freq: freq))
    monkeypatch.setitem(sys.modules, "uhd", SimpleNamespace(types=types, libpyuhd=libpyuhd))


def _receiver(
    packets: list[tuple[int, str, int | None]], rate: float = RATE, spp: int = 100
) -> Receiver:
    rx = Receiver(ReceiverConfig(gain_db=30, bandwidth_hz=int(rate), duration_sec=1.0))
    rx.rx_streamer = _Streamer(packets, spp)
    return rx


def test_each_recv_asks_for_one_2ms_slice_of_whole_packets(fake_uhd: None) -> None:
    # 26 Msps: 2 ms is 52000 samples, rounded down to 25 packets of 2040.
    rx = _receiver([(10**9, NONE, None)] * 3, rate=26e6, spp=2040)
    assert rx.recv_chunk(np.zeros(120_000, dtype=np.int32)) == 120_000
    assert rx.rx_streamer.requests == [51_000, 51_000, 18_000]


def test_a_slice_is_at_least_one_packet(fake_uhd: None) -> None:
    # 1000 samples/s: 2 ms is 2 samples, under one 100-sample packet.
    rx = _receiver([(100, NONE, 5000), (100, NONE, 5100)])
    assert rx.recv_chunk(np.zeros(200, dtype=np.int32)) == 200
    assert rx.rx_streamer.requests == [100, 100]


def test_stop_returns_the_samples_read_so_far(fake_uhd: None) -> None:
    rx = _receiver([(10**9, NONE, None)] * 3, rate=26e6, spp=2040)
    asked: list[int] = []

    def stop() -> bool:
        asked.append(len(rx.rx_streamer.requests))
        return True

    assert rx.recv_chunk(np.zeros(120_000, dtype=np.int32), stop=stop) == 51_000
    assert rx.rx_streamer.requests == [51_000]
    assert asked == [1], "stop is asked between recv calls, not before the first"


def test_stop_not_asked_once_the_buffer_is_full(fake_uhd: None) -> None:
    rx = _receiver([(100, NONE, 0)])
    assert rx.recv_chunk(np.zeros(100, dtype=np.int32), stop=lambda: True) == 100


def test_gap_in_the_second_slice_is_at_its_offset(fake_uhd: None) -> None:
    rx = _receiver([(100, NONE, 5000), (100, NONE, 5100), (100, NONE, 5240)])
    assert rx.recv_chunk(np.zeros(300, dtype=np.int32)) == 300
    assert rx.rx_streamer.requests == [100, 100, 100]
    assert rx.last_gaps == [(200, 40)]
    assert (rx.overflow_events, rx.overflow_lost_samples) == (1, 40)


def test_contiguous_packets_report_no_gap(fake_uhd: None) -> None:
    rx = _receiver([(100, NONE, 5000), (100, NONE, 5100)])
    assert rx.recv_chunk(np.zeros(200, dtype=np.int32)) == 200
    assert rx.last_gaps == []
    assert (rx.overflow_events, rx.overflow_lost_samples) == (0, 0)


def test_chunk_device_time_is_its_first_packets_time(fake_uhd: None) -> None:
    rx = _receiver([(100, NONE, 5000), (100, NONE, 5100), (100, NONE, None)])
    rx.recv_chunk(np.zeros(200, dtype=np.int32))
    assert rx.last_device_time == 5.0  # tick 5000 at 1000 samples/s
    rx.recv_chunk(np.zeros(100, dtype=np.int32))
    assert rx.last_device_time is None  # no time_spec: unknown


def test_overflow_gap_is_measured_at_its_buffer_offset(fake_uhd: None) -> None:
    # 100 samples at tick 5000, an overflow, then data resumes at 5130:
    # 30 samples were lost right before out_buf[100].
    rx = _receiver([(100, NONE, 5000), (0, OVERFLOW, None), (100, NONE, 5130)])
    assert rx.recv_chunk(np.zeros(200, dtype=np.int32)) == 200
    assert rx.last_gaps == [(100, 30)]
    assert (rx.overflow_events, rx.overflow_lost_samples) == (1, 30)


def test_gap_at_chunk_boundary_uses_offset_zero_and_counters_accumulate(fake_uhd: None) -> None:
    rx = _receiver([(100, NONE, 0), (100, NONE, 150), (100, NONE, 250), (100, NONE, 400)])
    rx.recv_chunk(np.zeros(100, dtype=np.int32))
    assert rx.last_gaps == []
    rx.recv_chunk(np.zeros(100, dtype=np.int32))
    assert rx.last_gaps == [(0, 50)], "lost before the first sample of this chunk"
    rx.recv_chunk(np.zeros(100, dtype=np.int32))
    assert rx.last_gaps == [], "last_gaps is replaced on every call"
    rx.recv_chunk(np.zeros(100, dtype=np.int32))
    assert rx.last_gaps == [(0, 50)]
    assert (rx.overflow_events, rx.overflow_lost_samples) == (2, 100)


def test_missing_time_spec_or_backwards_time_is_not_a_gap(fake_uhd: None) -> None:
    rx = _receiver([(100, NONE, 1000), (100, NONE, None), (100, NONE, 900), (100, NONE, 1000)])
    rx.recv_chunk(np.zeros(400, dtype=np.int32))
    assert rx.last_gaps == []
    assert rx.overflow_events == 0


def test_reset_gap_tracking_forgets_the_last_position(fake_uhd: None) -> None:
    rx = _receiver([(100, NONE, 0), (100, NONE, 10_000)])
    rx.recv_chunk(np.zeros(100, dtype=np.int32))
    rx._reset_gap_tracking()  # what a stream (re)start or stop does
    rx.recv_chunk(np.zeros(100, dtype=np.int32))
    assert rx.last_gaps == []
    assert rx.overflow_events == 0


def test_start_and_stop_streaming_reset_gap_tracking(
    fake_uhd: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[str] = []
    rx = _receiver([])
    monkeypatch.setattr(rx, "_reset_gap_tracking", lambda: calls.append("reset"))
    rx.usrp = SimpleNamespace(
        set_rx_freq=lambda *a: None,
        get_rx_sensor=lambda *a: SimpleNamespace(to_bool=lambda: True),
        get_rx_freq=lambda *a: 915_000_000.0,
        get_time_now=lambda: SimpleNamespace(get_real_secs=lambda: 1.0),
    )
    rx.rx_streamer = SimpleNamespace(
        issue_stream_cmd=lambda cmd: None,
        get_max_num_samps=lambda: 8,
        recv=lambda buf, md, timeout: 0,
    )
    rx.start_streaming(915_000_000)
    rx.stop_streaming()
    assert calls == ["reset", "reset"]


def test_mock_receiver_reports_no_gaps() -> None:
    mock = MockReceiver(ReceiverConfig(gain_db=30, bandwidth_hz=1000, duration_sec=1.0))
    assert mock.last_gaps == []
    assert (mock.overflow_events, mock.overflow_lost_samples) == (0, 0)
