"""ProcessReceiver: the radio is read in another process, through shared memory."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Iterator

import numpy as np
import pytest

from rfobserver.capture.process_receiver import RING_SEC, ProcessReceiver
from rfobserver.capture.receiver import ReceiverConfig
from tests.unit.fake_radio import (
    DEVICE_START,
    BrokenRadio,
    FakeRadio,
    LossyRadio,
    UnpluggedRadio,
)

RATE = 1_000_000
CHUNK = 39_400

Open = Callable[[type[FakeRadio]], ProcessReceiver]


@pytest.fixture
def open_receiver() -> Iterator[Open]:
    opened: list[ProcessReceiver] = []

    def _open(radio: type[FakeRadio]) -> ProcessReceiver:
        rx = ProcessReceiver(radio, ReceiverConfig(gain_db=30, bandwidth_hz=RATE, duration_sec=1.0))
        opened.append(rx)
        rx.initialize()
        return rx

    yield _open
    for rx in opened:
        rx.close()


def _read(rx: ProcessReceiver, size: int = CHUNK) -> np.ndarray:
    """One full chunk, checked against its reported gaps and device time."""
    buf = np.zeros(size, dtype=np.int32)
    assert rx.recv_chunk(buf) == size
    steps = np.diff(buf)
    jumps = [(int(i) + 1, int(steps[i]) - 1) for i in np.flatnonzero(steps != 1)]
    assert jumps == [gap for gap in rx.last_gaps if gap[0] > 0]
    assert rx.last_device_time == pytest.approx(DEVICE_START + buf[0] / RATE, abs=1e-6)
    return buf


def test_every_sample_arrives_once_and_in_order(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    assert (rx.serial, rx.rx_freq_range()) == ("FAKE1", (1e6, 2e9))
    rx.start_streaming(915_000_000)
    assert rx.last_tune is not None and rx.last_tune.center_freq_hz == 915_000_000
    # Odd sizes, for longer than the ring, so reads cross its end.
    chunks = [_read(rx, CHUNK + 7 * i) for i in range(20)]
    samples = np.concatenate(chunks)
    assert len(samples) > 1.2 * RING_SEC * RATE
    np.testing.assert_array_equal(samples, np.arange(len(samples)))
    assert rx.overflow_events == 0


def test_a_pause_shorter_than_the_ring_loses_nothing(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    rx.start_streaming(915_000_000)
    before = _read(rx)
    time.sleep(0.3)  # the radio alone holds 0.08 s
    after = _read(rx)
    assert after[0] == before[-1] + 1
    assert rx.overflow_events == 0


def test_a_pause_longer_than_the_ring_is_counted_exactly(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    rx.start_streaming(915_000_000)
    last = _read(rx)[-1]
    time.sleep(RING_SEC + 0.4)
    lost = 0
    for _ in range(20):
        chunk = _read(rx)
        lost += sum(n for _, n in rx.last_gaps)
        assert chunk[-1] - last == CHUNK + sum(n for _, n in rx.last_gaps)
        last = chunk[-1]
    assert lost > 0
    assert (rx.overflow_events, rx.overflow_lost_samples) == (1, lost)


def test_losses_inside_a_block_keep_their_place_and_time(open_receiver: Open) -> None:
    rx = open_receiver(LossyRadio)
    rx.start_streaming(915_000_000)
    for _ in range(10):
        _read(rx)
        assert {lost for _, lost in rx.last_gaps} == {50}


def test_a_chunk_longer_than_the_ring(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    rx.start_streaming(915_000_000)
    samples = _read(rx, int(1.5 * RING_SEC * RATE))
    np.testing.assert_array_equal(samples, np.arange(len(samples)))


def test_stop_ends_a_read_and_a_restart_drops_old_samples(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    rx.start_streaming(915_000_000)
    buf = np.zeros(RATE, dtype=np.int32)
    deadline = time.monotonic() + 0.05
    n = rx.recv_chunk(buf, stop=lambda: time.monotonic() > deadline)
    assert 0 < n < RATE // 2
    time.sleep(0.05)
    rx.stop_streaming()
    rx.start_streaming(920_000_000)
    assert _read(rx)[0] > n  # not the samples left over from before the stop
    assert rx.last_gaps == []


async def test_temperature_while_streaming(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    rx.start_streaming(915_000_000)
    assert await rx.get_temperature() == 41.5
    _read(rx)


def test_errors_reach_the_main_process(open_receiver: Open) -> None:
    with pytest.raises(RuntimeError, match="no USRP found"):
        open_receiver(BrokenRadio)
    rx = open_receiver(FakeRadio)
    with pytest.raises(RuntimeError, match="cannot tune to 5"):
        rx.start_streaming(5)
    rx.start_streaming(915_000_000)  # still usable
    _read(rx)


def test_a_failing_radio_ends_the_read(open_receiver: Open) -> None:
    rx = open_receiver(UnpluggedRadio)
    rx.start_streaming(915_000_000)
    with pytest.raises(RuntimeError, match="stopped reading"):
        for _ in range(10):
            _read(rx)


def test_a_killed_receiver_process_can_be_replaced(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    rx.start_streaming(915_000_000)
    os.kill(rx._process.pid, signal.SIGKILL)
    with pytest.raises(RuntimeError, match="stopped reading"):
        for _ in range(20):
            rx.recv_chunk(np.zeros(CHUNK, dtype=np.int32))
    with pytest.raises(RuntimeError, match="process ended"):
        rx.stop_streaming()
    rx.close()
    rx.initialize()
    rx.start_streaming(915_000_000)
    _read(rx)


def test_reconfigure_changes_the_rate(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    rx._reconfigure_blocking(ReceiverConfig(gain_db=10, bandwidth_hz=2 * RATE, duration_sec=1.0))
    rx.start_streaming(915_000_000)
    buf = np.zeros(CHUNK, dtype=np.int32)
    started = time.monotonic()
    for _ in range(10):
        rx.recv_chunk(buf)
    assert 10 * CHUNK / (2 * RATE) * 0.9 < time.monotonic() - started < 10 * CHUNK / RATE * 0.9
    assert rx.config.gain_db == 10


def _gone(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] == "Z"
    except FileNotFoundError:
        return True


def test_close_ends_the_process(open_receiver: Open) -> None:
    rx = open_receiver(FakeRadio)
    rx.start_streaming(915_000_000)
    pid = rx._process.pid
    os.kill(pid, signal.SIGTERM)  # systemd signals every process of the service
    _read(rx)
    rx.close()
    rx.close()
    assert _gone(pid)


def test_the_process_ends_when_the_main_process_dies() -> None:
    script = (
        "import os\n"
        "from rfobserver.capture.process_receiver import ProcessReceiver\n"
        "from rfobserver.capture.receiver import ReceiverConfig\n"
        "from tests.unit.fake_radio import FakeRadio\n"
        "if __name__ == '__main__':\n"
        "    rx = ProcessReceiver(FakeRadio, ReceiverConfig(30, 1_000_000, 1.0))\n"
        "    rx.initialize()\n"
        "    rx.start_streaming(915_000_000)\n"
        "    print(rx._process.pid, flush=True)\n"
        "    os.kill(os.getpid(), 9)\n"
    )
    out = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=30)
    pid = int(out.stdout)
    deadline = time.monotonic() + 5
    while not _gone(pid) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert _gone(pid)
