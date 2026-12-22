"""A receiver that keeps real time like a USRP, for tests of who reads it in time.

Every sample's value is its number since the start, so a test can see exactly
which samples arrived. Samples not read within BUFFER_SEC are lost.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import numpy as np

from rfobserver.capture.tuning import TuneInfo

if TYPE_CHECKING:
    from collections.abc import Callable

    from rfobserver.capture.receiver import ReceiverConfig

BUFFER_SEC = 0.08
DEVICE_START = 1_000_000.0  # device time of sample 0


class FakeRadio:
    serial = "FAKE1"

    def __init__(self, config: ReceiverConfig) -> None:
        self.config = config
        self.last_gaps: list[tuple[int, int]] = []
        self.overflow_events = 0
        self.overflow_lost_samples = 0
        self.last_device_time: float | None = None
        self.last_tune: TuneInfo | None = None
        self._next = 0
        self._started = 0.0

    def initialize(self) -> None:
        pass

    def close(self) -> None:
        pass

    def rx_freq_range(self) -> tuple[float, float]:
        return (1e6, 2e9)

    async def get_temperature(self) -> float | None:
        return 41.5

    def start_streaming(self, center_freq_hz: int) -> None:
        if not 1e6 <= center_freq_hz <= 2e9:
            raise ValueError(f"cannot tune to {center_freq_hz}")
        self.last_tune = TuneInfo(center_freq_hz, center_freq_hz, True, 0.1, 0.0, time.time())
        self._started = time.monotonic() - self._next / self.config.bandwidth_hz

    def stop_streaming(self) -> None:
        pass

    def _received(self) -> int:
        """How many samples the radio has produced so far."""
        return int((time.monotonic() - self._started) * self.config.bandwidth_hz)

    def _lose(self, offset: int, lost: int) -> None:
        self._next += lost
        self.last_gaps.append((offset, lost))
        self.overflow_events += 1
        self.overflow_lost_samples += lost

    def recv_chunk(self, out_buf: np.ndarray, *, stop: Callable[[], bool] | None = None) -> int:
        self.last_gaps = []
        late = self._received() - self._next - int(BUFFER_SEC * self.config.bandwidth_hz)
        if late > 0:
            self._lose(0, late)
        self.last_device_time = DEVICE_START + self._next / self.config.bandwidth_hz
        n = len(out_buf)
        while self._received() < self._next + n:
            time.sleep(0.0005)
        out_buf[:] = np.arange(self._next, self._next + n, dtype=np.int32)
        self._next += n
        return n


class LossyRadio(FakeRadio):
    """Loses 50 samples in the middle of every block it reads."""

    def recv_chunk(self, out_buf: np.ndarray, *, stop: Callable[[], bool] | None = None) -> int:
        half = len(out_buf) // 2
        super().recv_chunk(out_buf[:half])
        gaps, first_time = self.last_gaps, self.last_device_time
        self._next += 50
        super().recv_chunk(out_buf[half:])
        self.last_gaps = [*gaps, (half, 50)]
        self.last_device_time = first_time
        return len(out_buf)


class BrokenRadio(FakeRadio):
    def initialize(self) -> None:
        raise RuntimeError("no USRP found")


class UnpluggedRadio(FakeRadio):
    """Fails after a few blocks, as when the USB cable is pulled."""

    def recv_chunk(self, out_buf: np.ndarray, *, stop: Callable[[], bool] | None = None) -> int:
        if self._next > 20_000:
            raise RuntimeError("usb error")
        return super().recv_chunk(out_buf, stop=stop)
