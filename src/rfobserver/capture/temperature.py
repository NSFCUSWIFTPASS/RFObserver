"""SDR temperature, read at a low rate from the open receiver.

The B200 family reports its RF chip's temperature as the "temp" RX sensor.
A reading is kept only for the receiver it came from: the supervisor starts a
sampler with each receiver and stops it before the receiver is closed, so a
reading never outlives its SDR. A reading older than two intervals is treated
as missing, so a sampler that stalls does not leave a frozen value behind.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from rfobserver.capture.receiver import IReceiver

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SdrTemperature:
    """One reading: the SDR's temperature and when it was taken."""

    celsius: float
    sampled_at_unix: float
    sampled_at_monotonic: float
    read_sec: float
    sdr_serial: str

    def to_health(self) -> dict[str, Any]:
        return {
            "celsius": round(self.celsius, 2),
            "sampled_at_utc": datetime.fromtimestamp(
                self.sampled_at_unix, tz=timezone.utc
            ).isoformat(),
            "read_sec": round(self.read_sec, 4),
            "sdr_serial": self.sdr_serial,
        }


class SdrTemperatureSampler:
    """Reads one receiver's temperature every `interval_sec` until cancelled."""

    def __init__(self, receiver: IReceiver, interval_sec: float) -> None:
        self._receiver = receiver
        self._interval_sec = interval_sec
        self._latest: SdrTemperature | None = None

    def latest(self) -> SdrTemperature | None:
        """The last reading, or None when there is none from the last two intervals."""
        reading = self._latest
        if reading is None:
            return None
        if time.monotonic() - reading.sampled_at_monotonic > 2 * self._interval_sec:
            return None
        return reading

    async def read_once(self) -> None:
        started = time.monotonic()
        try:
            celsius = await self._receiver.get_temperature()
        except Exception:
            logger.warning("SDR temperature read failed", exc_info=True)
            celsius = None
        done = time.monotonic()
        serial = self._receiver.serial
        if celsius is None or not math.isfinite(celsius) or not serial:
            self._latest = None
            return
        self._latest = SdrTemperature(
            celsius=celsius,
            sampled_at_unix=time.time(),
            sampled_at_monotonic=done,
            read_sec=done - started,
            sdr_serial=serial,
        )

    async def run(self) -> None:
        while True:
            await self.read_once()
            await asyncio.sleep(self._interval_sec)
