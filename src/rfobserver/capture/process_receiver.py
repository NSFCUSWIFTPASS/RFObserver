"""Runs a receiver in its own process, so a busy main process loses no samples.

The receiver process does nothing but read the radio into shared memory. The
main process picks the samples up from there. When it is held up (garbage
collection, another thread holding the GIL), samples wait in the shared memory
instead of overflowing the radio's own small buffer.

Three things connect the two processes:

- Shared memory: a ring holding the last RING_SEC of samples, and how far the
  main process has read.
- A pipe of records: which samples are ready, and where the radio lost some.
- A pipe of commands (start, stop, temperature) and their replies. Closing it
  ends the receiver process, so it also ends if the main process dies.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import logging
import math
import multiprocessing
import os
import select
import signal
import struct
import threading
import time
from collections import deque
from multiprocessing.shared_memory import SharedMemory
from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    from collections.abc import Callable
    from multiprocessing.connection import Connection

    from rfobserver.capture.receiver import CaptureResult, IReceiver, ReceiverConfig
    from rfobserver.capture.tuning import TuneInfo

logger = logging.getLogger(__name__)

RING_SEC = 0.5
# How much the receiver process reads before telling the main process.
BLOCK_SEC = 0.004

# The ring starts after the main process's read position (one int64).
_HEADER_BYTES = 64

# (position, lost, time): samples before position are in the ring, the radio lost
# this many just before position, and the sample at position has this device time
# (NaN: unknown).
_RECORD = struct.Struct("=qqd")

_COMMAND_TIMEOUT_SEC = 30.0
_SAMPLES_TIMEOUT_SEC = 1.0
_EXIT_TIMEOUT_SEC = 5.0
# Log when samples waited longer than the radio's own buffer lasts.
_LATE_LOG_SEC = 0.08


class ProcessReceiver:
    """The main process's side; used like any other receiver."""

    def __init__(
        self, receiver_class: Callable[[ReceiverConfig], IReceiver], config: ReceiverConfig
    ) -> None:
        self._receiver_class = receiver_class
        self._config = config
        self._serial = ""
        self._freq_range = (70e6, 6e9)
        self._process: Any = None
        self._command_lock = threading.Lock()
        self._commands: Connection[Any, Any] | None = None
        self._records: Connection[Any, Any] | None = None
        self._shm: SharedMemory | None = None
        self._read_pos: np.ndarray[Any, np.dtype[np.int64]] | None = None
        self._ring: np.ndarray[Any, np.dtype[np.int32]] | None = None
        # Positions count samples since the process started.
        self._pos = 0  # next sample to pick up
        self._ready = 0  # samples before this one are in the ring
        self._gaps: deque[tuple[int, int]] = deque()  # (position, lost)
        self._times: deque[tuple[int, float]] = deque()  # (position, device time)
        self._last_late_log = 0.0

        self.last_gaps: list[tuple[int, int]] = []
        self.overflow_events = 0
        self.overflow_lost_samples = 0
        self.last_device_time: float | None = None
        self.last_tune: TuneInfo | None = None

    @property
    def serial(self) -> str:
        return self._serial

    @property
    def config(self) -> ReceiverConfig:
        return self._config

    def rx_freq_range(self) -> tuple[float, float]:
        return self._freq_range

    def initialize(self) -> None:
        """Start the receiver process and open the radio in it."""
        size = int(RING_SEC * self._config.bandwidth_hz)
        shm = SharedMemory(create=True, size=_HEADER_BYTES + size * 4)
        self._shm = shm
        self._read_pos, self._ring = _views(shm, size)
        self._pos = self._ready = 0
        self._gaps.clear()
        self._times.clear()

        # A fresh interpreter: forking would copy the main process's threads
        # and locks in whatever state they are in.
        ctx = multiprocessing.get_context("spawn")
        self._commands, child_commands = ctx.Pipe()
        self._records, child_records = ctx.Pipe(duplex=False)
        os.set_blocking(self._records.fileno(), False)
        self._process = ctx.Process(
            target=_run,
            args=(
                self._receiver_class,
                self._config,
                shm.name,
                size,
                child_commands,
                child_records,
                logging.getLogger().getEffectiveLevel(),
            ),
            name="receiver",
            daemon=True,
        )
        atexit.register(self.close)
        try:
            self._process.start()
            child_commands.close()
            child_records.close()
            self._serial, self._freq_range = self._command("initialize")
        except BaseException:
            self.close()
            raise
        finally:
            # Both processes have it open; without a name nothing can leak it.
            shm.unlink()
        logger.info("Receiver process started (pid=%s)", self._process.pid)

    def close(self) -> None:
        """End the receiver process, which releases the radio."""
        atexit.unregister(self.close)
        process = self._process
        if process is None:
            return
        with self._command_lock:
            commands, self._commands = self._commands, None
            if commands is not None:
                commands.close()
        if process.pid is not None:
            process.join(_EXIT_TIMEOUT_SEC)
            if process.is_alive():
                logger.warning("The receiver process did not exit; killing it")
                process.kill()
                process.join()
        if self._records is not None:
            self._records.close()
        self._process = self._read_pos = self._ring = None
        if self._shm is not None:
            # A thread still copying samples keeps the memory until it is done.
            with contextlib.suppress(BufferError):
                self._shm.close()
        logger.info("Receiver process ended (SDR released)")

    async def reconfigure(self, new_config: ReceiverConfig) -> None:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._reconfigure_blocking, new_config)

    def _reconfigure_blocking(self, new_config: ReceiverConfig) -> None:
        self.close()
        self._config = new_config
        self.initialize()

    async def receive_samples(self, center_freq_hz: int) -> CaptureResult:
        raise NotImplementedError("sweeps read the receiver in the main process")

    async def get_temperature(self) -> float | None:
        loop = asyncio.get_running_loop()
        try:
            celsius: float | None = await loop.run_in_executor(None, self._command, "temperature")
        except RuntimeError as exc:
            logger.warning("Could not read temperature: %s", exc)
            return None
        return celsius

    def start_streaming(self, center_freq_hz: int) -> None:
        self.last_tune = self._command("start", center_freq_hz)

    def stop_streaming(self) -> None:
        self._command("stop")
        # What is left in the ring belongs to the stream that just ended.
        while self._take_records():
            pass
        self._gaps.clear()
        self._times.clear()
        self._advance(self._ready - self._pos)

    def recv_chunk(
        self,
        out_buf: np.ndarray[Any, np.dtype[Any]],
        *,
        stop: Callable[[], bool] | None = None,
    ) -> int:
        """Fill *out_buf* with the next samples, waiting for them if needed.

        Returns fewer if *stop* returns True or no samples come for
        _SAMPLES_TIMEOUT_SEC.
        """
        assert self._records is not None and self._ring is not None
        start = self._pos
        target = len(out_buf)
        poller = select.poll()
        poller.register(self._records.fileno(), select.POLLIN)
        timed_out = False
        self._take_records()
        self._log_if_late()
        while True:
            total = self._pos - start
            n = min(self._ready - self._pos, target - total)
            done = total + n == target or timed_out or (stop is not None and stop())
            # Copy once at the end, unless the chunk is too long for the ring.
            if done or n > len(self._ring) // 2:
                self._copy(out_buf[total : total + n])
            if done:
                break
            timed_out = not poller.poll(_SAMPLES_TIMEOUT_SEC * 1000)
            self._take_records()
        if timed_out:
            logger.error("No samples from the receiver process for %.0f s", _SAMPLES_TIMEOUT_SEC)

        self.last_device_time = self._device_time(start) if self._pos > start else None
        self.last_gaps = []
        while self._gaps and self._gaps[0][0] < self._pos:
            pos, lost = self._gaps.popleft()
            self.last_gaps.append((pos - start, lost))
        return self._pos - start

    def _command(self, name: str, *args: Any) -> Any:
        """Run a command in the receiver process and return its result."""
        with self._command_lock:
            if self._commands is None:
                raise RuntimeError("the receiver process is not running")
            try:
                self._commands.send((name, *args))
                if not self._commands.poll(_COMMAND_TIMEOUT_SEC):
                    # A late reply would be taken for the next command's.
                    self._process.kill()
                    raise RuntimeError(f"the receiver process did not answer {name!r}")
                result, error = self._commands.recv()
            except (EOFError, OSError) as exc:
                raise RuntimeError("the receiver process ended") from exc
        if error is not None:
            raise RuntimeError(error)
        return result

    def _take_records(self) -> bool:
        """Read the records sent so far; False if there were none."""
        assert self._records is not None
        try:
            data = os.read(self._records.fileno(), _RECORD.size * 1024)
        except BlockingIOError:
            return False
        if not data:
            raise RuntimeError("the receiver process stopped reading the radio")
        for pos, lost, device_time in _RECORD.iter_unpack(data):
            self._ready = pos
            self._times.append((pos, device_time))
            if lost:
                self._gaps.append((pos, lost))
                self.overflow_events += 1
                self.overflow_lost_samples += lost
        return True

    def _copy(self, out: np.ndarray[Any, np.dtype[Any]]) -> None:
        assert self._ring is not None
        i = self._pos % len(self._ring)
        first = min(len(out), len(self._ring) - i)
        out[:first] = self._ring[i : i + first]
        out[first:] = self._ring[: len(out) - first]
        self._advance(len(out))

    def _advance(self, n: int) -> None:
        """Let the receiver process reuse the next *n* samples' space."""
        assert self._read_pos is not None
        self._pos += n
        self._read_pos[0] = self._pos

    def _device_time(self, pos: int) -> float | None:
        """Device time of the sample at *pos*, from the last known time before it."""
        while len(self._times) > 1 and self._times[1][0] <= pos:
            self._times.popleft()
        known_pos, known_time = self._times[0]
        if math.isnan(known_time):
            return None
        return known_time + (pos - known_pos) / self._config.bandwidth_hz

    def _log_if_late(self) -> None:
        late_sec = (self._ready - self._pos) / self._config.bandwidth_hz
        now = time.monotonic()
        if late_sec > _LATE_LOG_SEC and now - self._last_late_log > 1.0:
            self._last_late_log = now
            logger.warning(
                "Picking samples up %.0f ms late (the ring holds %.0f ms)",
                late_sec * 1000,
                RING_SEC * 1000,
            )


def _views(
    shm: SharedMemory, size: int
) -> tuple[np.ndarray[Any, np.dtype[np.int64]], np.ndarray[Any, np.dtype[np.int32]]]:
    """The read position and the ring of *size* samples."""
    read_pos: np.ndarray[Any, np.dtype[np.int64]] = np.ndarray((1,), np.int64, shm.buf)
    ring: np.ndarray[Any, np.dtype[np.int32]] = np.ndarray(
        (size,), np.int32, shm.buf, offset=_HEADER_BYTES
    )
    return read_pos, ring


def _run(
    receiver_class: Callable[[ReceiverConfig], IReceiver],
    config: ReceiverConfig,
    shm_name: str,
    size: int,
    commands: Connection[Any, Any],
    records: Connection[Any, Any],
    log_level: int,
) -> None:
    """The receiver process: answer commands until the main process closes the pipe."""
    # A stop signal goes to every process of the service. The main process
    # shuts down in order and ends this one last.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    logging.basicConfig(level=log_level, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    shm = SharedMemory(shm_name)
    radio = _Radio(receiver_class(config), *_views(shm, size), records)
    handlers: dict[str, Callable[..., Any]] = {
        "initialize": radio.initialize,
        "start": radio.start,
        "stop": radio.stop,
        "temperature": radio.temperature,
    }
    while True:
        try:
            name, *args = commands.recv()
        except (EOFError, OSError):
            break
        reply: tuple[Any, str | None]
        try:
            reply = (handlers[name](*args), None)
        except Exception as exc:
            logger.exception("Receiver command %r failed", name)
            reply = (None, str(exc) or type(exc).__name__)
        with contextlib.suppress(OSError):
            commands.send(reply)
    radio.close()


class _Radio:
    """The receiver process's side: reads the radio into the ring."""

    def __init__(
        self,
        receiver: IReceiver,
        read_pos: np.ndarray[Any, np.dtype[np.int64]],
        ring: np.ndarray[Any, np.dtype[np.int32]],
        records: Connection[Any, Any],
    ) -> None:
        self._receiver = receiver
        self._read_pos = read_pos
        self._ring = ring
        self._records = records
        self._rate = receiver.config.bandwidth_hz
        self._pos = 0
        self._ring_full = False
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None

    def initialize(self) -> tuple[str, tuple[float, float]]:
        self._receiver.initialize()
        return self._receiver.serial, self._receiver.rx_freq_range()

    def start(self, center_freq_hz: int) -> TuneInfo | None:
        self._receiver.start_streaming(center_freq_hz)
        self._stopping.clear()
        self._thread = threading.Thread(target=self._read, name="read", daemon=True)
        self._thread.start()
        return self._receiver.last_tune

    def stop(self) -> None:
        self._stop_reading()
        self._receiver.stop_streaming()

    def temperature(self) -> float | None:
        return asyncio.run(self._receiver.get_temperature())

    def close(self) -> None:
        self._stop_reading()
        self._receiver.close()

    def _stop_reading(self) -> None:
        self._stopping.set()
        if self._thread is not None:
            self._thread.join()
            self._thread = None

    def _read(self) -> None:
        try:
            while not self._stopping.is_set():
                self._read_block()
        except Exception:
            logger.exception("Reading the radio failed")
            self._records.close()

    def _read_block(self) -> None:
        size = len(self._ring)
        i = self._pos % size
        want = min(int(BLOCK_SEC * self._rate), size - i)
        if self._pos + want - int(self._read_pos[0]) > size:
            # The radio's own buffer overflows next, and the receiver measures
            # that loss.
            if not self._ring_full:
                self._ring_full = True
                logger.warning("The ring is full: the main process is %.1f s behind", RING_SEC)
            time.sleep(0.001)
            return
        self._ring_full = False
        n = self._receiver.recv_chunk(self._ring[i : i + want], stop=self._stopping.is_set)
        if n == 0:
            return
        start_time = self._receiver.last_device_time
        if start_time is None:
            start_time = math.nan
        records = [(self._pos, 0, start_time)]
        skipped = 0
        for offset, lost in self._receiver.last_gaps:
            if offset > 0:  # start_time already counts a loss before the block
                skipped += lost
            records.append((self._pos + offset, lost, start_time + (offset + skipped) / self._rate))
        self._pos += n
        records.append((self._pos, 0, start_time + (n + skipped) / self._rate))
        os.write(self._records.fileno(), b"".join(_RECORD.pack(*r) for r in records))
