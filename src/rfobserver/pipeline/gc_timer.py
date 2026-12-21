"""Times Python's garbage collector.

No other Python code runs during a collection, so a long one holds up the
receiver thread.
"""

from __future__ import annotations

import gc
import time


class GcTimer:
    def __init__(self) -> None:
        self._finished_ms = 0.0
        self._started: float | None = None

    def start(self) -> None:
        gc.callbacks.append(self._on_gc)

    def stop(self) -> None:
        gc.callbacks.remove(self._on_gc)

    def total_ms(self) -> float:
        """Time spent collecting so far.

        Includes a collection that hasn't reported its end yet: the thread it
        held up can run before that report does.
        """
        total = self._finished_ms
        started = self._started
        if started is not None:
            total += (time.monotonic() - started) * 1000.0
        return total

    def _on_gc(self, phase: str, info: dict[str, int]) -> None:
        if phase == "start":
            self._started = time.monotonic()
        elif self._started is not None:
            self._finished_ms += (time.monotonic() - self._started) * 1000.0
            self._started = None
