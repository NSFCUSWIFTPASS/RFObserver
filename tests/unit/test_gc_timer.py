"""Garbage collector timing (GcTimer)."""

from __future__ import annotations

import gc
import time

from rfobserver.pipeline.gc_timer import GcTimer


def test_counts_collections_only_between_start_and_stop():
    timer = GcTimer()
    timer.start()
    try:
        gc.collect()
    finally:
        timer.stop()
    total = timer.total_ms()
    assert total > 0
    gc.collect()
    assert timer.total_ms() == total


def test_a_collection_that_has_not_reported_its_end_is_counted_once():
    timer = GcTimer()
    timer._on_gc("start", {})
    time.sleep(0.02)
    during = timer.total_ms()
    timer._on_gc("stop", {})
    after = timer.total_ms()
    assert 20 <= during <= after < 2 * during
