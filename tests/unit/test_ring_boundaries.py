"""Retune boundaries recorded in CircularBuffer."""

import numpy as np

from rfobserver.capture.buffer import CircularBuffer


def _w(ring: CircularBuffer, n: int) -> None:
    ring.write(np.zeros(n, dtype=np.complex64))


def test_boundary_in_finds_latest_inside_range():
    ring = CircularBuffer(1000)
    _w(ring, 100)
    assert ring.mark_boundary() == 100
    _w(ring, 50)
    assert ring.mark_boundary() == 150
    _w(ring, 10)
    assert ring.boundary_in(90, 160) == 150
    assert ring.boundary_in(90, 120) == 100
    assert ring.boundary_in(100, 120) is None
    assert ring.boundary_in(0, 100) is None


def test_boundaries_pruned_past_capacity():
    ring = CircularBuffer(64)
    _w(ring, 10)
    ring.mark_boundary()
    _w(ring, 200)
    ring.mark_boundary()
    assert len(ring._boundaries) == 1


def test_clear_drops_boundaries():
    ring = CircularBuffer(64)
    _w(ring, 10)
    ring.mark_boundary()
    ring.clear()
    assert len(ring._boundaries) == 0
    _w(ring, 20)
    assert ring.boundary_in(0, 20) is None
