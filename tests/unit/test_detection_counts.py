"""Burst counts per time bucket and model, for the Dashboard's Bursts chart:
the database query and /api/detections/counts."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from rfobserver.storage.database import SensorDatabase
from tests.unit.test_detections_page import _add

UTC = timezone.utc
H0 = datetime(2026, 10, 15, 10, 0, 0, tzinfo=UTC)  # an hour boundary (and of 7200 s)
T0 = int(H0.timestamp())


@pytest.fixture
async def db(tmp_path):
    database = SensorDatabase(str(tmp_path / "det.db"))
    await database.connect()
    yield database
    await database.close()


async def test_groups_by_bucket_and_model(db):
    await _add(db, "a", H0 + timedelta(seconds=1), model="RFID-Reader")
    await _add(db, "b", H0 + timedelta(seconds=2))
    await _add(db, "c", H0 + timedelta(seconds=61), model="RFID-Reader")
    rows = await db.count_detections_by_bucket(T0, T0 + 120, 60)
    assert set(rows) == {(T0, "RFID-Reader", 1), (T0, "", 1), (T0 + 60, "RFID-Reader", 1)}


async def test_excludes_hs_run_rows(db):
    await _add(db, "a", H0 + timedelta(seconds=1))
    assert db._db is not None
    await db._db.execute("UPDATE detections SET hs_run = 'r1' WHERE burst_id = 'a'")
    await db._db.commit()
    await _add(db, "b", H0 + timedelta(seconds=2))
    assert await db.count_detections_by_bucket(T0, T0 + 60, 60) == [(T0, "", 1)]


async def test_end_of_bucket_stays_in_its_bucket(db):
    await _add(db, "a", H0 + timedelta(seconds=59, microseconds=999600))
    assert await db.count_detections_by_bucket(T0, T0 + 120, 60) == [(T0, "", 1)]


async def test_range_is_half_open(db):
    await _add(db, "a", H0)
    await _add(db, "b", H0 + timedelta(seconds=60))
    assert await db.count_detections_by_bucket(T0, T0 + 60, 60) == [(T0, "", 1)]
