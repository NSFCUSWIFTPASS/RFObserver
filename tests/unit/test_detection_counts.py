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


# -- /api/detections/counts --


def test_pick_count_bucket():
    from rfobserver.web.routes.api import pick_count_bucket

    assert pick_count_bucket(300) == 1
    assert pick_count_bucket(6 * 3600) == 60
    assert pick_count_bucket(7 * 86400) == 3600
    assert pick_count_bucket(30 * 86400) == 7200
    assert pick_count_bucket(10**9) == 86400


async def _counts(db, since: datetime, until: datetime):
    from rfobserver.config import AppSettings
    from tests.unit.test_detections_page import _client

    async with await _client(AppSettings(_env_file=None), db) as client:
        return await client.get(
            "/api/detections/counts",
            params={"since": since.isoformat(), "until": until.isoformat()},
        )


async def test_counts_route_short_range_groups_models(db):
    await _add(db, "a", H0 + timedelta(seconds=1), model="RFID-Reader")
    await _add(db, "b", H0 + timedelta(seconds=2))
    r = await _counts(db, H0, H0 + timedelta(seconds=120))
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["bucket_sec"] == 1
    by_t = {b["t"]: b for b in body["buckets"]}
    assert by_t[T0 + 1]["models"] == {"RFID-Reader": 1} and by_t[T0 + 1]["unattributed"] == 0
    assert by_t[T0 + 2]["models"] == {} and by_t[T0 + 2]["unattributed"] == 1
    assert body["models"] == ["RFID-Reader"]


async def test_counts_route_hour_buckets_use_rollup_and_live(db):
    from rfobserver.storage.database import DET_HOURS_DONE_KEY, DET_HOURS_SINCE_KEY

    await db.set_config(DET_HOURS_SINCE_KEY, str(T0))
    await db.store_detection_hours(T0, T0 + 3600, [(T0, "X", 1, 5)])
    await db.set_config(DET_HOURS_DONE_KEY, str(T0 + 3600))
    await _add(db, "l1", H0 + timedelta(hours=1, minutes=1))
    await _add(db, "l2", H0 + timedelta(hours=1, minutes=2))
    end = H0 + timedelta(seconds=7200)
    r = await _counts(db, end - timedelta(days=30), end)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["bucket_sec"] == 7200
    by_t = {b["t"]: b for b in body["buckets"]}
    assert by_t[T0]["models"] == {"X": 5} and by_t[T0]["unattributed"] == 2
    assert body["covered_since"] == T0


async def test_counts_route_scans_hours_before_coverage(db):
    from rfobserver.storage.database import DET_HOURS_DONE_KEY, DET_HOURS_SINCE_KEY

    await db.set_config(DET_HOURS_SINCE_KEY, str(T0 + 3600))
    await db.set_config(DET_HOURS_DONE_KEY, str(T0 + 3600))
    await _add(db, "y", H0 + timedelta(seconds=10), model="Y")
    end = H0 + timedelta(seconds=7200)
    r = await _counts(db, end - timedelta(days=30), end)
    body = r.json()
    assert {b["t"]: b for b in body["buckets"]}[T0]["models"] == {"Y": 1}
    assert body["covered_since"] == T0 + 3600


async def test_counts_route_rejects_bad_range(db):
    r = await _counts(db, H0, H0)
    assert r.status_code == 400


async def test_counts_route_does_not_wait_on_the_stats_lock(db):
    """Counts run under their own lock: a slow count must not hold up the
    power chart's stats (and a held stats lock must not hold up counts)."""
    import asyncio

    import httpx

    from rfobserver.config import AppSettings
    from rfobserver.web.app import create_app

    app = create_app(AppSettings(_env_file=None))
    app.state.database = db
    await _add(db, "a", H0 + timedelta(seconds=1))
    transport = httpx.ASGITransport(app=app)
    async with (
        httpx.AsyncClient(transport=transport, base_url="http://test") as client,
        app.state.stats_sem,
    ):
        r = await asyncio.wait_for(
            client.get(
                "/api/detections/counts",
                params={
                    "since": H0.isoformat(),
                    "until": (H0 + timedelta(seconds=60)).isoformat(),
                },
            ),
            timeout=5,
        )
    assert r.status_code == 200


async def test_counts_route_caps_the_scan_before_coverage(db):
    """Hours before the sensor began its hourly rollup are scanned, but only
    the last COUNT_SCAN_MAX_SEC of them; counted_since says where counts start."""
    from rfobserver.storage.database import DET_HOURS_DONE_KEY, DET_HOURS_SINCE_KEY
    from rfobserver.web.routes.api import COUNT_SCAN_MAX_SEC

    covered = T0 + 10 * 86400
    await db.set_config(DET_HOURS_SINCE_KEY, str(covered))
    await db.set_config(DET_HOURS_DONE_KEY, str(covered))
    await _add(db, "old", H0 + timedelta(hours=1), model="Old")  # 10 days before coverage
    await _add(db, "near", H0 + timedelta(days=9), model="Near")  # 1 day before coverage
    end = datetime.fromtimestamp(covered, UTC) + timedelta(seconds=7200)
    r = await _counts(db, end - timedelta(days=30), end)
    body = r.json()
    seen = {m for b in body["buckets"] for m in b["models"]}
    assert seen == {"Near"}
    assert body["counted_since"] == covered - COUNT_SCAN_MAX_SEC


async def test_counts_route_full_range_has_counted_since_at_its_start(db):
    await _add(db, "a", H0 + timedelta(seconds=1))
    r = await _counts(db, H0, H0 + timedelta(seconds=120))
    assert r.json()["counted_since"] == T0
