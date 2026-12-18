"""The Dashboard shows the Bursts chart in place of kurtosis and has no
Detections in Range table."""

from __future__ import annotations

import pytest

from rfobserver.config import AppSettings
from rfobserver.storage.database import SensorDatabase
from tests.unit.test_detections_page import _client


@pytest.fixture
async def db(tmp_path):
    database = SensorDatabase(str(tmp_path / "det.db"))
    await database.connect()
    yield database
    await database.close()


async def test_dashboard_has_bursts_chart_and_no_detections_table(db):
    async with await _client(AppSettings(_env_file=None), db) as client:
        r = await client.get("/")
    assert r.status_code == 200, r.text
    html = r.text
    assert 'id="avg-bursts"' in html
    assert 'id="avg-kurt"' not in html
    assert "avg-det-tbody" not in html
    assert "Detections in Range" not in html
