"""Cellular UE detector orchestration: each chunk's PSD grid in, full-band
pulses grouped into DRX trains, one Cellular-UE detection row per train out."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import numpy as np
import pytest

from rfobserver.pipeline.cell_detector import CellDetector
from rfobserver.storage.database import SensorDatabase

BINS = 256
RATE = 26_000_000.0
CENTER = 915_000_000
ROW = 0.0002
ROWS_PER_CHUNK = 197
WALL0 = datetime(2026, 12, 18, 17, 0, 0, tzinfo=timezone.utc).timestamp()


@pytest.fixture
async def db(tmp_path):
    database = SensorDatabase(str(tmp_path / "cell.db"))
    await database.connect()
    yield database
    await database.close()


def _meta():
    return {"sample_rate_hz": RATE, "gain_db": 35.0, "device_serial": "TEST"}


def _detector(db):
    return CellDetector(db, rise_db=6.0, tol_ms=0.4, min_pulses=4, segment_s=600.0, meta=_meta)


def _chunks(seconds, pulses_s, *, center=CENTER, wall_jump=None, seed=1):
    """Results as the consumer gets them: a dB grid per chunk with full-band
    +15 dB, 1 ms pulses starting at ``pulses_s`` (stream seconds). From the
    stream time ``wall_jump[0]`` on, capture_time runs ``wall_jump[1]`` s
    ahead of the stream (samples lost in an overflow). ``center`` may be a
    function of the stream time."""
    rng = np.random.default_rng(seed)
    freq_axis = (np.arange(BINS) - BINS // 2) * (RATE / BINS)
    n = round(seconds / (ROW * ROWS_PER_CHUNK))
    starts = np.asarray(pulses_s)
    out = []
    for c in range(n):
        t = (c * ROWS_PER_CHUNK + np.arange(ROWS_PER_CHUNK)) * ROW
        lin = rng.exponential(size=(ROWS_PER_CHUNK, BINS)) * 1e-10
        on = np.zeros(ROWS_PER_CHUNK, dtype=bool)
        for s in starts[(starts > t[0] - 0.002) & (starts < t[-1] + ROW)]:
            on |= (t >= s) & (t < s + 0.001)
        lin[on, :] *= 10**1.5
        t0 = c * ROWS_PER_CHUNK * ROW
        extra = wall_jump[1] if wall_jump and t0 >= wall_jump[0] else 0.0
        ctr = center(t0) if callable(center) else center
        out.append(
            SimpleNamespace(
                psd_grid=SimpleNamespace(grid=10 * np.log10(lin), freq_axis=freq_axis),
                center_freq_hz=ctr,
                capture_time=WALL0 + t0 + extra,
                chunk_start=c * ROWS_PER_CHUNK * round(ROW * RATE),
            )
        )
    return out


async def _rows(db):
    rows = await db.query_detections(limit=100)
    return sorted(rows, key=lambda r: r["start_time"])


GRID_320 = [0.5 + i * 0.320 for i in range(15)]


async def test_writes_one_cellular_row_per_train(db):
    det = _detector(db)
    for r in _chunks(5.0, GRID_320):
        det.on_result(r, ROW)
    await det.stop()
    rows = await _rows(db)
    assert len(rows) == 1
    row = rows[0]
    assert row["model"] == "Cellular-UE"
    assert row["bandwidth_hz"] == RATE
    att = json.loads(row["attribution"])
    assert att["source"] == "cell-drx" and att["decoded"] is True
    assert att["frames"][0]["grid_ms"] == 320
    assert att["frames"][0]["pulses"] == 15
    start = datetime.fromisoformat(str(row["start_time"])).timestamp()
    assert abs(start - (WALL0 + 0.5)) < 0.001


async def test_overflow_is_a_break(db):
    det = _detector(db)
    for r in _chunks(5.0, GRID_320, wall_jump=(2.5, 0.050)):
        det.on_result(r, ROW)
    await det.stop()
    rows = await _rows(db)
    jump_wall = WALL0 + 2.5
    for row in rows:
        start = datetime.fromisoformat(str(row["start_time"])).timestamp()
        stop = datetime.fromisoformat(str(row["stop_time"])).timestamp()
        assert stop < jump_wall or start > jump_wall, "a row spans the break"
    assert det.stats["breaks"] >= 1
    assert len(rows) == 2


async def test_retune_is_a_break(db):
    det = _detector(db)
    for r in _chunks(5.0, GRID_320, center=lambda t: CENTER if t < 2.5 else CENTER + 10_000_000):
        det.on_result(r, ROW)
    await det.stop()
    rows = await _rows(db)
    assert len(rows) == 2
    assert {r["sdr_center_freq_hz"] for r in rows} == {CENTER, CENTER + 10_000_000}


async def test_stop_drops_unconfirmed_candidates(db):
    det = _detector(db)
    for r in _chunks(2.0, [0.5, 0.82, 1.14]):
        det.on_result(r, ROW)
    await det.stop()
    assert await _rows(db) == []


async def test_long_rows_idle_with_a_reason(db):
    det = _detector(db)
    for r in _chunks(1.0, []):
        det.on_result(r, 0.002)
    await det.stop()
    assert await _rows(db) == []
    assert det.disabled_reason is not None
    assert det.disabled_reason.startswith("rows longer than 0.25 ms")


async def test_slow_clock_drift_is_not_a_break(db):
    """The wall and stream clocks drift apart slowly (crystal ppm): only a
    jump between chunks is a break, not the drift accumulated over a train."""
    det = _detector(db)
    for r in _chunks(5.0, GRID_320):
        r.capture_time += (r.capture_time - WALL0) * 4e-3  # 20 ms over 5 s
        det.on_result(r, ROW)
    await det.stop()
    assert len(await _rows(db)) == 1
    assert det.stats["breaks"] == 0


# -- wiring: health, Config page, settings --


def _app():
    from rfobserver.config import AppSettings
    from rfobserver.web.app import create_app

    return create_app(AppSettings(_env_file=None))


def test_health_reports_the_cell_detector():
    from fastapi.testclient import TestClient

    app = _app()
    status = {"enabled": True, "disabled_reason": None, "counts": {"trains": 1}}
    proc = SimpleNamespace(cell_detector_status=lambda: status)
    app.state.supervisor = SimpleNamespace(
        processor=proc, active=True, gave_up=False, consecutive_crashes=0
    )
    assert TestClient(app).get("/api/health").json()["cell_detector"] == status


def test_config_page_has_the_cell_detector_fields():
    from fastapi.testclient import TestClient

    html = TestClient(_app()).get("/config", follow_redirects=True).text
    for name in (
        "cell_detector_enabled",
        "cell_pulse_rise_db",
        "cell_grid_tol_ms",
        "cell_min_pulses",
        "cell_segment_sec",
    ):
        assert f'name="{name}"' in html, name
    assert "'cell-detector-enabled'" in html  # tracked as a checkbox


def test_the_cell_detector_settings_apply(monkeypatch, tmp_path):
    from fastapi.testclient import TestClient

    monkeypatch.chdir(tmp_path)
    app = _app()
    assert app.state.settings.CELL_DETECTOR_ENABLED is True  # on by default
    r = TestClient(app).post(
        "/config/apply",
        json={"cell_detector_enabled": False, "cell_min_pulses": "6", "cell_pulse_rise_db": "8"},
    )
    assert r.status_code == 200, r.text
    s = app.state.settings
    assert s.CELL_DETECTOR_ENABLED is False and s.CELL_MIN_PULSES == 6
    assert s.CELL_PULSE_RISE_DB == 8.0
    assert "CELL_DETECTOR_ENABLED=false" in (tmp_path / ".env").read_text()


async def test_without_a_device_clock_wall_jumps_are_not_breaks(db):
    """The mock receiver stamps chunks with host time, which runs apart from
    the sample count every chunk; there the clock check is off (check_clock
    False) and only retunes and stream restarts break a train."""
    det = CellDetector(
        db, rise_db=6.0, tol_ms=0.4, min_pulses=4, segment_s=600.0, meta=_meta, check_clock=False
    )
    for i, r in enumerate(_chunks(5.0, GRID_320)):
        r.capture_time += i * 0.016  # host time runs 16 ms per chunk ahead
        det.on_result(r, ROW)
    await det.stop()
    assert det.stats["breaks"] == 0
    assert len(await _rows(db)) == 1


async def test_a_short_sample_loss_is_a_break(db):
    """Samples lost in an overflow (here 1 ms, under the clock check's 5 ms)
    shift the stream clock against the UE's grid: the receiver's gap log
    makes it a break."""
    loss_pos = round(2.5 / ROW) * round(ROW * RATE)
    lost = round(0.001 * RATE)
    # Stream time runs 1 ms behind true time after the loss.
    pulses = [p if p < 2.5 else p - 0.001 for p in GRID_320]
    det = CellDetector(
        db,
        rise_db=6.0,
        tol_ms=0.4,
        min_pulses=4,
        segment_s=600.0,
        meta=_meta,
        lost=lambda a, b: lost if a <= loss_pos < b else 0,
    )
    for r in _chunks(5.0, pulses):
        if r.chunk_start >= loss_pos:
            r.capture_time += 0.001
        det.on_result(r, ROW)
    await det.stop()
    assert det.stats["breaks"] == 1
