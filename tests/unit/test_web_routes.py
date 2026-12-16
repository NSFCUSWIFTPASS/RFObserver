"""Tests for rfobserver.web routes."""

from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from rfobserver.config import AppSettings
from rfobserver.web.app import create_app


@pytest.fixture
def settings():
    return AppSettings(_env_file=None)


@pytest.fixture
def client(settings):
    app = create_app(settings)
    return TestClient(app)


@pytest.fixture
def client_with_processor(settings):
    """Client with a mock processor attached to app state."""
    app = create_app(settings)
    mock_processor = MagicMock()
    app.state.processor = mock_processor
    return TestClient(app), settings, mock_processor


def test_health_endpoint(client):
    response = client.get("/api/health")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ok"
    assert "version" in data


def test_health_without_supervisor_has_no_pipeline_block(client):
    data = client.get("/api/health").json()
    assert data["status"] == "ok"
    assert "pipeline" not in data


def test_health_has_no_rfdb_block_when_the_writer_is_off(client):
    assert "rfdb" not in client.get("/api/health").json()


def test_health_reports_the_rfdb_writer_status(settings):
    app = create_app(settings)
    status = {"registered": True, "backlog": 0, "last_error": "boom"}
    app.state.rfdb_writer = MagicMock(status=MagicMock(return_value=status))

    data = TestClient(app).get("/api/health").json()

    assert data["rfdb"] == status
    assert data["status"] == "ok"  # rf-db trouble is reported, not a sensor fault


def test_health_reports_pipeline_and_degrades_on_give_up(settings):
    app = create_app(settings)
    sup = MagicMock(active=False, gave_up=True, consecutive_crashes=6, processor=None)
    app.state.supervisor = sup
    app.state.beacon = None
    data = TestClient(app).get("/api/health").json()
    assert data["status"] == "degraded"
    assert data["pipeline"] == {
        "active": False,
        "gave_up": True,
        "consecutive_crashes": 6,
        "beacon_age_sec": None,
        "overflow_events": None,
        "overflow_lost_samples": None,
        "db_writes_dropped": None,
    }


def test_health_active_and_fresh_beacon_reports_ok(settings):
    from rfobserver.pipeline.beacon import ProgressBeacon

    app = create_app(settings)
    sup = MagicMock(active=True, gave_up=False, consecutive_crashes=0, processor=None)
    app.state.supervisor = sup
    beacon = ProgressBeacon()
    beacon.mark()
    app.state.beacon = beacon
    data = TestClient(app).get("/api/health").json()
    assert data["status"] == "ok"
    assert 0.0 <= data["pipeline"]["beacon_age_sec"] < 1.0


def test_health_reports_overflow_loss_when_processor_has_receive_loss(settings):
    app = create_app(settings)
    sup = MagicMock(active=True, gave_up=False, consecutive_crashes=0)
    sup.processor.receive_loss.return_value = {"overflow_events": 2, "overflow_lost_samples": 50}
    app.state.supervisor = sup
    app.state.beacon = None
    data = TestClient(app).get("/api/health").json()
    assert data["pipeline"]["overflow_events"] == 2
    assert data["pipeline"]["overflow_lost_samples"] == 50


def test_health_reports_dropped_db_writes(settings):
    app = create_app(settings)
    sup = MagicMock(active=True, gave_up=False, consecutive_crashes=0)
    sup.processor.receive_loss.return_value = {"overflow_events": 0, "overflow_lost_samples": 0}
    sup.processor.db_writes_dropped = 7
    app.state.supervisor = sup
    app.state.beacon = None
    data = TestClient(app).get("/api/health").json()
    assert data["pipeline"]["db_writes_dropped"] == 7


def test_health_reports_null_overflow_loss_without_processor(settings):
    app = create_app(settings)
    sup = MagicMock(active=True, gave_up=False, consecutive_crashes=0, processor=None)
    app.state.supervisor = sup
    app.state.beacon = None
    data = TestClient(app).get("/api/health").json()
    assert data["pipeline"]["overflow_events"] is None
    assert data["pipeline"]["overflow_lost_samples"] is None


def test_api_status(client):
    response = client.get("/api/status")
    assert response.status_code == 200
    data = response.json()
    assert "version" in data
    assert "pipeline_running" in data


def test_dashboard_page(client):
    response = client.get("/")
    assert response.status_code == 200
    assert "Dashboard" in response.text


def test_dashboard_title_is_sensor_name(client, settings):
    settings.SENSOR_NAME = "HCRO North"
    assert '<span class="avg-title">HCRO North</span>' in client.get("/").text
    settings.SENSOR_NAME = None
    settings.HOSTNAME = "rfnano"
    assert '<span class="avg-title">rfnano</span>' in client.get("/").text


def test_captures_page(client):
    response = client.get("/captures")
    assert response.status_code == 200
    assert "Captures" in response.text


def test_captures_list_returns_json(client):
    response = client.get("/captures/list")
    assert response.status_code == 200
    assert isinstance(response.json(), list)


class TestCapturesPSD:
    def test_psd_missing_file(self, client):
        resp = client.get("/captures/psd/nonexistent.sc16")
        assert resp.status_code == 404

    def test_psd_path_traversal(self, client):
        resp = client.get("/captures/psd/../../../etc/passwd")
        # FastAPI normalizes ../  so this is either 400 (validation) or 404 (route)
        assert resp.status_code in (400, 404)

    def test_psd_returns_data(self, client, settings, tmp_path):
        # Create a mock .npz file in the storage path
        from pathlib import Path

        import numpy as np

        storage = Path(settings.STORAGE_PATH)
        storage.mkdir(parents=True, exist_ok=True)

        grid = np.random.uniform(-100, -60, (100, 64)).astype(np.float32)
        freq_axis = np.linspace(-500000, 500000, 64)
        npz_path = storage / "test-capture.npz"
        np.savez_compressed(
            npz_path,
            grid=grid,
            freq_axis=freq_axis,
            time_resolution_s=np.float64(0.001),
            center_freq_hz=np.int64(915000000),
            bandwidth_hz=np.int64(1000000),
        )
        # Also create the .sc16 so the capture shows up
        (storage / "test-capture.sc16").write_bytes(b"\x00" * 100)

        resp = client.get("/captures/psd/test-capture.sc16?start=0&count=50")
        assert resp.status_code == 200
        data = resp.json()
        assert data["total_rows"] == 100
        assert data["count"] == 50
        assert data["start"] == 0
        assert len(data["grid"]) == 50
        assert len(data["freq_axis"]) > 0
        assert data["center_freq_hz"] == 915000000
        # Global colour range spans the whole grid (not just the returned page),
        # so the lazy-loading client keeps stable colours across pages.
        assert data["grid_min"] == pytest.approx(float(grid.min()), abs=1e-3)
        assert data["grid_max"] == pytest.approx(float(grid.max()), abs=1e-3)
        # No calibration baked into this capture → null (viewer falls back to dBFS)
        assert data["cal_offset_db"] is None

        # Cleanup
        npz_path.unlink(missing_ok=True)
        (storage / "test-capture.sc16").unlink(missing_ok=True)

    def test_psd_returns_baked_cal_offset(self, client, settings):
        # A capture recorded under calibration bakes cal_offset_db into the
        # .npz; the endpoint surfaces it so the viewer can render dBm/Hz.
        from pathlib import Path

        import numpy as np

        storage = Path(settings.STORAGE_PATH)
        storage.mkdir(parents=True, exist_ok=True)

        grid = np.random.uniform(-100, -60, (20, 32)).astype(np.float32)
        npz_path = storage / "cal-capture.npz"
        np.savez_compressed(
            npz_path,
            grid=grid,
            freq_axis=np.linspace(-500000, 500000, 32),
            time_resolution_s=np.float64(0.001),
            center_freq_hz=np.int64(915000000),
            bandwidth_hz=np.int64(1000000),
            cal_offset_db=np.float64(-107.5),
        )
        (storage / "cal-capture.sc16").write_bytes(b"\x00" * 100)

        resp = client.get("/captures/psd/cal-capture.sc16?start=0&count=20")
        assert resp.status_code == 200
        assert resp.json()["cal_offset_db"] == pytest.approx(-107.5)

        npz_path.unlink(missing_ok=True)
        (storage / "cal-capture.sc16").unlink(missing_ok=True)

    def test_psd_pagination(self, client, settings):
        from pathlib import Path

        import numpy as np

        storage = Path(settings.STORAGE_PATH)
        storage.mkdir(parents=True, exist_ok=True)

        grid = np.random.uniform(-100, -60, (200, 32)).astype(np.float32)
        freq_axis = np.linspace(-500000, 500000, 32)
        npz_path = storage / "page-test.npz"
        np.savez_compressed(
            npz_path,
            grid=grid,
            freq_axis=freq_axis,
            time_resolution_s=np.float64(0.001),
            center_freq_hz=np.int64(915000000),
            bandwidth_hz=np.int64(1000000),
        )

        # Page 2
        resp = client.get("/captures/psd/page-test.npz?start=100&count=50")
        assert resp.status_code == 200
        data = resp.json()
        assert data["start"] == 100
        assert data["count"] == 50
        assert data["total_rows"] == 200

        npz_path.unlink(missing_ok=True)

    def test_captures_list_has_psd_field(self, client, settings):
        from pathlib import Path

        import numpy as np

        storage = Path(settings.STORAGE_PATH)
        storage.mkdir(parents=True, exist_ok=True)

        # Create .sc16 without .npz
        (storage / "no-psd.sc16").write_bytes(b"\x00" * 10)
        # Create .sc16 with .npz
        (storage / "with-psd.sc16").write_bytes(b"\x00" * 10)
        np.savez_compressed(
            storage / "with-psd.npz",
            grid=np.zeros((10, 8)),
            freq_axis=np.zeros(8),
            time_resolution_s=np.float64(0.001),
            center_freq_hz=np.int64(915000000),
            bandwidth_hz=np.int64(1000000),
        )

        resp = client.get("/captures/list")
        captures = resp.json()
        by_name = {c["filename"]: c for c in captures}

        if "no-psd.sc16" in by_name:
            assert by_name["no-psd.sc16"]["has_psd"] is False
        if "with-psd.sc16" in by_name:
            assert by_name["with-psd.sc16"]["has_psd"] is True

        # Cleanup
        (storage / "no-psd.sc16").unlink(missing_ok=True)
        (storage / "with-psd.sc16").unlink(missing_ok=True)
        (storage / "with-psd.npz").unlink(missing_ok=True)


def test_config_page(client):
    response = client.get("/config")
    assert response.status_code == 200
    assert "Configuration" in response.text


def test_detections_page(client):
    response = client.get("/detections")
    assert response.status_code == 200
    assert '<h1 class="fleet-page-title">Detections</h1>' in response.text


def test_history_redirects_to_detections(client):
    response = client.get("/history", follow_redirects=False)
    assert response.status_code in (301, 308)
    assert response.headers["location"] == "/detections"


# -- Config apply tests --


class TestConfigApply:
    def test_apply_gain(self, client_with_processor):
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"gain": "50"})
        assert resp.status_code == 200
        assert "GAIN" in resp.json()["changed"]
        assert settings.GAIN == 50
        processor.reconfigure.assert_called_once()

    def test_apply_no_changes(self, client_with_processor):
        client, settings, _ = client_with_processor
        resp = client.post("/config/apply", json={"gain": str(settings.GAIN)})
        assert resp.status_code == 200
        assert resp.json()["changed"] == []

    def test_apply_num_fft_bins_valid(self, client_with_processor):
        client, settings, processor = client_with_processor
        for bins in [256, 512, 1024, 2048, 4096, 8192]:
            resp = client.post("/config/apply", json={"num_fft_bins": str(bins)})
            assert resp.status_code == 200
            assert bins == settings.NUM_FFT_BINS

    def test_apply_attribution_decoders_is_live_and_normalized(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)  # the apply writes .env in the working directory
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"attribution_decoders": " SSM,rtl433 "})
        assert resp.status_code == 200
        assert settings.ATTRIBUTION_DECODERS == "ssm,rtl433"
        processor.reconfigure.assert_not_called()  # the worker reads it per burst

    def test_apply_attribution_decoders_all_off(self, client_with_processor, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)  # the apply writes .env in the working directory
        client, settings, _ = client_with_processor
        resp = client.post("/config/apply", json={"attribution_decoders": ""})
        assert resp.status_code == 200
        assert settings.ATTRIBUTION_DECODERS == ""

    def test_apply_attribution_decoders_rejects_unknown_names(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)  # the apply writes .env in the working directory
        client, settings, _ = client_with_processor
        before = settings.ATTRIBUTION_DECODERS
        resp = client.post("/config/apply", json={"attribution_decoders": "ssm,bogus"})
        assert resp.status_code == 400
        assert "bogus" in resp.json()["detail"]
        assert before == settings.ATTRIBUTION_DECODERS

    def test_apply_annotation_decoders_is_live_normalized_and_checked(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)  # the apply writes .env in the working directory
        client, settings, processor = client_with_processor
        assert settings.ZMS_ANNOTATION_DECODERS == "silverspring,rfid"
        resp = client.post("/config/apply", json={"zms_annotation_decoders": " RFID,ssm "})
        assert resp.status_code == 200
        assert settings.ZMS_ANNOTATION_DECODERS == "ssm,rfid"
        processor.reconfigure.assert_not_called()  # the sender reads it per burst
        resp = client.post("/config/apply", json={"zms_annotation_decoders": "rfid,bogus"})
        assert resp.status_code == 400 and "bogus" in resp.json()["detail"]
        assert settings.ZMS_ANNOTATION_DECODERS == "ssm,rfid"

    def test_apply_annotation_metric_id_is_live_and_empty_clears_it(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)  # the apply writes .env in the working directory
        client, settings, processor = client_with_processor
        assert settings.ZMS_ANNOTATION_METRIC_ID is None
        resp = client.post("/config/apply", json={"zms_annotation_metric_id": " m-1 "})
        assert resp.status_code == 200
        assert settings.ZMS_ANNOTATION_METRIC_ID == "m-1"
        processor.reconfigure.assert_not_called()  # the sender reads it per batch
        resp = client.post("/config/apply", json={"zms_annotation_metric_id": ""})
        assert resp.status_code == 200
        assert settings.ZMS_ANNOTATION_METRIC_ID is None

    def test_apply_interference_threshold_is_live_and_clearable(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)  # the apply writes .env in the working directory
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"zms_interference_threshold_db": "-55"})
        assert resp.status_code == 200
        assert settings.ZMS_INTERFERENCE_THRESHOLD_DB == -55.0
        processor.reconfigure.assert_not_called()  # read for every window
        resp = client.post("/config/apply", json={"zms_interference_threshold_db": ""})
        assert resp.status_code == 200
        assert settings.ZMS_INTERFERENCE_THRESHOLD_DB is None

    def test_config_page_shows_the_interference_threshold(self, client_with_processor):
        client, settings, _ = client_with_processor
        object.__setattr__(settings, "ZMS_INTERFERENCE_THRESHOLD_DB", -55.0)
        html = client.get("/config").text
        assert 'name="zms_interference_threshold_db" value="-55.0"' in html

    def test_config_page_lists_the_decoders_with_their_state(self, client_with_processor):
        client, settings, _ = client_with_processor
        object.__setattr__(settings, "ATTRIBUTION_DECODERS", "ssm,silverspring")
        html = client.get("/config").text
        for name in ("ssm", "silverspring", "ssnmesh", "rtl433"):
            assert f'data-decoder="{name}"' in html
        assert 'data-decoder="ssm" checked' in html
        assert 'data-decoder="ssnmesh" checked' not in html

    def test_apply_num_fft_bins_invalid(self, client_with_processor):
        client, settings, _ = client_with_processor
        original = settings.NUM_FFT_BINS
        resp = client.post("/config/apply", json={"num_fft_bins": "300"})
        assert resp.status_code == 400
        assert original == settings.NUM_FFT_BINS  # unchanged

    def test_apply_bandwidth_rejects_rates_the_receiver_cannot_do(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        """ "0.25" typed as MHz reaches the route as 0, which crashed the
        receiver loop; an RTL-SDR also has a hole between 300 and 900 kHz."""
        monkeypatch.chdir(tmp_path)
        client, settings, processor = client_with_processor
        original = settings.BANDWIDTH
        resp = client.post("/config/apply", json={"bandwidth": "0"})
        assert resp.status_code == 400 and "in Hz" in resp.json()["detail"]
        monkeypatch.setattr(settings, "RECEIVER", "rtlsdr")
        resp = client.post("/config/apply", json={"bandwidth": "500000"})
        assert resp.status_code == 400 and "225001-300000" in resp.json()["detail"]
        assert original == settings.BANDWIDTH
        processor.reconfigure.assert_not_called()
        resp = client.post("/config/apply", json={"bandwidth": "250000"})
        assert resp.status_code == 200 and settings.BANDWIDTH == 250_000

    def test_apply_psd_backend_reconfigures(self, client_with_processor, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)  # apply persists to ./.env; keep it out of the repo
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"psd_backend": "cuda"})
        assert resp.status_code == 200
        assert settings.PSD_BACKEND == "cuda"
        processor.reconfigure.assert_called_once()
        assert "RFOBS_PSD_BACKEND=cuda" in (tmp_path / ".env").read_text()

    def test_apply_priority_settings(self, client_with_processor, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
        client, settings, processor = client_with_processor
        body = {
            "priority_min_sec": "5",
            "priority_excess_db": "12",
            "priority_span_sec": "30",
            "priority_share": "0.3",
        }
        resp = client.post("/config/apply", json=body)
        assert resp.status_code == 200
        assert (
            settings.PRIORITY_MIN_SEC,
            settings.PRIORITY_EXCESS_DB,
            settings.PRIORITY_SPAN_SEC,
            settings.PRIORITY_SHARE,
        ) == (5.0, 12.0, 30.0, 0.3)
        processor.reconfigure.assert_not_called()  # read at each finalize

    @pytest.mark.parametrize(
        "body", [{"priority_share": "1.5"}, {"priority_share": "-0.1"}, {"priority_min_sec": "-1"}]
    )
    def test_apply_priority_settings_out_of_range(
        self, client_with_processor, monkeypatch, tmp_path, body
    ):
        monkeypatch.chdir(tmp_path)
        client, settings, _ = client_with_processor
        resp = client.post("/config/apply", json=body)
        assert resp.status_code == 400
        assert (settings.PRIORITY_SHARE, settings.PRIORITY_MIN_SEC) == (0.5, 2.0)

    def test_apply_psd_backend_invalid(self, client_with_processor, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"psd_backend": "opencl"})
        assert resp.status_code == 400
        assert settings.PSD_BACKEND == "cpu"  # unchanged
        processor.reconfigure.assert_not_called()

    def test_config_page_has_the_psd_compute_select(self, client_with_processor):
        client, _, _ = client_with_processor
        html = client.get("/config").text
        assert 'name="psd_backend"' in html
        assert 'value="cuda"' in html

    def test_apply_fleet_settings_needs_restart_and_no_reconfigure(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)  # the apply writes .env in the working directory
        client, settings, processor = client_with_processor
        resp = client.post(
            "/config/apply",
            json={"fleet_enabled": True, "fleet_port": "8081", "fleet_mdns": False},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["restart_needed"] is True
        assert set(body["changed"]) == {"FLEET_ENABLED", "FLEET_PORT", "FLEET_MDNS"}
        # In memory too: /api/restart builds its URLs from these.
        assert settings.FLEET_ENABLED is True
        assert settings.FLEET_PORT == 8081
        assert settings.FLEET_MDNS is False
        processor.reconfigure.assert_not_called()
        env = (tmp_path / ".env").read_text().splitlines()
        assert "RFOBS_FLEET_ENABLED=true" in env
        assert "RFOBS_FLEET_PORT=8081" in env

    def test_apply_without_fleet_change_has_no_restart_needed(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)
        client, settings, _ = client_with_processor
        resp = client.post(
            "/config/apply",
            json={"gain": "50", "fleet_enabled": False, "fleet_port": str(settings.FLEET_PORT)},
        )
        assert resp.status_code == 200
        assert "restart_needed" not in resp.json()

    def test_apply_fleet_port_out_of_range_is_rejected(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)
        client, settings, _ = client_with_processor
        for bad in ("0", "70000", "abc"):
            resp = client.post("/config/apply", json={"fleet_port": bad})
            assert resp.status_code == 400, bad
        assert settings.FLEET_PORT == 80
        assert not (tmp_path / ".env").exists()

    def test_apply_fleet_port_clashing_with_the_sensor_page_is_rejected(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        monkeypatch.chdir(tmp_path)
        client, settings, _ = client_with_processor
        settings.WEB_PORT = 8080
        resp = client.post("/config/apply", json={"fleet_enabled": True, "fleet_port": "8080"})
        assert resp.status_code == 400
        assert "same as the sensor web port 8080" in resp.json()["detail"]
        assert (settings.FLEET_ENABLED, settings.FLEET_PORT) == (False, 80)
        assert not (tmp_path / ".env").exists()

        # Turning it on with only the port already stored clashes too.
        settings.FLEET_PORT = 8080
        resp = client.post("/config/apply", json={"fleet_enabled": True})
        assert resp.status_code == 400
        assert settings.FLEET_ENABLED is False

        # Off, the port is just stored; on 80 the sensor page moves aside.
        resp = client.post("/config/apply", json={"fleet_enabled": False, "fleet_port": "8080"})
        assert resp.status_code == 200
        settings.WEB_PORT = 80
        resp = client.post("/config/apply", json={"fleet_enabled": True, "fleet_port": "80"})
        assert resp.status_code == 200

    def test_config_page_has_the_fleet_group(self, client_with_processor):
        client, _, _ = client_with_processor
        html = client.get("/config").text
        assert 'name="fleet_enabled"' in html
        assert 'name="fleet_port"' in html
        assert 'id="fleet-state"' in html
        assert 'id="fleet-restart-btn"' in html
        assert "/api/restart" in html

    def test_apply_bandwidth_triggers_reconfigure(self, client_with_processor):
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"bandwidth": "28000000"})
        assert resp.status_code == 200
        assert settings.BANDWIDTH == 28_000_000
        processor.reconfigure.assert_called_once()

    def test_apply_fft_bins_triggers_reconfigure(self, client_with_processor):
        client, settings, processor = client_with_processor
        # Post a value different from the default (2048) so it's a real change.
        resp = client.post("/config/apply", json={"num_fft_bins": "1024"})
        assert resp.status_code == 200
        processor.reconfigure.assert_called_once()

    def test_apply_frequency_triggers_reconfigure(self, client_with_processor):
        client, settings, processor = client_with_processor
        del processor.retune  # a processor without retune() takes the reconfigure path
        resp = client.post("/config/apply", json={"frequency_start": "900000000"})
        assert resp.status_code == 200
        assert settings.FREQUENCY_START == 900_000_000
        processor.reconfigure.assert_called_once()

    def test_apply_burst_threshold_triggers_reconfigure(self, client_with_processor):
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"burst_threshold_high_db": "15.0"})
        assert resp.status_code == 200
        assert settings.BURST_THRESHOLD_HIGH_DB == 15.0
        processor.reconfigure.assert_called_once()

    def test_apply_storage_no_reconfigure(self, client_with_processor):
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"archive_max_gb": "100"})
        assert resp.status_code == 200
        assert settings.ARCHIVE_MAX_GB == 100.0
        processor.reconfigure.assert_not_called()

    def test_apply_history_days_sets_db_retention(
        self, client_with_processor, monkeypatch, tmp_path
    ):
        # The form field named history_days is the PSD retention control; it
        # must land on the setting the cleanup loop reads, not the dead
        # HISTORY_DAYS, and must survive a restart.
        monkeypatch.chdir(tmp_path)
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"history_days": "30"})
        assert resp.status_code == 200
        assert settings.DB_RETENTION_DAYS == 30
        processor.reconfigure.assert_not_called()
        assert "RFOBS_DB_RETENTION_DAYS=30" in (tmp_path / ".env").read_text()

    def test_apply_trigger_continuous_bool(self, client_with_processor):
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"trigger_continuous": True})
        assert resp.status_code == 200
        assert settings.TRIGGER_CONTINUOUS is True
        # Read live each chunk -> no pipeline reconfigure needed.
        processor.reconfigure.assert_not_called()
        # Turning it back off is honored (real boolean, not truthy string).
        resp = client.post("/config/apply", json={"trigger_continuous": False})
        assert resp.status_code == 200
        assert settings.TRIGGER_CONTINUOUS is False

    def test_apply_recording_ram_buffer_bool(self, client_with_processor):
        client, settings, _ = client_with_processor
        resp = client.post("/config/apply", json={"recording_ram_buffer": True})
        assert resp.status_code == 200
        assert settings.RECORDING_RAM_BUFFER is True

    def test_apply_inverted_scale_rejected(self, client_with_processor):
        # Min above Max is degenerate: the dashboard would silently drop the
        # pins and auto-scale. Reject it so the user sees the mistake.
        client, settings, _ = client_with_processor
        resp = client.post(
            "/config/apply",
            json={"psd_scale_min_db": "-65", "psd_scale_max_db": "-100"},
        )
        assert resp.status_code == 400
        # Nothing was mutated.
        assert settings.PSD_SCALE_MIN_DB is None
        assert settings.PSD_SCALE_MAX_DB is None

    def test_apply_equal_scale_rejected(self, client_with_processor):
        client, settings, _ = client_with_processor
        resp = client.post(
            "/config/apply",
            json={"psd_scale_min_db": "-80", "psd_scale_max_db": "-80"},
        )
        assert resp.status_code == 400
        assert settings.PSD_SCALE_MIN_DB is None
        assert settings.PSD_SCALE_MAX_DB is None

    def test_apply_valid_scale_accepted(self, client_with_processor):
        client, settings, _ = client_with_processor
        resp = client.post(
            "/config/apply",
            json={"psd_scale_min_db": "-100", "psd_scale_max_db": "-65"},
        )
        assert resp.status_code == 200
        assert settings.PSD_SCALE_MIN_DB == -100.0
        assert settings.PSD_SCALE_MAX_DB == -65.0

    def test_apply_scale_validates_against_stored_bound(self, client_with_processor):
        # Only one bound submitted: it must be validated against the bound
        # already stored, not just co-submitted values.
        client, settings, _ = client_with_processor
        object.__setattr__(settings, "PSD_SCALE_MAX_DB", -70.0)
        resp = client.post("/config/apply", json={"psd_scale_min_db": "-60"})
        assert resp.status_code == 400
        assert settings.PSD_SCALE_MIN_DB is None  # rejected, not applied

    def test_apply_clearing_one_bound_skips_scale_check(self, client_with_processor):
        # Clearing a bound (empty -> None -> auto) can never be inverted.
        client, settings, _ = client_with_processor
        object.__setattr__(settings, "PSD_SCALE_MIN_DB", -100.0)
        object.__setattr__(settings, "PSD_SCALE_MAX_DB", -65.0)
        resp = client.post("/config/apply", json={"psd_scale_max_db": ""})
        assert resp.status_code == 200
        assert settings.PSD_SCALE_MAX_DB is None

    def test_apply_recording_max_sec_no_reconfigure(self, client_with_processor):
        client, settings, processor = client_with_processor
        resp = client.post("/config/apply", json={"recording_max_sec": "12.5"})
        assert resp.status_code == 200
        assert settings.RECORDING_MAX_SEC == 12.5
        processor.reconfigure.assert_not_called()

    def test_apply_trigger_pre_sec_triggers_reconfigure(self, client_with_processor):
        client, settings, processor = client_with_processor
        # Pre-trigger buffer is rebuilt in _recompute_chunk_params, so a change
        # must reconfigure the pipeline.
        resp = client.post("/config/apply", json={"trigger_pre_sec": "2.0"})
        assert resp.status_code == 200
        assert settings.TRIGGER_PRE_SEC == 2.0
        processor.reconfigure.assert_called_once()

    def test_apply_trigger_hysteresis(self, client_with_processor):
        client, settings, _ = client_with_processor
        resp = client.post("/config/apply", json={"trigger_hysteresis": "5"})
        assert resp.status_code == 200
        assert settings.TRIGGER_HYSTERESIS == 5

    def test_apply_invalid_json(self, client):
        resp = client.post(
            "/config/apply",
            content=b"not json",
            headers={"Content-Type": "application/json"},
        )
        assert resp.status_code == 400

    def test_apply_invalid_value(self, client_with_processor):
        client, _, _ = client_with_processor
        resp = client.post("/config/apply", json={"gain": "not_a_number"})
        assert resp.status_code == 400

    def test_config_page_shows_fft_dropdown(self, client):
        resp = client.get("/config")
        assert resp.status_code == 200
        assert "<select" in resp.text
        assert "num_fft_bins" in resp.text
        for n in [256, 512, 1024, 2048, 4096, 8192]:
            assert f'value="{n}"' in resp.text

    def test_apply_display_settings(self, client_with_processor):
        client, settings, processor = client_with_processor
        resp = client.post(
            "/config/apply",
            json={
                "cal_offset_db": "-107.5",
                "psd_scale_min_db": "-160",
                "psd_scale_max_db": "-80",
            },
        )
        assert resp.status_code == 200
        assert settings.CAL_OFFSET_DB == -107.5
        assert settings.PSD_SCALE_MIN_DB == -160.0
        assert settings.PSD_SCALE_MAX_DB == -80.0
        # Display-only settings must not bounce the pipeline
        processor.reconfigure.assert_not_called()

    def test_apply_display_settings_clear(self, client_with_processor):
        client, settings, _ = client_with_processor
        object.__setattr__(settings, "CAL_OFFSET_DB", -100.0)
        object.__setattr__(settings, "PSD_SCALE_MIN_DB", -150.0)
        resp = client.post(
            "/config/apply",
            json={"cal_offset_db": "", "psd_scale_min_db": ""},
        )
        assert resp.status_code == 200
        assert settings.CAL_OFFSET_DB is None
        assert settings.PSD_SCALE_MIN_DB is None

    def test_apply_cal_offset_zero_is_kept(self, client_with_processor):
        # 0.0 is a meaningful calibration value (display switches to dBm/Hz),
        # distinct from None (uncalibrated dBFS).
        client, settings, _ = client_with_processor
        resp = client.post("/config/apply", json={"cal_offset_db": "0"})
        assert resp.status_code == 200
        assert settings.CAL_OFFSET_DB == 0.0

    def test_config_page_shows_display_card(self, client):
        resp = client.get("/config")
        assert resp.status_code == 200
        assert "cal_offset_db" in resp.text
        assert "psd_scale_min_db" in resp.text
        assert "psd_scale_max_db" in resp.text


# -- Recording API tests --


class TestRecordingAPI:
    def test_recording_status_idle(self, client_with_processor):
        client, _, processor = client_with_processor
        processor.recording_status.return_value = {
            "state": "idle",
            "file": None,
            "bytes": 0,
            "duration_sec": 0,
            "dropped_chunks": 0,
        }
        resp = client.get("/api/recording/status")
        assert resp.status_code == 200
        data = resp.json()
        assert data["state"] == "idle"
        assert data["bytes"] == 0
        assert data["dropped_chunks"] == 0

    def test_recording_start(self, client_with_processor):
        client, _, processor = client_with_processor
        processor.recording_status.return_value = {
            "state": "recording",
            "file": "test.sc16",
            "bytes": 0,
            "duration_sec": 0,
            "dropped_chunks": 0,
        }
        resp = client.post("/api/recording/start")
        assert resp.status_code == 200
        processor.start_recording.assert_called_once()
        assert resp.json()["state"] == "recording"

    def test_recording_start_returns_file(self, client_with_processor):
        client, _, processor = client_with_processor
        processor.recording_status.return_value = {
            "state": "recording",
            "file": "322750B-ubuntu-20260418T120000.sc16",
            "bytes": 0,
            "duration_sec": 0,
            "dropped_chunks": 0,
        }
        resp = client.post("/api/recording/start")
        data = resp.json()
        assert data["file"] is not None
        assert data["file"].endswith(".sc16")

    def test_recording_arm(self, client_with_processor, monkeypatch):
        from rfobserver.web.routes import api as api_mod

        persisted = []
        monkeypatch.setattr(api_mod, "_persist_settings", lambda s: persisted.append(True))
        client, _, processor = client_with_processor
        processor.recording_status.return_value = {
            "state": "armed",
            "file": None,
            "bytes": 0,
            "duration_sec": 0,
            "dropped_chunks": 0,
        }
        resp = client.post("/api/recording/arm")
        assert resp.status_code == 200
        processor.arm_trigger.assert_called_once()
        assert resp.json()["state"] == "armed"
        assert persisted == [True]  # the arm state survives a restart

    def test_recording_disarm(self, client_with_processor, monkeypatch):
        from rfobserver.web.routes import api as api_mod

        persisted = []
        monkeypatch.setattr(api_mod, "_persist_settings", lambda s: persisted.append(True))
        client, _, processor = client_with_processor
        processor.recording_status.return_value = {
            "state": "recording",
            "armed": False,
            "file": "x.sc16",
            "bytes": 4,
            "duration_sec": 1.0,
            "dropped_chunks": 0,
        }
        resp = client.post("/api/recording/disarm")
        assert resp.status_code == 200
        processor.disarm_trigger.assert_called_once()
        processor.stop_recording.assert_not_called()  # the capture keeps running
        assert resp.json()["state"] == "recording"
        assert persisted == [True]

    def test_recording_stop(self, client_with_processor):
        client, _, processor = client_with_processor
        processor.recording_status.return_value = {
            "state": "idle",
            "file": None,
            "bytes": 0,
            "duration_sec": 0,
            "dropped_chunks": 0,
        }
        resp = client.post("/api/recording/stop")
        assert resp.status_code == 200
        processor.stop_recording.assert_called_once()
        assert resp.json()["state"] == "idle"

    def test_recording_stop_from_armed(self, client_with_processor):
        """Stop only ever stops a capture; the processor decides the arm state."""
        client, _, processor = client_with_processor
        processor.recording_status.return_value = {
            "state": "idle",
            "file": None,
            "bytes": 0,
            "duration_sec": 0,
            "dropped_chunks": 0,
        }
        resp = client.post("/api/recording/stop")
        assert resp.status_code == 200
        processor.stop_recording.assert_called_once()

    def test_recording_status_all_fields(self, client_with_processor):
        client, _, processor = client_with_processor
        processor.recording_status.return_value = {
            "state": "recording",
            "file": "test-capture.sc16",
            "bytes": 1048576,
            "duration_sec": 2.5,
            "dropped_chunks": 3,
        }
        resp = client.get("/api/recording/status")
        data = resp.json()
        assert data["state"] == "recording"
        assert data["file"] == "test-capture.sc16"
        assert data["bytes"] == 1048576
        assert data["duration_sec"] == 2.5
        assert data["dropped_chunks"] == 3

    def test_recording_status_no_processor(self, client):
        """Status without processor returns idle defaults."""
        resp = client.get("/api/recording/status")
        assert resp.status_code == 200
        data = resp.json()
        assert data["state"] == "idle"

    def test_recording_start_no_processor(self, client):
        """Start without processor returns idle."""
        resp = client.post("/api/recording/start")
        assert resp.status_code == 200
        assert resp.json()["state"] == "idle"

    def test_recording_dashboard_has_controls(self, client):
        """Live page should have record/arm/stop buttons."""
        resp = client.get("/live/")
        assert resp.status_code == 200
        assert "rec-btn" in resp.text
        assert "arm-btn" in resp.text
        assert "stop-btn" in resp.text


# -- Storage path tests --


class TestStoragePath:
    def test_set_path_valid(self, client_with_processor, tmp_path):
        client, settings, _ = client_with_processor
        new_path = str(tmp_path / "captures")
        resp = client.post("/api/storage/set-path", json={"path": new_path})
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "ok"
        assert data["path"] == new_path
        assert new_path == settings.STORAGE_PATH
        # Directory should have been created
        from pathlib import Path

        assert Path(new_path).is_dir()

    def test_set_path_creates_nested_dirs(self, client_with_processor, tmp_path):
        client, settings, _ = client_with_processor
        new_path = str(tmp_path / "a" / "b" / "c" / "captures")
        resp = client.post("/api/storage/set-path", json={"path": new_path})
        assert resp.status_code == 200
        from pathlib import Path

        assert Path(new_path).is_dir()

    def test_set_path_empty_rejected(self, client_with_processor):
        client, _, _ = client_with_processor
        resp = client.post("/api/storage/set-path", json={"path": ""})
        assert resp.status_code == 400

    def test_set_path_no_write_access(self, client_with_processor):
        client, _, _ = client_with_processor
        resp = client.post("/api/storage/set-path", json={"path": "/root/nope"})
        assert resp.status_code == 400

    def test_set_path_updates_processor_storage(self, client_with_processor, tmp_path):
        client, _, processor = client_with_processor
        from pathlib import Path
        from unittest.mock import MagicMock

        mock_storage = MagicMock()
        processor._storage = mock_storage
        new_path = str(tmp_path / "new_storage")
        resp = client.post("/api/storage/set-path", json={"path": new_path})
        assert resp.status_code == 200
        # Re-points auto/ and manual/ too and re-indexes, not just the root.
        mock_storage.set_storage_path.assert_called_once_with(Path(new_path))

    def test_set_path_reindexes_the_real_storage(self, client_with_processor, tmp_path):
        from rfobserver.storage.local import LocalStorage

        client, _, processor = client_with_processor
        old = LocalStorage(str(tmp_path / "old"), max_gb=1.0)
        new_root = tmp_path / "new_storage"
        (new_root / "auto").mkdir(parents=True)
        (new_root / "auto" / "x.sc16").write_bytes(b"\0" * 100)
        processor._storage = old
        resp = client.post("/api/storage/set-path", json={"path": str(new_root)})
        assert resp.status_code == 200
        assert old.auto_dir == new_root / "auto"
        assert old.capture_count() == 1 and old.get_usage_bytes() == 100

    def test_config_page_shows_storage_path(self, client):
        resp = client.get("/config")
        assert resp.status_code == 200
        assert "storage-path" in resp.text
        assert "set-path-btn" in resp.text


# -- ZMS API tests --


class TestZmsAPI:
    def test_zms_status_no_processor(self, client):
        resp = client.get("/api/zms/status")
        assert resp.status_code == 200
        data = resp.json()
        assert data["enabled"] is False
        assert "connected" in data

    def test_zms_status_lists_missing_fields(self, client):
        # The Config page shows why ZMS cannot be enabled.
        data = client.get("/api/zms/status").json()
        assert "RFOBS_ZMS_METRIC_ID" in data["missing"]

    def test_zms_status_with_processor(self, client_with_processor):
        client, _, processor = client_with_processor
        processor._zms_monitor = None
        resp = client.get("/api/zms/status")
        assert resp.status_code == 200
        assert resp.json()["enabled"] is False

    def test_zms_enable_incomplete_settings(self, client_with_processor):
        client, settings, _ = client_with_processor
        resp = client.post("/api/zms/enable")
        assert resp.status_code == 200
        # Settings incomplete (no ZMS fields set), should error and say what
        assert resp.json()["status"] == "error"
        assert "RFOBS_ZMS_METRIC_ID" in resp.json()["detail"]

    def test_zms_disable(self, client_with_processor):
        client, _, processor = client_with_processor
        processor._zms_monitor = None
        resp = client.post("/api/zms/disable")
        assert resp.status_code == 200
        assert resp.json()["status"] == "disabled"

    def test_config_page_shows_zms_section(self, client):
        resp = client.get("/config")
        assert resp.status_code == 200
        assert "OpenZMS" in resp.text
        assert "zms-toggle" in resp.text
        assert "zms-zmc" in resp.text
        assert 'name="zms_metric_id"' in resp.text

    def test_apply_zms_fields(self, client_with_processor):
        client, settings, _ = client_with_processor
        resp = client.post(
            "/config/apply",
            json={
                "zms_zmc_http": "http://zmc.test",
                "zms_monitor_id": "mon-1",
                "zms_metric_id": "met-1",
            },
        )
        assert resp.status_code == 200
        changed = resp.json()["changed"]
        assert "ZMS_ZMC_HTTP" in changed
        assert "ZMS_MONITOR_ID" in changed
        assert "ZMS_METRIC_ID" in changed


# -- Detections fragment (SDR capture-context filtering) --


async def _detections_app_with_rows(settings, db_path):
    """Build an app with a connected DB holding two distinct-config detections."""
    from datetime import datetime

    from rfobserver.storage.database import SensorDatabase

    app = create_app(settings)
    database = SensorDatabase(db_path)
    await database.connect()
    app.state.database = database

    common = dict(
        start_time=datetime(2026, 1, 1),
        stop_time=datetime(2026, 1, 1, 0, 0, 1),
        center_freq_hz=915e6,
        bandwidth_hz=1e6,
        peak_power_db=-30.0,
        duration_ms=10.0,
        detection_timestamp=datetime(2026, 1, 1),
        sample_rate_hz=56e6,
        gain_db=40.0,
    )
    await database.insert_detection(burst_id="at915", sdr_center_freq_hz=915e6, **common)
    await database.insert_detection(burst_id="at2437", sdr_center_freq_hz=2437e6, **common)
    return app, database


async def test_detections_fragment_has_capture_column(settings, tmp_path):
    import httpx

    app, database = await _detections_app_with_rows(settings, str(tmp_path / "d.db"))
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            resp = await ac.get("/api/detections")
        assert resp.status_code == 200
        # Compact capture-context label rendered for each detection.
        assert "915.0 MHz / 56 MHz / 40 dB" in resp.text
        assert "2437.0 MHz / 56 MHz / 40 dB" in resp.text
    finally:
        await database.close()


async def test_detections_json_returns_rows(settings, tmp_path):
    import httpx

    app, database = await _detections_app_with_rows(settings, str(tmp_path / "d.db"))
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            resp = await ac.get("/api/detections.json")
        assert resp.status_code == 200
        body = resp.json()
        assert "detections" in body
        assert isinstance(body["detections"], list)
        assert len(body["detections"]) == 2
        d = body["detections"][0]
        # Fields the OTA validator matches on must be present.
        for key in ("center_freq_hz", "bandwidth_hz", "duration_ms", "peak_power_db"):
            assert key in d, key
        centers = {round(row["center_freq_hz"]) for row in body["detections"]}
        assert centers == {round(915e6)}  # both seeded rows are at 915 MHz burst center
    finally:
        await database.close()


async def test_detections_fragment_filters_by_sdr_center(settings, tmp_path):
    import httpx

    app, database = await _detections_app_with_rows(settings, str(tmp_path / "d.db"))
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            resp = await ac.get("/api/detections?sdr_center=915000000")
        assert resp.status_code == 200
        assert "915.0 MHz" in resp.text
        # The 2437 MHz capture is filtered out.
        assert "2437.0 MHz" not in resp.text
    finally:
        await database.close()


async def test_detections_fragment_empty_filter_is_unfiltered(settings, tmp_path):
    # The 'All' option submits an empty string; it must not 422 or filter.
    import httpx

    app, database = await _detections_app_with_rows(settings, str(tmp_path / "d.db"))
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            resp = await ac.get("/api/detections?sdr_center=&sample_rate=&gain=")
        assert resp.status_code == 200
        assert "915.0 MHz" in resp.text
        assert "2437.0 MHz" in resp.text
    finally:
        await database.close()


async def _histogram_app(settings, db_path, durations):
    from datetime import datetime

    from rfobserver.storage.database import SensorDatabase

    app = create_app(settings)
    database = SensorDatabase(db_path)
    await database.connect()
    app.state.database = database
    common = dict(
        start_time=datetime(2026, 1, 1),
        stop_time=datetime(2026, 1, 1, 0, 0, 1),
        center_freq_hz=915e6,
        bandwidth_hz=1e6,
        peak_power_db=-30.0,
        detection_timestamp=datetime(2026, 1, 1),
        sdr_center_freq_hz=915e6,
        sample_rate_hz=56e6,
        gain_db=40.0,
    )
    for i, d in enumerate(durations):
        await database.insert_detection(burst_id=f"h{i}", duration_ms=d, **common)
    return app, database


async def test_histogram_fragment_renders_bars(settings, tmp_path):
    import httpx

    app, database = await _histogram_app(settings, str(tmp_path / "h.db"), [82.0, 83.0, 91.0])
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            resp = await ac.get("/api/detections/histogram?bin_width=5")
        assert resp.status_code == 200
        assert 'class="hist-bar"' in resp.text
        assert 'data-lo="80"' in resp.text  # bucket anchored at a multiple of width
    finally:
        await database.close()


async def test_histogram_fragment_empty(settings, tmp_path):
    import httpx

    app, database = await _histogram_app(settings, str(tmp_path / "h.db"), [])
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            resp = await ac.get("/api/detections/histogram")
        assert resp.status_code == 200
        assert "placeholder-text" in resp.text
        assert "hist-bar" not in resp.text
    finally:
        await database.close()


async def test_detections_fragment_duration_range_narrows(settings, tmp_path):
    import httpx

    app, database = await _histogram_app(settings, str(tmp_path / "h.db"), [82.0, 91.0])
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            resp = await ac.get("/api/detections?duration_min=80&duration_max=85")
        assert resp.status_code == 200
        assert "82.00 ms" in resp.text
        assert "91.00 ms" not in resp.text  # outside [80, 85)
    finally:
        await database.close()


class _FakeSupervisor:
    """Minimal supervisor stand-in for the /api/sensor endpoints."""

    def __init__(self, active: bool = True) -> None:
        self._active = active
        self.calls: list[bool] = []

    @property
    def active(self) -> bool:
        return self._active

    async def set_active(self, active: bool) -> bool:
        self.calls.append(active)
        self._active = active
        return self._active


def test_get_sensor_reflects_supervisor(settings):
    app = create_app(settings)
    app.state.supervisor = _FakeSupervisor(active=False)
    client = TestClient(app)
    resp = client.get("/api/sensor")
    assert resp.status_code == 200
    assert resp.json() == {"active": False, "available": True, "replay": None}


def test_get_sensor_without_supervisor_uses_settings(settings):
    settings.SENSOR_ACTIVE = True
    client = TestClient(create_app(settings))
    resp = client.get("/api/sensor")
    assert resp.status_code == 200
    assert resp.json() == {"active": True, "available": False, "replay": None}


def test_post_sensor_toggles_and_confirms(settings, monkeypatch):
    import rfobserver.web.routes.config as config_mod

    monkeypatch.setattr(config_mod, "_persist_settings", lambda s: None)
    app = create_app(settings)
    sup = _FakeSupervisor(active=True)
    app.state.supervisor = sup
    client = TestClient(app)

    resp = client.post("/api/sensor", json={"active": False})
    assert resp.status_code == 200
    assert resp.json()["active"] is False
    assert sup.calls == [False]
    assert settings.SENSOR_ACTIVE is False


def test_post_sensor_stop_persists_before_awaiting_set_active(settings, monkeypatch):
    """The stop intent must be persisted BEFORE set_active(False) is awaited,
    so a watchdog exit mid-stop can't leave the persisted state stale/active."""
    import rfobserver.web.routes.config as config_mod

    persist_calls: list[bool] = []
    monkeypatch.setattr(config_mod, "_persist_settings", lambda s: persist_calls.append(True))

    app = create_app(settings)
    observed = {}

    class _RecordingSupervisor:
        active = True

        async def set_active(self, active: bool) -> bool:
            observed["sensor_active_at_entry"] = app.state.settings.SENSOR_ACTIVE
            observed["persisted_before_entry"] = bool(persist_calls)
            self.active = active
            return active

    app.state.supervisor = _RecordingSupervisor()
    client = TestClient(app)

    resp = client.post("/api/sensor", json={"active": False})

    assert resp.status_code == 200
    assert observed["sensor_active_at_entry"] is False
    assert observed["persisted_before_entry"] is True


def test_post_sensor_without_supervisor_is_409(settings):
    client = TestClient(create_app(settings))  # web-only: no supervisor
    resp = client.post("/api/sensor", json={"active": False})
    assert resp.status_code == 409


def test_recording_stop_runs_off_event_loop(monkeypatch, settings):
    """stop_recording (blocking) must be dispatched via asyncio.to_thread."""
    import asyncio as _asyncio

    calls = {"to_thread": 0}
    real_to_thread = _asyncio.to_thread

    async def spy(fn, *a, **k):
        calls["to_thread"] += 1
        return await real_to_thread(fn, *a, **k)

    monkeypatch.setattr(_asyncio, "to_thread", spy)

    class Proc:
        def stop_recording(self):
            pass

        def recording_status(self):
            return {"state": "idle", "file": None, "bytes": 0, "duration_sec": 0}

    app = create_app(settings)
    app.state.processor = Proc()
    r = TestClient(app).post("/api/recording/stop")
    assert r.status_code == 200
    assert calls["to_thread"] == 1


def test_psd_reads_new_raw_format(client, settings):
    """The viewer serves a window from the new raw .psd + .psd.json companion."""
    from pathlib import Path

    import numpy as np

    from rfobserver.storage import psd_grid

    storage = Path(settings.STORAGE_PATH)
    storage.mkdir(parents=True, exist_ok=True)
    sc16 = storage / "newfmt.sc16"
    sc16.write_bytes(b"\x00" * 16)
    raw, meta = psd_grid.grid_paths(sc16)
    grid = np.linspace(-120, -40, 8 * 4, dtype=np.float32).reshape(8, 4)
    raw.write_bytes(grid.tobytes())
    psd_grid.write_meta(
        meta,
        rows=8,
        num_bins=4,
        time_resolution_s=0.001,
        center_freq_hz=915_000_000,
        bandwidth_hz=26_000_000,
        freq_axis=np.arange(4, dtype=np.float64),
        grid_min=float(grid.min()),
        grid_max=float(grid.max()),
        cal_offset_db=None,
    )

    resp = client.get("/captures/psd/newfmt.sc16?start=0&count=4")
    assert resp.status_code == 200
    d = resp.json()
    assert d["total_rows"] == 8
    assert d["num_bins"] == 4
    assert len(d["grid"]) == 4  # windowed
    assert d["grid_min"] == pytest.approx(float(grid.min()))
    assert d["cal_offset_db"] is None

    raw.unlink(missing_ok=True)
    meta.unlink(missing_ok=True)
    sc16.unlink(missing_ok=True)


def test_tone_check_post_updates_and_get_echoes(client, monkeypatch):
    import rfobserver.web.routes.api as api_mod

    # Don't write .env during the test.
    monkeypatch.setattr(api_mod, "_persist_settings", lambda s: None)

    resp = client.post(
        "/api/tone-check",
        json={"enabled": True, "freq_hz": 915_500_000, "threshold_db": 12.0},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["enabled"] is True
    assert body["freq_hz"] == 915_500_000
    assert body["threshold_db"] == 12.0

    got = client.get("/api/tone-check")
    assert got.status_code == 200
    g = got.json()
    assert g["enabled"] is True
    assert g["freq_hz"] == 915_500_000
    assert isinstance(g["results"], list)


async def test_iq_captures_endpoint(settings, tmp_path):
    """GET /api/iq-captures returns overlapping captures, filtered by tuning."""
    from datetime import datetime, timedelta, timezone

    import httpx

    from rfobserver.storage.database import SensorDatabase

    app = create_app(settings)
    database = SensorDatabase(str(tmp_path / "iq.db"))
    await database.connect()
    app.state.database = database
    try:
        base = datetime(2026, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
        common = dict(
            duration_sec=0.5,
            sample_rate_hz=2e6,
            gain_db=30.0,
            total_samples=1_000_000,
            start_time=base,
            stop_time=base + timedelta(seconds=0.5),
        )
        await database.insert_iq_capture(
            filename="a.sc16",
            origin="manual",
            sdr_center_freq_hz=915e6,
            trigger_initiated=False,
            **common,
        )
        await database.insert_iq_capture(
            filename="b.sc16",
            origin="auto",
            sdr_center_freq_hz=433e6,
            trigger_initiated=True,
            **common,
        )
        rng = {
            "since": (base - timedelta(seconds=1)).isoformat(),
            "until": (base + timedelta(seconds=5)).isoformat(),
        }
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            r = await ac.get("/api/iq-captures", params=rng)
            assert r.status_code == 200
            assert {c["filename"] for c in r.json()["captures"]} == {"a.sc16", "b.sc16"}
            r2 = await ac.get("/api/iq-captures", params={**rng, "sdr_center": "915000000"})
            assert {c["filename"] for c in r2.json()["captures"]} == {"a.sc16"}
    finally:
        await database.close()


@pytest.mark.asyncio
async def test_ui_prefs_put_uses_write_connection_when_split(settings, tmp_path):
    from rfobserver.storage.database import SensorDatabase

    path = str(tmp_path / "prefs.sqlite")
    writer = SensorDatabase(path)
    await writer.connect()
    reader = SensorDatabase(path, read_only=True)
    await reader.connect()
    try:
        app = create_app(settings)
        app.state.database = reader
        app.state.write_database = writer
        client = TestClient(app)
        r = client.put("/api/ui-prefs", json={"theme": "dark"})
        assert r.status_code == 200, r.text
        assert client.get("/api/ui-prefs").json()["theme"] == "dark"
    finally:
        await reader.close()
        await writer.close()


class _ConfigStore:
    """Minimal get_config/set_config double for the ui-prefs routes."""

    def __init__(self, stored: dict[str, str]) -> None:
        self.stored = dict(stored)

    async def get_config(self, key: str) -> str | None:
        return self.stored.get(key)

    async def set_config(self, key: str, value: str) -> None:
        self.stored[key] = value


def test_ui_prefs_put_merges_into_the_writers_current_document(settings):
    """The merge must read the writer's current document, not the reader's: a
    reader on an older snapshot would otherwise merge a stale document and
    write it back, silently undoing the other preference (lost update)."""
    import json

    from rfobserver.web.uiprefs import UI_PREFS_KEY

    current = json.dumps({"scale": {}, "theme": "dark"})
    stale = json.dumps({"scale": {}, "theme": "light"})
    writer = _ConfigStore({UI_PREFS_KEY: current})
    app = create_app(settings)
    app.state.database = _ConfigStore({UI_PREFS_KEY: stale})
    app.state.write_database = writer
    r = TestClient(app).put("/api/ui-prefs", json={"scale": {"wf_lo": -100, "wf_hi": -20}})
    assert r.status_code == 200, r.text
    assert r.json()["theme"] == "dark", "stale reader document was merged"
    assert json.loads(writer.stored[UI_PREFS_KEY]) == {
        "scale": {"wf_lo": -100.0, "wf_hi": -20.0},
        "theme": "dark",
        "plot": {"points": True, "size": 2.0},
    }


def _prefs_app(settings, stored: dict[str, str] | None = None):
    app = create_app(settings)
    store = _ConfigStore(stored or {})
    app.state.database = store
    app.state.write_database = store
    return TestClient(app)


def test_ui_prefs_plot_defaults_to_points(settings):
    assert _prefs_app(settings).get("/api/ui-prefs").json()["plot"] == {
        "points": True,
        "size": 2.0,
    }


def test_ui_prefs_plot_merges_points_and_size_separately(settings):
    client = _prefs_app(settings)
    assert client.put("/api/ui-prefs", json={"plot": {"size": 4}}).status_code == 200
    r = client.put("/api/ui-prefs", json={"plot": {"points": False}})
    assert r.json()["plot"] == {"points": False, "size": 4.0}
    # A theme change keeps the plot style.
    assert client.put("/api/ui-prefs", json={"theme": "dark"}).json()["plot"]["size"] == 4.0


@pytest.mark.parametrize(
    "plot",
    [{"size": 0}, {"size": 9}, {"size": "2"}, {"points": "yes"}, {"bogus": 1}, [1]],
)
def test_ui_prefs_plot_rejects_bad_values(settings, plot):
    r = _prefs_app(settings).put("/api/ui-prefs", json={"plot": plot})
    assert r.status_code == 400


def test_ui_prefs_put_503_without_a_database(settings):
    r = TestClient(create_app(settings)).put("/api/ui-prefs", json={"theme": "dark"})
    assert r.status_code == 503


def test_nav_links_are_served_without_a_redirect(client):
    # A redirect costs a full round trip per click, which is most of a page
    # change over a VPN to a field sensor.
    import re

    html = client.get("/").text
    nav = re.findall(r'<a href="(/[^"]*)" class="nav-link">', html)
    assert len(nav) == 5
    for href in nav:
        r = client.get(href, follow_redirects=False)
        assert r.status_code == 200, f"{href} answered {r.status_code}"


def test_pages_load_no_external_scripts_or_styles(client):
    # Sensors can be served with no internet connection; a page that pulls a
    # script or stylesheet from a CDN breaks (or stalls) there.
    import re

    for path in ("/", "/live/", "/captures/", "/config/", "/detections"):
        html = client.get(path).text
        external = re.findall(r'<(?:script|link)[^>]+(?:src|href)="(https?://[^"]+)"', html)
        assert external == [], f"{path} loads {external}"
    r = client.get("/static/vendor/htmx-2.0.4.min.js")
    assert r.status_code == 200 and r.text.startswith("var htmx=")


def _indexed_storage(settings, tmp_path, n):
    import os

    from rfobserver.storage.local import LocalStorage

    settings.STORAGE_PATH = str(tmp_path / "store")
    ls = LocalStorage(settings.STORAGE_PATH, max_gb=1.0)
    for i in range(n):
        p = ls.auto_dir / f"c{i:03d}.sc16"
        p.write_bytes(b"\0" * 8)
        os.utime(p, (1000 + i, 1000 + i))
        ls.track(p)
    return ls


@pytest.mark.parametrize("indexed", [True, False])
def test_captures_list_pages_newest_first(settings, tmp_path, indexed):
    # With the pipeline running the index supplies the order; a web-only
    # process lists the directories. Same answer either way.
    ls = _indexed_storage(settings, tmp_path, 5)
    app = create_app(settings)
    if indexed:
        app.state.local_storage = ls
    c = TestClient(app)
    r = c.get("/captures/list?offset=1&limit=2")
    assert r.status_code == 200
    assert r.headers["X-Total-Count"] == "5"
    assert [e["filename"] for e in r.json()] == ["c003.sc16", "c002.sc16"]
    assert len(c.get("/captures/list").json()) == 5  # no limit: everything, as before


def test_captures_list_rejects_bad_paging(settings, tmp_path):
    _indexed_storage(settings, tmp_path, 1)
    c = TestClient(create_app(settings))
    assert c.get("/captures/list?limit=abc").status_code == 400
    assert c.get("/captures/list?offset=-1").status_code == 400


def test_dashboard_embeds_configs_and_prefs(settings):
    """The page carries what averaged.js needs before its first data request,
    so it does not wait two round trips (and a table scan) for them."""
    import json as _json
    import re

    class FakeDB:
        async def avg_window_configs(self):
            cfg = {"sdr_center_freq_hz": 915e6, "sample_rate_hz": 26e6, "gain_db": 30.0}
            return {"configs": [cfg], "latest": cfg}

        async def get_config(self, key):
            return _json.dumps({"scale": {"wf_lo": -110}, "theme": "dark"})

    app = create_app(settings)
    app.state.database = FakeDB()
    html = TestClient(app).get("/").text
    m = re.search(r'<script type="application/json" id="avg-boot">(.*?)</script>', html)
    assert m is not None
    boot = _json.loads(m.group(1))
    assert boot["configs"]["latest"]["sdr_center_freq_hz"] == 915e6
    assert boot["prefs"]["scale"]["wf_lo"] == -110


def test_dashboard_without_a_database_embeds_an_empty_boot(client):
    assert '<script type="application/json" id="avg-boot">{}</script>' in client.get("/").text


def test_zms_status_carries_the_annotation_counters(client_with_processor):
    from rfobserver.zms.annotations import AnnotationSender

    client, settings, processor = client_with_processor
    processor._zms_monitor = None
    processor._annotations = AnnotationSender(settings, post=None)  # type: ignore[arg-type]
    processor._annotations.counts["sent"] = 7
    ann = client.get("/api/zms/status").json()["annotations"]
    assert ann["enabled"] is False
    assert ann["sent"] == 7 and ann["pending"] == 0 and ann["dropped_batch_error"] == 0


def test_health_reports_tuning_status(settings):
    app = create_app(settings)
    sup = MagicMock(active=True, gave_up=False, consecutive_crashes=0)
    sup.processor.receive_loss.return_value = {"overflow_events": 0, "overflow_lost_samples": 0}
    tuning = {
        "center_freq_hz": 915e6,
        "last_retune_utc": None,
        "last_retune": None,
        "retunes_total": 0,
        "full_reconfigures_total": 0,
    }
    sup.processor.tuning_status.return_value = tuning
    app.state.supervisor = sup
    app.state.beacon = None
    data = TestClient(app).get("/api/health").json()
    assert data["tuning"] == tuning
