from rfobserver.config import AppSettings
from rfobserver.pipeline.fleet_child import fleet_ports


def test_fleet_settings_default_off():
    s = AppSettings(_env_file=None)
    assert (s.FLEET_ENABLED, s.FLEET_PORT, s.FLEET_STATE_DIR, s.FLEET_MDNS) == (
        False,
        80,
        "fleet",
        True,
    )


def test_sensor_moves_to_8080_when_both_on_80():
    assert fleet_ports(80, 80) == (8080, None)


def test_ports_already_apart_are_kept():
    assert fleet_ports(8080, 80) == (8080, None)
    assert fleet_ports(9000, 80) == (9000, None)


def test_fleet_on_8080_with_sensor_on_8080_is_refused():
    web, reason = fleet_ports(8080, 8080)
    assert web == 8080 and reason and "8080" in reason


def test_headless_sensor_keeps_port_zero():
    assert fleet_ports(0, 80) == (0, None)
