"""Fleet master support: the port rule and (later) the child supervisor.

The fleet server runs as a separate child process of the sensor so a fleet
failure can never slow or stop capture. This module holds the port rule that
decides where the sensor page and the fleet page listen, and the supervisor
that starts, restarts and stops the fleet child.
"""

from __future__ import annotations

_SENSOR_FALLBACK_PORT = 8080


def fleet_ports(web_port: int, fleet_port: int) -> tuple[int, str | None]:
    """Return ``(web_port_to_use, refusal_reason)`` for the sensor and fleet pages.

    A headless sensor (``web_port`` 0) never clashes. When both want port 80
    the sensor page moves to 8080. Any other clash is refused: the sensor
    keeps its port and the reason says why the fleet will not start.
    """
    if web_port == 0 or web_port != fleet_port:
        return web_port, None
    if web_port == 80:
        return _SENSOR_FALLBACK_PORT, None
    return web_port, (
        f"fleet port {fleet_port} is the same as the sensor web port "
        f"{web_port}; set FLEET_PORT or WEB_PORT to differ "
        f"(the sensor page only moves aside from port 80, to {_SENSOR_FALLBACK_PORT})"
    )
