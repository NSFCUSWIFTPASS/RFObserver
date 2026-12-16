"""Prometheus metrics exposition."""

from __future__ import annotations

from typing import TYPE_CHECKING

from prometheus_client import CollectorRegistry, Counter, Gauge, Info, generate_latest

if TYPE_CHECKING:
    from rfobserver.capture.temperature import SdrTemperature

# Pipeline metrics
captures_total = Counter("rfobs_captures_total", "Total captures performed")
detections_total = Counter("rfobs_detections_total", "Total bursts detected")
processing_seconds = Gauge("rfobs_processing_seconds", "Last processing duration")

# System metrics
cpu_percent = Gauge("rfobs_cpu_percent", "CPU usage percentage")
memory_percent = Gauge("rfobs_memory_percent", "Memory usage percentage")
disk_used_gb = Gauge("rfobs_disk_used_gb", "Disk space used in GB")

# Info
sensor_info = Info("rfobs_sensor", "Sensor identification")


def render_sdr_temperature(reading: SdrTemperature | None) -> bytes:
    """The SDR temperature for a Prometheus scrape (GET /api/metrics/sdr).

    Built per request in its own registry, so a missing or stale reading is
    left out rather than repeated. `rfobs_sdr_temperature_available` says
    whether one is present.
    """
    registry = CollectorRegistry()
    Gauge(
        "rfobs_sdr_temperature_available",
        "Whether a recent SDR temperature reading is present",
        registry=registry,
    ).set(int(reading is not None))
    if reading is not None:
        for name, help_text, value in (
            ("celsius", "SDR temperature in Celsius", reading.celsius),
            (
                "sampled_at_seconds",
                "Unix time when the SDR temperature read completed",
                reading.sampled_at_unix,
            ),
        ):
            Gauge(
                f"rfobs_sdr_temperature_{name}", help_text, ["sdr_serial"], registry=registry
            ).labels(sdr_serial=reading.sdr_serial).set(value)
    # Typed so mypy passes where prometheus_client is not installed (CI lint).
    body: bytes = generate_latest(registry)
    return body
