"""Sensor configuration route."""

from __future__ import annotations

import logging
import threading
from pathlib import Path
from typing import TYPE_CHECKING, Any

from fastapi import APIRouter, BackgroundTasks, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import SecretStr

from rfobserver.capture.rtlsdr_receiver import valid_rate as rtlsdr_valid_rate
from rfobserver.pipeline.attribution import ALL_DECODERS
from rfobserver.processing import psd_cuda
from rfobserver.processing.spectral import PSD_BACKENDS
from rfobserver.web.uiprefs import ui_theme

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)

router = APIRouter()


def _to_bool(raw: Any) -> bool:
    """Cast a form value to bool. Checkboxes send real JSON booleans, but be
    tolerant of the "true"/"on"/"1" string forms too."""
    if isinstance(raw, bool):
        return raw
    return str(raw).strip().lower() in ("true", "on", "1", "yes")


@router.get("/", response_class=HTMLResponse)
async def config_page(request: Request) -> Any:
    templates = request.app.state.templates
    settings = request.app.state.settings
    # A supervisor is only attached when the full pipeline is running. In
    # web-only mode the Sensor Active toggle can't act, so render it disabled and
    # reflect the live state when a supervisor is present.
    supervisor = getattr(request.app.state, "supervisor", None)
    sensor_available = supervisor is not None
    sensor_active = supervisor.active if supervisor is not None else settings.SENSOR_ACTIVE
    return templates.TemplateResponse(
        request,
        "config.html",
        {
            "ui_theme": await ui_theme(request),
            "settings": settings,
            "sensor_available": sensor_available,
            "sensor_active": sensor_active,
            # Only whether the library is built: loading it would start CUDA
            # in the web process.
            "psd_cuda_built": psd_cuda.library_path().exists(),
        },
    )


# Serializes .env writes: a persist that runs after the reply (fast retune)
# can overlap another request's.
_PERSIST_LOCK = threading.Lock()


def _persist_settings(settings: Any) -> None:
    """Write current settings to .env for persistence across restarts.

    Pydantic-settings reads .env on startup (env_prefix=RFOBS_),
    so this ensures all runtime changes survive a restart. The settings are
    read under the lock, so the last write holds the latest values.
    """
    from rfobserver.config import AppSettings

    defaults = AppSettings(_env_file=None)
    env_path = Path(".env")

    with _PERSIST_LOCK:
        lines: list[str] = []
        for field_name in type(settings).model_fields:
            if field_name == "zms":
                continue  # computed properties, not settable
            val = getattr(settings, field_name)
            default_val = getattr(defaults, field_name)

            # Skip unchanged defaults to keep .env clean
            if val == default_val:
                continue

            # Handle SecretStr; booleans as "true"/"false", as the docs write them
            if isinstance(val, bool):
                val = "true" if val else "false"
            elif isinstance(val, SecretStr):
                val = val.get_secret_value()
            elif val is None:
                continue

            lines.append(f"RFOBS_{field_name}={val}")

        try:
            env_path.write_text("\n".join(lines) + "\n" if lines else "")
            logger.debug("Settings persisted to %s (%d values)", env_path, len(lines))
        except OSError:
            logger.warning("Failed to persist settings to %s", env_path)


def _rx_range(request: Request) -> tuple[float, float]:
    """Tunable RX range: the open receiver's, else the static one for the selected type."""
    supervisor = getattr(request.app.state, "supervisor", None)
    processor = getattr(request.app.state, "processor", None)
    rx = getattr(supervisor, "receiver", None)
    if rx is None:
        rx = getattr(processor, "_receiver", None)
    if rx is not None and hasattr(rx, "rx_freq_range"):
        try:
            lo, hi = rx.rx_freq_range()
            return float(lo), float(hi)
        except Exception:
            logger.debug("rx_freq_range() failed; using the static range", exc_info=True)
    settings = request.app.state.settings
    if settings.MOCK_RECEIVER:
        return (0.0, 1e12)
    if settings.RECEIVER == "rtlsdr":
        return (24e6, 1.766e9)
    return (70e6, 6e9)


def _fmt_hz(v: float) -> str:
    if v >= 1e9:
        return f"{v / 1e9:g}e9"
    if v >= 1e6:
        return f"{v / 1e6:g}e6"
    return f"{v:g}"


def _is_single(start: int, end: int, step: int) -> bool:
    """True when the frequency list collapses to one entry (one fixed tuning)."""
    return step <= 0 or end <= start


@router.post("/apply")
async def apply_config(request: Request, background_tasks: BackgroundTasks) -> dict[str, Any]:
    """Apply configuration changes to the running pipeline."""
    settings = request.app.state.settings
    processor = getattr(request.app.state, "processor", None)
    supervisor = getattr(request.app.state, "supervisor", None)
    replaying = bool(
        supervisor is not None and getattr(supervisor, "replay_status", lambda: None)() is not None
    )

    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid JSON") from exc

    # Map form fields to settings attributes
    field_map: dict[str, tuple[str, Callable[[Any], Any]]] = {
        "frequency_start": ("FREQUENCY_START", int),
        "frequency_end": ("FREQUENCY_END", int),
        "frequency_step": ("FREQUENCY_STEP", int),
        "bandwidth": ("BANDWIDTH", int),
        "gain": ("GAIN", int),
        "duration_sec": ("DURATION_SEC", float),
        "trigger_threshold_db": ("TRIGGER_THRESHOLD_DB", float),
        "trigger_hysteresis": ("TRIGGER_HYSTERESIS", int),
        "trigger_pre_sec": ("TRIGGER_PRE_SEC", float),
        "trigger_continuous": ("TRIGGER_CONTINUOUS", _to_bool),
        "recording_max_sec": ("RECORDING_MAX_SEC", float),
        "recording_mem_fraction": ("RECORDING_MEM_FRACTION", float),
        "recording_ram_buffer": ("RECORDING_RAM_BUFFER", _to_bool),
        "burst_detection_enabled": ("BURST_DETECTION_ENABLED", _to_bool),
        "burst_threshold_high_db": ("BURST_THRESHOLD_HIGH_DB", float),
        "burst_threshold_low_ratio": ("BURST_THRESHOLD_LOW_RATIO", float),
        "psd_time_resolution_ms": ("PSD_TIME_RESOLUTION_MS", float),
        "num_fft_bins": ("NUM_FFT_BINS", int),
        "psd_backend": ("PSD_BACKEND", str),
        "archive_max_gb": ("ARCHIVE_MAX_GB", float),
        # Capture priority; read at each capture's finalize, so no reconfigure.
        "priority_min_sec": ("PRIORITY_MIN_SEC", float),
        "priority_excess_db": ("PRIORITY_EXCESS_DB", float),
        "priority_span_sec": ("PRIORITY_SPAN_SEC", float),
        "priority_share": ("PRIORITY_SHARE", float),
        "history_days": ("DB_RETENTION_DAYS", int),
        "disk_min_free_gb": ("DISK_MIN_FREE_GB", float),
        "stats_retention_days": ("STATS_RETENTION_DAYS", int),
        "storage_check_sec": ("STORAGE_CHECK_SEC", float),
        # Burst isolation and attribution
        "isolation_enabled": ("ISOLATION_ENABLED", _to_bool),
        "attribution_enabled": ("ATTRIBUTION_ENABLED", _to_bool),
        # Read by the attribution worker for every burst, so no reconfigure.
        "attribution_decoders": ("ATTRIBUTION_DECODERS", str),
        "isolation_snr_db": ("ISOLATION_SNR_DB", float),
        "isolation_max_per_sec": ("ISOLATION_MAX_PER_SEC", int),
        "isolation_lookback_sec": ("ISOLATION_LOOKBACK_SEC", float),
        "isolation_max_burst_sec": ("ISOLATION_MAX_BURST_SEC", float),
        "isolation_ram_fraction": ("ISOLATION_RAM_FRACTION", float),
        "burst_archive_max_gb": ("BURST_ARCHIVE_MAX_GB", float),
        # Tone detector (read when the pipeline starts)
        "tone_detector_enabled": ("TONE_DETECTOR_ENABLED", _to_bool),
        "tone_detector_threshold_db": ("TONE_DETECTOR_THRESHOLD_DB", float),
        "tone_detector_freqs": ("TONE_DETECTOR_FREQS", str),
        "cell_detector_enabled": ("CELL_DETECTOR_ENABLED", _to_bool),
        "cell_pulse_rise_db": ("CELL_PULSE_RISE_DB", float),
        "cell_grid_tol_ms": ("CELL_GRID_TOL_MS", float),
        "cell_min_pulses": ("CELL_MIN_PULSES", int),
        "cell_segment_sec": ("CELL_SEGMENT_SEC", float),
        # Sensor identity + location (all optional — empty input clears)
        "sensor_name": ("SENSOR_NAME", str),
        "latitude": ("LATITUDE", float),
        "longitude": ("LONGITUDE", float),
        # Display (all optional — empty input reverts to uncalibrated/auto)
        "cal_offset_db": ("CAL_OFFSET_DB", float),
        "psd_scale_min_db": ("PSD_SCALE_MIN_DB", float),
        "psd_scale_max_db": ("PSD_SCALE_MAX_DB", float),
        # ZMS
        "zms_zmc_http": ("ZMS_ZMC_HTTP", str),
        "zms_dst_http": ("ZMS_DST_HTTP", str),
        "zms_identity_http": ("ZMS_IDENTITY_HTTP", str),
        "zms_monitor_id": ("ZMS_MONITOR_ID", str),
        "zms_metric_id": ("ZMS_METRIC_ID", str),
        "zms_monitor_name": ("ZMS_MONITOR_NAME", str),
        # Read for every averaged window, so no reconfigure.
        "zms_interference_threshold_db": ("ZMS_INTERFERENCE_THRESHOLD_DB", float),
        # Read on every use by the annotation sender, so no reconfigure.
        "zms_annotations_enabled": ("ZMS_ANNOTATIONS_ENABLED", _to_bool),
        "zms_annotation_batch": ("ZMS_ANNOTATION_BATCH", int),
        "zms_annotation_flush_sec": ("ZMS_ANNOTATION_FLUSH_SEC", float),
        "zms_attribution_timeout_sec": ("ZMS_ATTRIBUTION_TIMEOUT_SEC", float),
        "zms_annotation_queue_max": ("ZMS_ANNOTATION_QUEUE_MAX", int),
        "zms_annotation_decoders": ("ZMS_ANNOTATION_DECODERS", str),
        "zms_annotation_metric_id": ("ZMS_ANNOTATION_METRIC_ID", lambda raw: str(raw).strip()),
        # Fleet master: persisted and kept in memory (POST /api/restart builds
        # its URLs from them), but the running fleet only changes at the next
        # start, so none of these is a pipeline field.
        "fleet_enabled": ("FLEET_ENABLED", _to_bool),
        "fleet_port": ("FLEET_PORT", int),
        "fleet_mdns": ("FLEET_MDNS", _to_bool),
    }

    # Tokens are SecretStr and use a "(unchanged)" placeholder in the UI;
    # only update when a non-empty value is submitted.
    secret_map: dict[str, str] = {
        "zms_token": "ZMS_TOKEN",
    }

    # Settings that legitimately accept None — submitting an empty input on
    # the config form clears them. Keep this list tight; for required fields
    # we want the cast to raise so the user notices.
    nullable_attrs = {
        "SENSOR_NAME",
        "LATITUDE",
        "LONGITUDE",
        "CAL_OFFSET_DB",
        "PSD_SCALE_MIN_DB",
        "PSD_SCALE_MAX_DB",
        "ZMS_INTERFERENCE_THRESHOLD_DB",
        "ZMS_ANNOTATION_METRIC_ID",
    }

    # Reject an inverted display scale (Min >= Max) up front, before any
    # mutation. The dashboard silently drops such pins and auto-scales, so
    # without this the change looks accepted but has no effect. Resolve each
    # bound to what it would BECOME: the submitted value if present, else the
    # bound already stored. A cleared/absent bound is None (auto) and can never
    # be inverted.
    def _prospective_scale(form_key: str, attr: str) -> float | None:
        if form_key not in body:
            cur = getattr(settings, attr)
            return float(cur) if isinstance(cur, (int, float)) else None
        raw = body[form_key]
        if raw is None or raw == "":
            return None
        try:
            return float(raw)
        except (ValueError, TypeError):
            return None  # main loop raises the per-field "invalid value" error

    scale_min = _prospective_scale("psd_scale_min_db", "PSD_SCALE_MIN_DB")
    scale_max = _prospective_scale("psd_scale_max_db", "PSD_SCALE_MAX_DB")
    if scale_min is not None and scale_max is not None and scale_min >= scale_max:
        raise HTTPException(
            status_code=400,
            detail="Scale Min must be less than Scale Max",
        )

    # Reject an out-of-range frequency before anything is mutated.
    if "frequency_start" in body or "frequency_end" in body:
        lo, hi = _rx_range(request)
        for key in ("frequency_start", "frequency_end"):
            if key not in body:
                continue
            try:
                hz = int(body[key])
            except (ValueError, TypeError) as exc:
                raise HTTPException(status_code=400, detail=f"Invalid value for {key}") from exc
            if not lo <= hz <= hi:
                raise HTTPException(
                    status_code=400,
                    detail=f"{key} {hz} Hz is outside this receiver's range "
                    f"({_fmt_hz(lo)}-{_fmt_hz(hi)} Hz)",
                )

    # Refuse a fleet port the next start would refuse (it clashes with the
    # sensor page), before anything is mutated or persisted.
    if "fleet_enabled" in body or "fleet_port" in body:
        try:
            fleet_on = (
                _to_bool(body["fleet_enabled"])
                if "fleet_enabled" in body
                else bool(settings.FLEET_ENABLED)
            )
            fleet_port = int(body["fleet_port"]) if "fleet_port" in body else settings.FLEET_PORT
        except (ValueError, TypeError):
            fleet_on = False  # the main loop raises the per-field "invalid value" error
            fleet_port = settings.FLEET_PORT
        if fleet_on:
            from rfobserver.pipeline.fleet_child import fleet_ports

            _, refusal = fleet_ports(settings.WEB_PORT, fleet_port)
            if refusal is not None:
                raise HTTPException(status_code=400, detail=refusal)

    old_start = settings.FREQUENCY_START
    old_end = settings.FREQUENCY_END
    old_step = settings.FREQUENCY_STEP

    changed = []
    for form_key, (attr, cast) in field_map.items():
        if form_key not in body:
            continue
        raw = body[form_key]
        if attr in nullable_attrs and (raw is None or raw == ""):
            new_val = None
        else:
            try:
                new_val = cast(raw)
            except (ValueError, TypeError) as exc:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid value for {form_key}",
                ) from exc

        if attr == "ISOLATION_RAM_FRACTION" and not (
            isinstance(new_val, float) and 0.05 <= new_val <= 0.9
        ):
            raise HTTPException(
                status_code=400, detail="isolation_ram_fraction must be between 0.05 and 0.9"
            )

        # The field is in Hz; "0.25" meant as MHz arrives as 0 and used to
        # crash the receiver loop (division by zero) for good.
        if attr == "BANDWIDTH" and isinstance(new_val, int):
            if settings.RECEIVER == "rtlsdr" and not rtlsdr_valid_rate(new_val):
                raise HTTPException(
                    status_code=400,
                    detail=f"An RTL-SDR cannot sample at {new_val} Hz: use 225001-300000 "
                    "or 900001-3200000 Hz (e.g. 250e3, 2.4e6)",
                )
            if new_val < 200_000:
                raise HTTPException(
                    status_code=400,
                    detail=f"Bandwidth is in Hz: {new_val} Hz is too low (e.g. 250e3, 56e6)",
                )

        if attr in ("ATTRIBUTION_DECODERS", "ZMS_ANNOTATION_DECODERS") and isinstance(new_val, str):
            names = [n.strip().lower() for n in new_val.split(",") if n.strip()]
            unknown = [n for n in names if n not in ALL_DECODERS]
            if unknown:
                raise HTTPException(
                    status_code=400,
                    detail=f"Unknown attribution decoder: {', '.join(unknown)} "
                    f"(known: {', '.join(ALL_DECODERS)})",
                )
            new_val = ",".join(d for d in ALL_DECODERS if d in names)

        # Validate FFT bins: must be a power of 2 in [256, 8192]
        if attr == "NUM_FFT_BINS":
            valid_bins = {256, 512, 1024, 2048, 4096, 8192}
            if new_val not in valid_bins:
                raise HTTPException(
                    status_code=400,
                    detail=f"num_fft_bins must be one of {sorted(valid_bins)}",
                )

        # Set with object.__setattr__ below, which skips the Field bounds.
        if attr == "FLEET_PORT" and not (isinstance(new_val, int) and 1 <= new_val <= 65535):
            raise HTTPException(status_code=400, detail="fleet_port must be between 1 and 65535")

        if attr.startswith("PRIORITY_") and isinstance(new_val, float):
            if attr == "PRIORITY_SHARE" and not 0.0 <= new_val <= 1.0:
                raise HTTPException(
                    status_code=400, detail="priority_share must be between 0 and 1"
                )
            if new_val < 0:
                raise HTTPException(status_code=400, detail=f"{form_key} must be 0 or more")

        # Settings are set with object.__setattr__ below, which skips pydantic's
        # Literal check, so validate the backend here.
        if attr == "PSD_BACKEND" and new_val not in PSD_BACKENDS:
            raise HTTPException(
                status_code=400,
                detail=f"psd_backend must be one of {list(PSD_BACKENDS)}",
            )

        old_val = getattr(settings, attr)
        if old_val != new_val:
            object.__setattr__(settings, attr, new_val)
            changed.append(attr)

    for form_key, attr in secret_map.items():
        if form_key not in body:
            continue
        raw = body[form_key]
        if raw is None or raw == "":
            continue  # placeholder: don't overwrite existing secret
        object.__setattr__(settings, attr, SecretStr(str(raw)))
        changed.append(attr)

    if not changed:
        logger.info("Config applied: no changes")
        return {"status": "ok", "changed": changed}

    # Signal the processor to pick up pipeline-affecting changes.
    # The receiver loop will stop streaming, reconfigure hardware if needed,
    # rebuild buffers, and resume — all safely between stream stop/start.
    pipeline_fields = {
        "BANDWIDTH",
        "GAIN",
        "DURATION_SEC",
        "NUM_FFT_BINS",
        "PSD_TIME_RESOLUTION_MS",
        # The dispatch loop picks the backend up when it rebuilds the grid config.
        "PSD_BACKEND",
        "FREQUENCY_START",
        "FREQUENCY_END",
        "FREQUENCY_STEP",
        "TRIGGER_THRESHOLD_DB",
        # Pre-trigger seconds sizes the circular buffer rebuilt in
        # _recompute_chunk_params, so a change must reconfigure the pipeline.
        "TRIGGER_PRE_SEC",
        # The isolation lookback sizes the same ring.
        "ISOLATION_LOOKBACK_SEC",
        "BURST_THRESHOLD_HIGH_DB",
        "BURST_THRESHOLD_LOW_RATIO",
    }
    # The fleet child is started with these, so they take effect at the next start.
    restart_needed = any(attr.startswith("FLEET_") for attr in changed)
    zone = getattr(request.app.state, "collection_zone", None)
    if zone is not None and {"LATITUDE", "LONGITUDE"} & set(changed):
        zone.refresh(settings)

    pipeline_changed = pipeline_fields & set(changed)
    freq_only = bool(pipeline_changed) and pipeline_changed <= {"FREQUENCY_START", "FREQUENCY_END"}
    retune_fn = getattr(processor, "retune", None)
    fast_path = (
        freq_only
        and retune_fn is not None
        and not replaying
        and _is_single(old_start, old_end, old_step)
        and _is_single(settings.FREQUENCY_START, settings.FREQUENCY_END, settings.FREQUENCY_STEP)
    )

    if fast_path and retune_fn is not None:
        requested_start = settings.FREQUENCY_START
        try:
            result = await retune_fn(requested_start, timeout_sec=5.0)
        except TimeoutError as exc:
            # The tune is not cancelled: the radio still moves, so keep the target.
            _persist_settings(settings)
            raise HTTPException(
                status_code=504,
                detail="Retune did not complete within 5 s; see /api/health tuning",
            ) from exc
        if result.error:
            # The receiver thread has already pointed settings at the frequency
            # the radio is at. Revert only if they still name this request's
            # frequency (no thread revert happened): with coalesced retunes, an
            # unguarded revert to this request's old value would undo it.
            if requested_start == settings.FREQUENCY_START:
                object.__setattr__(settings, "FREQUENCY_START", old_start)
                object.__setattr__(settings, "FREQUENCY_END", old_end)
            # The body's other edits stay applied in memory, so persist them too
            # (with the old frequency).
            if not replaying:
                _persist_settings(settings)
            raise HTTPException(status_code=502, detail=f"Retune failed: {result.error}")
        # Written after the reply: the radio is already tuned, and .env takes ~17 ms.
        background_tasks.add_task(_persist_settings, settings)
        logger.info("Config applied (retune): %s", changed)
        fast: dict[str, Any] = {"status": "ok", "changed": changed, "retune": result.to_dict()}
        if restart_needed:
            fast["restart_needed"] = True
        return fast

    if pipeline_changed and processor is not None:
        reconfigure = getattr(processor, "reconfigure", None)
        if reconfigure is not None:
            reconfigure()
            logger.info("Pipeline reconfigured: %s", changed)

    # While a replay is active, `settings` holds the capture's tuning
    # (BANDWIDTH/FREQUENCY_*/GAIN), not the live SDR's -- persisting now would
    # write that capture tuning into .env. Skip persistence here; the pre-replay
    # tuning (with any threshold edits made during replay retained) is
    # persisted on /api/replay/stop instead.
    if not replaying:
        _persist_settings(settings)

    logger.info("Config applied: %s", changed)
    out: dict[str, Any] = {"status": "ok", "changed": changed}
    if processor is None and freq_only:
        out["retune"] = {"applied": "settings"}
    if restart_needed:
        out["restart_needed"] = True
    return out
