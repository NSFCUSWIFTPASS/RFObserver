from __future__ import annotations

import socket
from dataclasses import dataclass
from typing import Literal

from pydantic import Field, SecretStr, computed_field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


@dataclass
class ZmsSettingsGroup:
    """Resolved ZMS configuration (only constructed when all required fields are set)."""

    zmc_http: str
    identity_http: str
    token: str
    monitor_id: str
    # DST metric the per-zone values are filed under. Required: DST rejects
    # an observation whose values carry no metric id.
    metric_id: str
    monitor_name: str = "RFObserver"
    dst_http: str | None = None
    monitor_schema_path: str | None = None

    @property
    def dst_or_zmc(self) -> str:
        return self.dst_http or self.zmc_http


@dataclass
class RfdbSettingsGroup:
    """Resolved rf-db configuration (only constructed when all required fields are set)."""

    host: str
    port: int
    name: str
    user: str
    password: SecretStr
    flush_sec: float


class AppSettings(BaseSettings):
    """Application settings loaded from environment variables with RFOBS_ prefix."""

    model_config = SettingsConfigDict(
        env_prefix="RFOBS_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Receiver (defaults to WiFi 2.4 GHz, B200-mini full BW)
    FREQUENCY_START: int = 2_437_000_000
    FREQUENCY_END: int = 2_437_000_000
    FREQUENCY_STEP: int = 0
    BANDWIDTH: int = 56_000_000
    DURATION_SEC: float = 0.5
    GAIN: int = 40

    # SENSOR_ACTIVE is the user-intent flag for capture. False means the sensor
    # is in Standby: no streaming/processing and the SDR is released. Defaults
    # to False so a fresh install starts in Standby and does not claim the SDR
    # until explicitly enabled. Persisted to .env so the choice survives
    # restarts; the /api/sensor endpoint drives and persists this.
    SENSOR_ACTIVE: bool = False

    # Sweep
    CYCLES: int = 0  # 0 = infinite
    RECORDS_PER_STEP: int = 1
    INTERVAL_SEC: int = 10

    # Trigger
    TRIGGER_ENABLED: bool = False
    TRIGGER_THRESHOLD_DB: float = -40.0
    TRIGGER_HYSTERESIS: int = 3
    TRIGGER_PRE_SEC: float = 1.0
    TRIGGER_DETECT_SEC: float = 0.5
    # Trigger armed (the ARM button on the Live page; the name predates it):
    # capture on every threshold crossing, re-arming after each capture until
    # disarmed. Bounded by ARCHIVE_MAX_GB via FIFO eviction of oldest captures.
    TRIGGER_CONTINUOUS: bool = False

    # Burst detection
    # dB above the noise floor a PSD cell must reach to seed a burst. Each PSD
    # row is a single unaveraged FFT, so cells are exponentially distributed
    # noise samples: at 10 dB ~0.1% of cells cleared it, ~7,400 noise "bursts"
    # per window, which stalled the pipeline. 30 dB yields none on pure noise.
    # See docs/debugging/2026-09-22_psd-pipeline-latency.md.
    # Off: the burst thread drains each grid without detecting, so there are
    # no detections and isolation/attribution have nothing to work on.
    # Read per grid, so a change applies at once.
    BURST_DETECTION_ENABLED: bool = True
    BURST_THRESHOLD_HIGH_DB: float = 30.0
    BURST_THRESHOLD_LOW_RATIO: float = 0.6
    BURST_MERGE_FREQ_BINS: int = 5
    BURST_MERGE_TIME_MS: float = 3.0
    BURST_NOISE_FLOOR_PERCENTILE: float = 50.0
    # A burst's extent counts only cells within this many dB of its own peak
    # (0: off). Near a transmitter its skirt rides over the low threshold for
    # MHz either side, and the burst is reported that wide; this matters more
    # the lower BURST_THRESHOLD_HIGH_DB is.
    BURST_GROW_DEPTH_DB: float = 25.0

    # Identity
    #
    # HOSTNAME is the canonical machine identifier — used in
    # capture filenames, the envelope MetadataRecord, and the rf-processor
    # hostname lookup. Don't change at runtime.
    #
    # SENSOR_NAME is a human-facing display label. When set, the dashboard
    # status bar shows it instead of the hostname; everything else (
    # filenames, OpenZMS observations) keeps using HOSTNAME as identity.
    HOSTNAME: str = Field(default_factory=socket.gethostname)
    SENSOR_NAME: str | None = None
    # IANA zone for the IQ collection statistics' days (/api/collection). Set
    # from LATITUDE/LONGITUDE at startup and when they change; set it by hand
    # only for a sensor with no location (empty: America/Los_Angeles).
    # Whole-hour zones only; an unusable value is ignored with a warning.
    TIMEZONE: str = ""
    LATITUDE: float | None = None
    LONGITUDE: float | None = None
    ORGANIZATION: str = "DefaultOrg"
    COORDINATES: str = "0.0N,0.0W"

    # Replay (capture replay as a live threshold-tuning source)
    # Extra allowlist root for raw replay files outside STORAGE_PATH; empty = only
    # STORAGE_PATH is allowed.
    REPLAY_SOURCE_DIR: str = ""

    # Storage
    STORAGE_PATH: str = "/tmp/rfobserver"
    DB_PATH: str = "/tmp/rfobserver/rfobserver.db"
    ARCHIVE_MAX_GB: float = 50.0
    # Priority captures. A triggered capture is priority when it lasts at least
    # PRIORITY_MIN_SEC, or its mean power is at least PRIORITY_EXCESS_DB above
    # the background (the median window power over the last 10 minutes); 0
    # turns a rule off. Captures within PRIORITY_SPAN_SEC of a priority one are
    # promoted too, so a whole event is kept. Over ARCHIVE_MAX_GB the oldest
    # ordinary captures go first; priority captures go only once they hold
    # more than PRIORITY_SHARE of the archive (or nothing else is left).
    PRIORITY_MIN_SEC: float = 2.0
    PRIORITY_EXCESS_DB: float = 10.0
    PRIORITY_SPAN_SEC: float = 60.0
    PRIORITY_SHARE: float = 0.5
    # Deprecated: the config page's retention field used to write this, but
    # nothing ever read it. The page now writes DB_RETENTION_DAYS; a stored
    # HISTORY_DAYS is carried into it once (see _carry_legacy_history_days) so
    # an existing deployment's value starts working instead of silently
    # reverting to the default.
    HISTORY_DAYS: int = 7
    # Scheduled DB retention: PSD blobs of averaged windows older than
    # DB_RETENTION_DAYS are nulled out every DB_CLEANUP_INTERVAL_SEC; stats
    # rows, detections and minute rollups expire after STATS_RETENTION_DAYS
    # (tone_checks are kept permanently). The loop always runs; the interval
    # is clamped to at least 60 s (pipeline/app.py:_cleanup_loop).
    DB_RETENTION_DAYS: int = 7
    DB_CLEANUP_INTERVAL_SEC: float = 3600.0
    # Storage budgeting (docs/superpowers/specs/2026-09-23-storage-budgeting-design.md).
    # Free space RFObserver defends on STORAGE_PATH's volume (and on DB_PATH's,
    # if that is a different device). 0 = auto: 5% of the volume, at least 2 GB.
    # Below it, automatic captures are evicted oldest first, then PSD history and
    # detections are pruned harder, then recordings are refused, then PSD blobs
    # stop being written. Manual captures are never deleted.
    DISK_MIN_FREE_GB: float = 0.0
    # Rows of avg_windows (stats), detections and avg_minutes older than this
    # are deleted (0 disables). DB_RETENTION_DAYS still governs the PSD blobs.
    STATS_RETENTION_DAYS: int = 730
    # How often the storage governor samples the disk.
    STORAGE_CHECK_SEC: float = 10.0
    # How often the avg_minutes rollup folds newly closed minutes and advances
    # its backfill of older history (0 disables the rollup, which disables the
    # Dashboard's peak finder). The work per tick is bounded by a span and a
    # time budget, so this is a latency knob, not a load knob.
    PEAKS_ROLLUP_INTERVAL_SEC: float = 60.0
    # Grace period after a recording stops before its detections sidecar
    # (<base>.detections.json) is written, so late-arriving burst detections
    # that fall inside the capture window are captured. The captures route
    # treats a capture younger than this as "pending" if no sidecar exists yet.
    DETECTIONS_SIDECAR_GRACE_SEC: float = 3.0

    # WebUI
    WEB_HOST: str = "0.0.0.0"
    WEB_PORT: int = 8080
    # Advertise this sensor on the local network (mDNS, _rfobserver._tcp) so a
    # fleet server on the same subnet finds it. Needs the web UI (WEB_PORT > 0).
    MDNS_ENABLED: bool = True

    # Fleet master. When FLEET_ENABLED, the sensor also starts the fleet
    # server as a separate child process (own session, restarted on exit) on
    # FLEET_PORT, so one box is both a sensor and the fleet front page. The
    # fleet state (its discovered sensors) lives under FLEET_STATE_DIR, and
    # FLEET_MDNS controls whether it discovers sensors over mDNS. Port rule:
    # the fleet takes FLEET_PORT; if the sensor page is on the same port 80,
    # the sensor page moves to 8080. Any other clash is refused (fleet stays
    # off, sensor unaffected).
    FLEET_ENABLED: bool = False
    FLEET_PORT: int = Field(default=80, ge=1, le=65535)
    FLEET_STATE_DIR: str = "fleet"
    FLEET_MDNS: bool = True

    # Display (UI only — never applied to published or stored data)
    #
    # CAL_OFFSET_DB: added to raw dBFS/Hz values in the dashboard so the
    # spectrum/waterfall show absolute dBm/Hz. Unset = uncalibrated dBFS.
    # PSD_SCALE_MIN_DB / PSD_SCALE_MAX_DB: pin the display range (in the
    # displayed unit); unset bounds auto-scale as before.
    CAL_OFFSET_DB: float | None = None
    PSD_SCALE_MIN_DB: float | None = None
    PSD_SCALE_MAX_DB: float | None = None

    # Processing
    # 2048 bins (vs 1024) doubles frequency resolution -- halves the measured-
    # bandwidth error on narrow bursts (a 50 kHz burst is ~4 bins instead of ~2
    # in a 28-56 MHz span) -- at the cost of a larger per-eval FFT/CCL grid.
    NUM_FFT_BINS: int = 2048
    PSD_TIME_RESOLUTION_MS: float = 0.2  # internal PSD grid time resolution
    # Where the PSD grid is computed: "cpu", or "cuda" for the Jetson GPU (needs
    # the library from deploy/build_psd_cuda.sh; on an Orin Nano a 26 Msps chunk
    # took 3 ms instead of 46 ms of worker time). Falls back to the CPU, logged
    # once, when the library or a CUDA device is missing.
    PSD_BACKEND: Literal["cpu", "cuda"] = "cpu"

    # Streaming pipeline
    STREAMING_CHUNK_SLICES: int = 200  # PSD time slices per recv chunk
    # Rolling burst-detection window. At PSD_TIME_RESOLUTION_MS=0.2, 4096 rows =
    # ~819 ms, so a burst must sit comfortably inside the window to be measured
    # at its true duration -- a ~400 ms burst needs a window well over 400 ms, so
    # 4096 (not 2048) is required to measure the long modes to ~1% instead of
    # truncating them ~60%. Cost: the window buffer is 4096 * NUM_FFT_BINS * 4 B
    # (~16.8 MB at 1024 bins) and each eval runs connected-component labeling over
    # ~4.2 M cells; at the ~410 ms eval cadence this is an accepted duty cycle on
    # the field Jetson (the price of measuring ~400 ms bursts).
    BURST_WINDOW_ROWS: int = 4096
    BURST_EVAL_INTERVAL_ROWS: int = 2048  # ~half the window (matches prior ratio)

    # Tone check (antenna / environment diagnostic). When enabled, each
    # averaging interval RFObserver looks for a CW tone at TONE_CHECK_FREQ_HZ
    # (absolute Hz) and records whether it is >= TONE_CHECK_THRESHOLD_DB above
    # the noise floor. Persisted to the tone_checks DB table + logged.
    TONE_CHECK_ENABLED: bool = False
    TONE_CHECK_FREQ_HZ: float = 0.0
    TONE_CHECK_THRESHOLD_DB: float = 10.0

    # Tone detector: records CW tones at TONE_DETECTOR_FREQS (comma-separated
    # Hz; the daily RF-chain linearity check's tones) down to a few dB over
    # their PSD bin's floor, too weak for the burst detector, as Tone
    # detections (or labels the burst rows that already cover them). Watches
    # only those bins of the PSD grid, apart from burst detection and
    # isolation; while on, attribution skips its per-burst tone check.
    # TONE_DETECTOR_THRESHOLD_DB: how far a 1 ms block of the bin must be over
    # the bin's floor to count as on. Read when the pipeline starts.
    TONE_DETECTOR_ENABLED: bool = False
    TONE_DETECTOR_FREQS: str = "914850000,915100000"
    TONE_DETECTOR_THRESHOLD_DB: float = 3.0

    # Cellular UE detector: labels out-of-band LTE/NR uplink (a nearby phone or
    # modem) by its DRX timing. Each uplink report lands as a 1 ms burst of
    # energy across the whole band; pulses on one DRX grid (TS 36.331 cycles,
    # within CELL_GRID_TOL_MS) make a train, written as one Cellular-UE
    # detection (or one per CELL_SEGMENT_SEC of a long train). A pulse is a
    # PSD row band level (the median over bins) CELL_PULSE_RISE_DB over its
    # floor, 0.6 to 2.2 ms long; a train needs CELL_MIN_PULSES pulses (twice
    # that on a grid under 64 ms). Needs PSD rows of 0.25 ms or less (26 MS/s
    # and up at 2048 bins). Read when the pipeline starts. See
    # docs/superpowers/specs/2026-12-18-cellular-ue-detector-design.md.
    CELL_DETECTOR_ENABLED: bool = True
    CELL_PULSE_RISE_DB: float = 6.0
    CELL_GRID_TOL_MS: float = 0.4
    CELL_MIN_PULSES: int = 4
    CELL_SEGMENT_SEC: float = 600.0

    # Recording
    RECORDING_MAX_SEC: float = 30.0  # auto-stop after this duration (0 = no limit)
    RECORDING_RAM_BUFFER: bool = False  # buffer entire capture in RAM, flush on stop
    RECORDING_MEM_FRACTION: float = 0.5  # RAM-mode: max fraction of avail RAM per recording

    # Metrics
    METRICS_ENABLED: bool = False
    METRICS_PORT: int = 9090

    # Burst isolation: cut each picked burst out of the wideband IQ (shift its
    # peak to DC and decimate), save it as SigMF under STORAGE_PATH/bursts/ and
    # offer it to add-on modules. Off by default.
    ISOLATION_ENABLED: bool = False
    # rtl_433 attribution of isolated bursts (model / protocol onto the
    # detection). Turning it on forces isolation on. Off by default.
    ATTRIBUTION_ENABLED: bool = False
    ATTRIBUTION_RTL433_PATH: str = ""  # "" -> auto-discover via find_rtl433
    # Decoders tried on each isolated burst, comma-separated; any left out is
    # not run: ssm (our surrogate smart meters), rfid (UHF RFID readers),
    # tone (unmodulated carriers; off by default, the tone detector below finds
    # the tones that matter), silverspring (rtl_433 SilverSpring-Mesh),
    # ssnmesh (the ssnmesh-like flex decoder), rtl433 (rtl_433's default set, on
    # narrow bursts). Read for every burst.
    ATTRIBUTION_DECODERS: str = "ssm,rfid,silverspring,ssnmesh,rtl433"
    # While isolation is on, the IQ ring keeps at least this many seconds so a
    # burst's samples are still there when detection completes. Live bursts
    # reach isolation 0.5-1.3 s after they start (the rolling detector emits a
    # burst only once it stops growing), so 1.5 s left as little as 129 ms of
    # margin on nano-super; 2.0 s covers that plus one maximum-length burst.
    ISOLATION_LOOKBACK_SEC: float = 2.0
    # Longer bursts are isolated only up to this length.
    ISOLATION_MAX_BURST_SEC: float = 0.5
    # Isolation stays off when its ring plus the worst-case working set (one
    # ISOLATION_MAX_BURST_SEC burst) would exceed this fraction of the RAM
    # available at start. 0.25 leaves room for a RAM-mode recording (up to
    # RECORDING_MEM_FRACTION) and everything else; a box that measures more
    # headroom can raise it. Read when the pipeline starts.
    ISOLATION_RAM_FRACTION: float = 0.25
    # Gate: dB over the noise floor at the burst's peak bin, and the most bursts
    # isolated per second (strongest first).
    ISOLATION_SNR_DB: float = 13.0
    ISOLATION_MAX_PER_SEC: int = 20
    # Skip a candidate this many dB (or more) under another in the same batch
    # that starts within 5 ms and is as long within 20 %: near a transmitter
    # each burst also shows up as spurs and the RX image, which would use up
    # ISOLATION_MAX_PER_SEC. 0: off.
    ISOLATION_COPY_DB: float = 15.0
    # Bursts of ISOLATION_LONG_MS or longer get ISOLATION_LONG_MAX_PER_SEC
    # picks a second of their own before sharing ISOLATION_MAX_PER_SEC. At a low
    # BURST_THRESHOLD_HIGH_DB a busy sensor yields hundreds of 1-5 ms candidates
    # a second, which use up the general budget before a frame such as an
    # 82 ms SSM hop arrives (one transmitter sends about 4 a second). 0: no
    # budget of their own. See docs/debugging/2026-11-18_ssm-coverage-hcro.md.
    ISOLATION_LONG_MS: float = 20.0
    ISOLATION_LONG_MAX_PER_SEC: int = 10

    # High-sensitivity mode: for a run of at most 5 minutes (the daily status and
    # linearity check) the burst threshold drops to HS_BURST_THRESHOLD_DB, the
    # tone detector runs and the isolation budget rises to
    # HS_ISOLATION_MAX_PER_SEC. Started by API, a schedule flag (HS_LEAD_SEC
    # before the capture) or the fleet. Never stored; a restart ends it.
    HS_BURST_THRESHOLD_DB: float = 15.0
    HS_ISOLATION_MAX_PER_SEC: int = 60
    HS_LEAD_SEC: float = 2.0
    # Bounded queues into the isolation worker and the rtl_433 worker.
    ISOLATION_QUEUE_MAX: int = 64
    # Cap on saved isolated-burst files (oldest deleted first).
    BURST_ARCHIVE_MAX_GB: float = 2.0

    # Pipeline liveness watchdog (thread-based; restarts a stalled pipeline).
    # Off by default; when enabled, a daemon thread restarts the pipeline (or,
    # if the loop is wedged, exits the process for systemd) after no forward
    # progress for WATCHDOG_TIMEOUT_SEC.
    WATCHDOG_ENABLED: bool = False
    WATCHDOG_TIMEOUT_SEC: float = 30.0
    WATCHDOG_RESTART_DEADLINE_SEC: float = 10.0
    # How long a watchdog-driven restart waits for the stalled task before
    # cancelling it. This bounds only that wait -- the cancelled pipeline's own
    # teardown (recording finalize, thread joins, final DB drain) is NOT bounded
    # by it, so a restart with a recording in progress or a DB backlog can still
    # exceed WATCHDOG_RESTART_DEADLINE_SEC and escalate to exit 90.
    WATCHDOG_STOP_TIMEOUT_SEC: float = 5.0

    # After crash auto-restart gives up, exit (code 91) a few seconds later so
    # systemd's Restart=on-failure starts a fresh process (fresh USB/SDR state)
    # instead of leaving a live process with the sensor silently inactive.
    EXIT_ON_CRASH_GIVE_UP: bool = True

    # How often to read the SDR's temperature while the sensor is active (s;
    # 0: never). Shown in /api/health and served for Prometheus at
    # /api/metrics/sdr. A B200 read takes a few ms. RTL-SDRs report none.
    SDR_TEMPERATURE_INTERVAL_SEC: float = 15.0

    # Receiver hardware: "uhd" (USRP B2xx) or "rtlsdr" (RTL2832U dongle,
    # capture/rtlsdr_receiver.py; BANDWIDTH 0.9-3.2 MS/s, 2.4 is reliable).
    # MOCK_RECEIVER overrides both.
    RECEIVER: Literal["uhd", "rtlsdr"] = "uhd"
    # Read the USRP in its own process, so a busy pipeline loses no samples
    # (capture/process_receiver.py). Sweeps always read it in this one.
    RECEIVER_PROCESS: bool = True
    RTLSDR_DEVICE_INDEX: int = 0
    RTLSDR_PPM: int = 0  # tuner frequency correction, parts per million

    # Development
    MOCK_RECEIVER: bool = False
    LOG_LEVEL: str = "INFO"

    # ZMS (optional)
    #
    # ZMS_ENABLED is the user-intent flag — True means "start the monitor at
    # boot if settings.zms is also valid". Defaults to False so a fresh sensor
    # does not submit to OpenZMS until explicitly enabled.
    # The /api/zms/{enable,disable} endpoints persist this through .env.
    ZMS_ENABLED: bool = False
    ZMS_ZMC_HTTP: str | None = None
    ZMS_DST_HTTP: str | None = None
    ZMS_IDENTITY_HTTP: str | None = None
    ZMS_TOKEN: SecretStr | None = None
    ZMS_MONITOR_ID: str | None = None
    # When unset, falls back to ``f"RFObs - {HOSTNAME}"`` (see `zms` property
    # below). This shows up as the monitor's display name in OpenZMS.
    ZMS_MONITOR_NAME: str | None = None
    ZMS_MONITOR_SCHEMA_PATH: str | None = None
    ZMS_METRIC_ID: str | None = None
    # An observation whose pwr_avg is above this (same dB scale as pwr_avg and
    # TRIGGER_THRESHOLD_DB) goes out with interference=true and the flag is
    # stored on its averaged window. None turns the check off.
    ZMS_INTERFERENCE_THRESHOLD_DB: float | None = None
    # Burst annotations on the observations (needs ZMS submission on): each
    # burst once, on its window's observation, when its attribution outcome is
    # known or ZMS_ATTRIBUTION_TIMEOUT_SEC passed. An observation's bursts go in
    # one POST at ZMS_ANNOTATION_BATCH, or ZMS_ANNOTATION_FLUSH_SEC after the
    # first was ready. At most ZMS_ANNOTATION_QUEUE_MAX wait; the oldest go first.
    ZMS_ANNOTATIONS_ENABLED: bool = False
    ZMS_ANNOTATION_BATCH: int = Field(default=20, ge=1, le=1000)
    ZMS_ANNOTATION_FLUSH_SEC: float = Field(default=0.5, gt=0.0, le=60.0)
    ZMS_ATTRIBUTION_TIMEOUT_SEC: float = Field(default=10.0, gt=0.0, le=300.0)
    ZMS_ANNOTATION_QUEUE_MAX: int = Field(default=10000, ge=1, le=1_000_000)
    # Only bursts one of these attribution decoders recognised are sent (names
    # as in ATTRIBUTION_DECODERS); every other burst is left out.
    ZMS_ANNOTATION_DECODERS: str = "silverspring,rfid"
    # When set, each annotation asks OpenZMS to also store it as a time-series
    # Value of this metric (its schema picks the fields, by name, from the
    # annotation's value). A field the schema requires that a burst lacks
    # fails the whole batch, so require only fields every burst has.
    ZMS_ANNOTATION_METRIC_ID: str | None = None

    # rf-db (optional): every averaged window's stats go to the Grafana
    # Postgres on node1.
    RFDB_ENABLED: bool = False
    RFDB_HOST: str | None = None
    RFDB_PORT: int = 5433
    RFDB_NAME: str = "nrdz"
    RFDB_USER: str | None = None
    RFDB_PASSWORD: SecretStr | None = None
    RFDB_FLUSH_SEC: float = 5.0

    @model_validator(mode="after")
    def _carry_legacy_history_days(self) -> AppSettings:
        """Let a stored HISTORY_DAYS drive PSD retention.

        The config page's retention field wrote HISTORY_DAYS, which nothing
        read, so the value looked applied while PSD blobs kept aging out at the
        DB_RETENTION_DAYS default. The page now writes DB_RETENTION_DAYS; an
        existing HISTORY_DAYS still in a deployment's .env is honoured here,
        unless DB_RETENTION_DAYS is set explicitly too.
        """
        provided = self.model_fields_set
        if "HISTORY_DAYS" in provided and "DB_RETENTION_DAYS" not in provided:
            object.__setattr__(self, "DB_RETENTION_DAYS", self.HISTORY_DAYS)
        return self

    @property
    def zms_missing(self) -> list[str]:
        """The required ZMS env vars that are unset, in the order they are
        listed on the Config page."""
        required = (
            ("RFOBS_ZMS_ZMC_HTTP", self.ZMS_ZMC_HTTP),
            ("RFOBS_ZMS_IDENTITY_HTTP", self.ZMS_IDENTITY_HTTP),
            ("RFOBS_ZMS_TOKEN", self.ZMS_TOKEN),
            ("RFOBS_ZMS_MONITOR_ID", self.ZMS_MONITOR_ID),
            ("RFOBS_ZMS_METRIC_ID", self.ZMS_METRIC_ID),
        )
        return [name for name, value in required if not value]

    @computed_field  # type: ignore[prop-decorator]
    @property
    def zms(self) -> ZmsSettingsGroup | None:
        """Constructs ZMS settings if all required env vars are set."""
        if (
            self.ZMS_ZMC_HTTP
            and self.ZMS_IDENTITY_HTTP
            and self.ZMS_TOKEN
            and self.ZMS_MONITOR_ID
            and self.ZMS_METRIC_ID
        ):
            return ZmsSettingsGroup(
                zmc_http=self.ZMS_ZMC_HTTP,
                dst_http=self.ZMS_DST_HTTP,
                identity_http=self.ZMS_IDENTITY_HTTP,
                token=self.ZMS_TOKEN.get_secret_value(),
                monitor_id=self.ZMS_MONITOR_ID,
                monitor_name=self.ZMS_MONITOR_NAME or f"RFObs - {self.HOSTNAME}",
                monitor_schema_path=self.ZMS_MONITOR_SCHEMA_PATH,
                metric_id=self.ZMS_METRIC_ID,
            )
        return None

    @computed_field  # type: ignore[prop-decorator]
    @property
    def rfdb(self) -> RfdbSettingsGroup | None:
        """Constructs rf-db settings if host, user and password are set."""
        if self.RFDB_HOST and self.RFDB_USER and self.RFDB_PASSWORD:
            return RfdbSettingsGroup(
                host=self.RFDB_HOST,
                port=self.RFDB_PORT,
                name=self.RFDB_NAME,
                user=self.RFDB_USER,
                password=self.RFDB_PASSWORD,
                flush_sec=self.RFDB_FLUSH_SEC,
            )
        return None
