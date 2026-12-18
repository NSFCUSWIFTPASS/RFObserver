# Cellular UE Detector Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Detect full-band 1 ms pulses from out-of-band LTE/NR UEs in the PSD rows, group them into DRX trains by timing, and write one "Cellular-UE" detection row per train.

**Architecture:** There are two pure classes in `processing/cell_pulse.py`.

- `PulseFinder` turns a per-row band level into pulses, timed on the stream sample clock.
- `TrainTracker` groups pulses on a DRX grid and emits trains.

`pipeline/cell_detector.py` (`CellDetector`) mirrors `ToneDetector`: the consumer hands it each chunk, and it writes rows. Streaming starts and stops it beside the Tone detector. Settings go in `config.py` and the Config page, and its status in `/api/health`.

**Tech Stack:** Python 3.10+, numpy, aiosqlite, FastAPI/Jinja, vanilla JS.

**Spec:** `docs/superpowers/specs/2026-12-18-cellular-ue-detector-design.md`

## Global Constraints

- **Project rules:**
  - No emojis. No em-dashes in code, UI or README.
  - Stage explicit paths, never `git add -A` or `git add .`. No Claude co-author lines.
  - Run every check in CLAUDE.md order before each commit (ruff check, ruff format --check, mypy, unit, integration). `test_isolation_storage.py::test_storage_tick_under_the_cap_does_not_walk_again` may be deselected (disk nearly full).
- **Clock:**
  - Grid arithmetic uses the stream sample clock: `t_stream = (chunk_start + row * slice_samples) / sample_rate`.
  - `capture_time` (wall) is used only to stamp written rows.
- **Breaks:** a capture break ends every open pulse, candidate and train. A break is any of:
  - a change of center frequency;
  - a change of sample rate or row length;
  - a decreasing `chunk_start`;
  - an inconsistency of more than 5 ms between the wall clock and the stream clock relative to the previous chunk, which catches lost samples on overflow.
- **Row length:** the detector runs only when `row_sec <= 0.00025`. Otherwise it idles, with `disabled_reason = "rows longer than 0.25 ms (<value> ms)"`.
- **Pulses:**
  - Per-row level: the median over bins, in linear power, reported in dB.
  - A pulse is rows whose level is at least `CELL_PULSE_RISE_DB` (default 6.0) over the floor, lasting 0.6 to 2.2 ms.
- **Allowed cycles (ms):** 10, 20, 32, 40, 64, 80, 128, 160, 256, 320, 512, 640, 1024, 1280, 2048, 2560.
- **Grid matching:** a pulse matches a grid when `abs(gap - round(gap/g)*g) <= CELL_GRID_TOL_MS` (default 0.4).
- **Confirming a train:**
  - Confirmed at `CELL_MIN_PULSES` (default 4) pulses, with at least one gap of 10 ms or more.
  - A grid under 64 ms needs `2 * CELL_MIN_PULSES` pulses.
  - A candidate with one pulse waits at most 3 x 2560 ms. At most 64 candidates are open; past that, drop the oldest and count it.
  - The anchor stays at the train's first pulse.
- **Train end and segments:**
  - A train ends after no on-grid pulse for `max(3 * largest cycle seen, 2000 ms)`.
  - It is written and restarted every `CELL_SEGMENT_SEC` (default 600).
- **Row written:**
  - `model = "Cellular-UE"`, `protocol_id = None`.
  - `bandwidth_hz = sample_rate`, `center_freq_hz = sdr_center_freq_hz = tuned center`.
  - `peak_power_db = max pulse level`, `peak_snr_db = max rise`.
  - Attribution JSON:

    ```
    {"decoded": true, "at": iso, "source": "cell-drx",
     "frames": [{"model": "Cellular-UE", "pulses", "grid_ms", "cycles_ms",
       "pulse_ms_median", "rise_db_median", "segment",
       "note": "LTE/NR uplink, out of band"}]}
    ```

- **Settings:**
  - `CELL_DETECTOR_ENABLED: bool = True`, `CELL_PULSE_RISE_DB: float = 6.0`, `CELL_GRID_TOL_MS: float = 0.4`, `CELL_MIN_PULSES: int = 4`, `CELL_SEGMENT_SEC: float = 600.0`.
  - The detector is not run in replay mode, the same as the Tone detector.

## Review Focus

1. A pulse that straddles two chunks must come out as one pulse. Test in Task 1.
2. An overflow (lost samples) mid-train is a break, not a grid shift: the train is written up to the break, and nothing after the break joins it. Test in Task 3.
3. A strong narrowband burst covering 30% of bins for 1 ms makes no pulse. Test in Task 1.
4. A UE that stays for an hour produces 6 rows (10 min segments), not one row at the end. Test in Task 2 on synthetic times.
5. The sensor stopping mid-train writes the confirmed train, and drops an unconfirmed candidate. Test in Task 3.

---

### Task 1: PulseFinder and the NNE60 fixture

**Files:**
- Create: `src/rfobserver/processing/cell_pulse.py`
- Create: `tests/fixtures/cell/nne60_20261217T200308_rowlevel.npz`, made by the script in Step 1
- Create: `tests/fixtures/cell/make_nne60_fixture.py`
- Test: `tests/unit/test_cell_pulse.py`

**Interfaces:**
- Produces:
  - `@dataclass Pulse: start_s: float; end_s: float; level_db: float; rise_db: float`. `start_s` and `end_s` are stream-clock seconds; `duration_ms` is a property.
  - `row_levels_db(grid_db: np.ndarray) -> np.ndarray`: the per-row median over bins, in linear power, returned in dB.
  - `class PulseFinder` with `__init__(self, rise_db: float)`, `feed(self, levels_db: np.ndarray, t0_s: float, row_s: float) -> list[Pulse]` (pulses that ended in or before this chunk) and `reset(self) -> None` (a break: drop the open pulse and keep no floor).
  - Floor: an exponential moving average of levels over non-pulse rows, about 2 s time constant. The first 0.1 s after a reset only seeds the floor and emits no pulses.

- [ ] **Step 1: Make the fixture.**
  - `make_nne60_fixture.py <path to .sc16>` reads the capture `/tmp/claude-1000/s/717287821304/scratchpad/nne60/3227508-hcro-jet-001-20261217T200308000-sched-9ee8bf5f2c7e-0.sc16` (26 MS/s, centre 915 MHz).
  - It computes the PSD grid with `rfobserver.processing.spectral.compute_psd_grid` using the pipeline's defaults at 2048 bins, then `row_levels_db`.
  - It saves `levels` (float32) and `row_s` (float) to the `.npz`.
  - Commit the script and the `.npz`, which must be under 100 KB.
  - The script defines `row_levels_db` locally if Step 3 has not run yet, so the fixture can be made first.
- [ ] **Step 2: Write the failing tests** in `tests/unit/test_cell_pulse.py`:
  - `test_finds_the_ten_nne60_pulses`: feed the fixture in 197-row chunks with `t0_s = i*197*row_s`.
    - Exactly 10 pulses.
    - Start times within 0.25 ms of `[2.2867, 65.2872, 145.2874, 225.2875, 305.2872, 625.2867, 945.2864, 1265.2862, 1585.2857, 1905.2565]` ms.
    - Every `duration_ms` in `[0.6, 2.2]`, and every `rise_db >= 10`.
    - Note: the first pulse at 2.29 ms falls inside the 0.1 s seeding window. Rule: seed the floor from the first 0.1 s using the median rather than suppressing, so pulse 1 is still found. Assert all 10.
  - `test_pulse_across_a_chunk_boundary_is_one_pulse`: a synthetic flat floor of -100 dB, plus a +15 dB 1.0 ms pulse placed across the boundary of two chunks. Expect one pulse of 1.0 ms ±0.2.
  - `test_narrowband_burst_makes_no_pulse`: 30% of bins at +30 dB for 1 ms, computed through `row_levels_db` on a synthetic 2048-bin grid. Expect no pulse.
  - `test_too_long_or_too_short_is_not_a_pulse`: 0.4 ms and 3 ms rises give no pulse.
  - `test_reset_drops_an_open_pulse`: a reset in the middle of a pulse, then the rest of it. Expect no pulse.
- [ ] **Step 3: Run** `PYTHONPATH= .venv/bin/pytest tests/unit/test_cell_pulse.py -q`. Expected: FAIL on import.
- [ ] **Step 4: Implement** `Pulse`, `row_levels_db` and `PulseFinder`.
- [ ] **Step 5: Run** the tests. Expected: PASS.
- [ ] **Step 6: Run all checks, then commit** with message `feat: full-band pulse finder for cellular UE detection`.

### Task 2: TrainTracker

**Files:**
- Modify: `src/rfobserver/processing/cell_pulse.py`
- Test: `tests/unit/test_cell_pulse.py` (extend)

**Interfaces:**
- Consumes: `Pulse` (Task 1).
- Produces:
  - `ALLOWED_CYCLES_MS: tuple[int, ...]`, the 16 values in Global Constraints.
  - `@dataclass Train`, with fields:
    - `pulses: list[Pulse]`;
    - `grid_ms: int`;
    - `cycles_ms: list[int]`, sorted distinct gaps as allowed cycles;
    - `segment: int`, from 0;
    - `start_s` and `end_s`, properties from the pulses.
  - `class TrainTracker`:
    - `__init__(self, *, tol_ms: float, min_pulses: int, segment_s: float)`.
    - `feed(self, pulses: list[Pulse], now_s: float) -> list[Train]`: returns trains that ended or completed a segment by `now_s`.
    - `flush(self) -> list[Train]`: returns confirmed trains (break or stop) and drops candidates.
    - `stats: dict[str, int]`, with keys `pulses`, `candidates`, `dropped_candidates`, `trains` and `open_trains`.
  - Grid rule: the largest allowed cycle that divides every gap of the train within tolerance. A pulse whose gap to the anchor fits no allowed cycle starts a new candidate.

- [ ] **Step 1: Write the failing tests:**
  - `test_nne60_pulses_make_one_train_on_80_ms`: the Task 1 fixture through `PulseFinder` then `TrainTracker`, then `flush()`.
    - One train with `grid_ms == 80`, `cycles_ms == [80, 320]` and 9 pulses (pulse 1 is left out).
  - `test_random_impulses_make_no_train`: 500 pulses at uniformly random times over 600 s (seed 1). Nothing from `feed` or `flush`.
  - `test_two_interleaved_ues_make_two_trains`: grids of 320 ms at phase 0 and 640 ms at phase 117 ms, 20 pulses each. Expect two trains, with grids 320 and 640.
  - `test_short_grid_needs_twice_the_pulses`: 6 pulses on a 20 ms grid give no train; 8 give one.
  - `test_train_ends_after_three_cycles_of_silence`: on a 320 ms grid, the train is returned by `feed` once `now_s` passes the last pulse plus 2.0 s (`max(3*320 ms, 2 s)`), not before.
  - `test_hour_long_train_is_written_in_segments`: a 320 ms grid for 3600 s with `segment_s=600`, fed in 1 s steps. Expect 6 trains, with segments 0 to 5, contiguous, totalling about 11250 pulses.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Run all checks, then commit** with message `feat: DRX train tracker for cellular UE pulses`.

### Task 3: CellDetector, pipeline wiring, settings, status

**Files:**
- Create: `src/rfobserver/pipeline/cell_detector.py`
- Modify: `src/rfobserver/config.py` (settings, next to the Tone detector settings around line 245)
- Modify: `src/rfobserver/pipeline/streaming.py`, mirroring `_tone_detector` at about lines 767-769, 1156, 1170, 1215, 1503-1545, 1757-1774 and 4498-4501
- Modify: `src/rfobserver/web/app.py:208-209` (health body `cell_detector`)
- Modify: `src/rfobserver/web/routes/config.py` (around 199: `cell_detector_enabled`, `cell_pulse_rise_db`, `cell_grid_tol_ms`, `cell_min_pulses`, `cell_segment_sec`)
- Modify: `src/rfobserver/web/templates/config.html` (a "Cellular UE Detector" card after the Tone Detector card, same markup style and copy rules)
- Test: `tests/unit/test_cell_detector.py`, following `tests/unit/test_tone_detector_pipeline.py`

**Interfaces:**
- Consumes: `PulseFinder`, `TrainTracker`, `row_levels_db` (Tasks 1-2).
- Produces:
  - `class CellDetector`:
    - `__init__(self, db, *, rise_db: float, tol_ms: float, min_pulses: int, segment_s: float, meta: Callable[[], dict[str, Any]])`. `meta` returns `sample_rate_hz`, `gain_db` and `device_serial`, the same as `_tone_meta`.
    - `on_result(self, result, row_sec: float) -> None`.
    - `async stop(self) -> None`: flushes and writes the confirmed trains, then awaits pending writes.
    - `stats: dict[str, int]`: the tracker stats plus `chunks`, `breaks`, `skipped` and `rows_written`.
    - `disabled_reason: str | None`.
  - Writing is the same as `ToneDetector._write`/`_insert`: insert the row, then `update_detection_attribution`, in a task scheduled on the loop.
  - Streaming:
    - `self._cell_detector`, `_start_cell_detector()` and `_stop_cell_detector()`, called beside the tone ones.
    - Not started in replay mode.
    - `cell_detector_status() -> dict` with keys `enabled`, `disabled_reason` and `counts`.

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_cell_detector.py`, using a temp `SensorDatabase` and `SimpleNamespace` results that carry `psd_grid.grid`, `psd_grid.freq_axis`, `center_freq_hz`, `capture_time` and `chunk_start`, as the Tone tests do:
  - `test_writes_one_cellular_row_per_train`: a 2048-bin grid at 26 MS/s and `row_sec=0.0002`, with full-band +15 dB, 1 ms pulses on a 320 ms grid for 5 s. Call `stop()`. Expect:
    - one detection row with `model == "Cellular-UE"`;
    - `bandwidth_hz == 26e6`;
    - attribution `source == "cell-drx"` and `frames[0]["grid_ms"] == 320`;
    - `start_time` equal to the first pulse's wall time within 1 ms.
  - `test_overflow_is_a_break`: the same input, but from mid-train `capture_time` jumps 50 ms ahead while `chunk_start` continues. Expect two rows, or one row ending before the jump. No row spans the jump with pulses on both sides counted as one grid.
  - `test_retune_is_a_break`: `center_freq_hz` changes mid-train. The rows end at the retune.
  - `test_stop_drops_unconfirmed_candidates`: 3 pulses, then `stop()`. Expect no row.
  - `test_long_rows_idle_with_a_reason`: with `row_sec=0.002`, `on_result` writes nothing, and `disabled_reason` starts with "rows longer than 0.25 ms".
  - `test_health_reports_cell_detector`: through `create_app` with a stub processor whose `cell_detector_status()` returns a dict. Expect `/api/health` JSON to have `cell_detector`.
  - `test_config_apply_accepts_cell_settings`: follow the existing config-route tests for the tone fields. Applying `cell_detector_enabled=false` and `cell_min_pulses=6` writes them to `.env`.
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement** the detector, settings, wiring, health, config route and Config card. The card copy:
  - toggle "Cellular UE Detector";
  - help line: "Label 1 ms full-band pulses from nearby LTE/NR phones and modems (transmitting outside this band) by their DRX timing. One Cellular-UE detection per train."
  - "Applies at next start (turn Sensor Active off and on).", as on the Tone card.
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Run with the mock receiver** (`PYTHONPATH= RFOBS_MOCK_RECEIVER=true RFOBS_SENSOR_ACTIVE=true RFOBS_WEB_PORT=8888 .venv/bin/rfobserver run` in a fresh `mktemp -d` directory) for 60 s.
  - Check that `/api/health` shows `cell_detector.enabled` true, with counts advancing (`chunks` > 0) and no exceptions in the log. The mock makes no full-band pulses, so `trains` stays 0.
  - Stop it with `fuser -k 8888/tcp`.
- [ ] **Step 6: Run all checks, then commit** with message `feat: cellular UE detector writes Cellular-UE trains (LTE/NR DRX timing)`.

### Task 4: UI labels

**Files:**
- Modify: `src/rfobserver/web/static/shared-charts.js` (`BURST_COLOURS`: add `"Cellular-UE": "#8a63d2"`, and drop `#8a63d2` from `BURST_PALETTE`)
- Modify: `src/rfobserver/web/static/fleet-detections.js:592`
- Test: `tests/unit/test_dashboard_bursts_js.py` (extend); `tests/unit/test_fleet_detections_labels_js.py` (create, node harness, skipped without node)

**Interfaces:**
- Produces:
  - `decodeLabel(rec)` in `fleet-detections.js`, exposed for tests the same way other helpers in that file are. If it has none, move the helper to `shared-charts.js`, which `fleet_detections.html` must load. Check the template, and add the include if it is missing.
  - Its labels:
    - `source === "cell-drx"` gives "Cellular UE (LTE/NR DRX timing)".
    - `source === "tone-detector"`, or the Tone source string actually used in `tone_detector.py` (read it), gives "Tone detector".
    - Otherwise "Decoded by rtl_433".
    - Undecoded gives "rtl_433 ran, nothing decoded", as today.

- [ ] **Step 1: Write the failing tests:**
  - `burstColour("Cellular-UE") == "#8a63d2"`.
  - `decodeLabel({source: "cell-drx"}, true)` gives "Cellular UE (LTE/NR DRX timing)".
  - The Tone source gives "Tone detector".
  - `{}` gives "Decoded by rtl_433".
  - An undecoded record gives "rtl_433 ran, nothing decoded".
- [ ] **Step 2: Run.** Expected: FAIL.
- [ ] **Step 3: Implement**, and use `decodeLabel` at line 592.
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Run all checks, then commit** with message `feat: Cellular-UE colour and decode labels by source`.
