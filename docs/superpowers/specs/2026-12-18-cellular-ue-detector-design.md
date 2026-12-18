# Cellular UE detector: label out-of-band LTE/NR uplink by its DRX timing

Date: 2026-12-18. Status: design for review.

## Intent and why

At HCRO, NNE60 (hcro-jet-001) sees a nearby cellular UE transmitting outside
902-928 MHz.

- **What it looks like:** each uplink report lands as a 1 ms burst of energy
  across the whole 26 MHz band, about 17 dB over the floor.
- **Timing:** the bursts sit on an 80 ms grid, then a 320 ms grid. That is
  connected-mode DRX (short cycle sf80, long cycle sf320, one PUCCH/SRS
  subframe per on-duration). It was checked against TS 36.331, 36.321 and
  36.213 in `docs/debugging/2026-12-17_nne60-oob-lte-drx.md`.
- **Not recorded today:** the per-bin burst detector (25 dB threshold, a
  per-bin median floor) logs nothing for them.

The user wants these transmissions attributed, so the sensors say what the
energy is. The 1 ms bursts carry no decodable in-band signal, so they can
only be identified by timing.

This is the second of three linked pieces of work.

1. The Dashboard Bursts chart is done (PR #14).
2. This design.
3. Later: a burst threshold of about 8 dB, with unattributed bursts kept
   only as counts. Rows written here are attributed, so they survive that
   change.

## Goals

- Detect full-band pulses: rows where most of the band rises together for
  about 1 ms.
- Group the pulses of one UE into a train by DRX timing, and label the train
  "Cellular-UE".
- Write one detection row per train. This is the user's choice; one row per
  pulse would add about 270k rows a day per UE.
- The rows appear in the Bursts chart, the Detections page, the hourly
  counts and the fleet Detections page through the existing paths. No new UI
  beyond a colour and config fields.
- Cheap enough to run always on a Jetson: one statistic per PSD row.

## Non-goals

- Telling LTE from NR. Their DRX values overlap. The label says "LTE/NR".
- Identifying the band, the operator, or the UE. There is no IQ decode and
  no isolation.
- Detecting in-band cellular signals. There are none in 902-928 MHz.
- Changing the burst detector, its threshold, or attribution.

## Anti-goals

- **False trains from random coincidences:** broadband impulses, the 2 s
  fleet capture start, retunes or overflows. A train needs several pulses on
  one grid before it is written.
- **Swamping the DB:** no row per pulse, and no row for a train shorter than
  the minimum.

## Constraints

- Runs on the event loop in stream order, like the Tone detector
  (`pipeline/tone_detector.py`, `on_result(result, row_sec)`). It must not
  block. Its per-chunk work is O(rows).
- PSD rows are 0.2 ms (`row_sec` from the grid). Grid tolerances are stated
  in rows.
- Grid arithmetic runs on the stream sample clock, not wall time (decided
  after review, my call):
  - Pulse times are `result.chunk_start / sample_rate + row index *
    row_sec`.
  - `capture_time` comes from a sliding-window minimum offset and can step
    by milliseconds between chunks, more than the 0.4 ms tolerance.
  - Wall time (from `capture_time`) is used only when a row is written, to
    stamp its start and stop.
  - A restart of the sample counter (retune, stream restart) is a capture
    break.
- Only supported where rows are short enough (my call):
  - The detector runs only when `row_sec <= 0.25 ms`. That is 26 MS/s and
    up at the default 2048 bins.
  - At longer rows it idles, and its status says why.
  - All gates are stated in time, not rows.
- No emojis. No em-dashes in code, UI or README.

## Approaches considered

- **A, chosen by the user:** a dedicated pulse detector and DRX train tracker
  beside the Tone detector. It reads each chunk's PSD grid, works at today's
  thresholds, and needs no isolation.
- **B, rejected:** lower the burst threshold so the per-bin detector catches
  the pulses, then add a multi-burst timing stage to attribution. It waits on
  the 8 dB work. The per-burst IQ isolation is rate-limited and per-bin, so a
  full-band 1 ms pulse fits it poorly.
- **C, rejected:** offline analysis of IQ captures. It only sees 2 s
  snapshots and is not continuous.

## Design

### Pulse finding (pure, `processing/cell_pulse.py`)

- **Per-row level:** for each PSD row, take the median over bins, in linear
  power, reported in dB. The median rises only when more than half the band
  rises, so a strong narrowband burst does not move it.
- **Floor:** a slow running baseline of the row level, an exponential moving
  average over about 2 s of rows. It is updated only from rows not in a
  pulse.
- **Pulse:** a run of rows whose level is at least `CELL_PULSE_RISE_DB`
  (default 6 dB) over the floor.
  - Its start and end are the first and last such rows.
  - Its length must be within 0.6 to 2.2 ms (one or two subframes plus row
    quantisation).
  - Its rise is the run's peak level over the floor.
- **Measured basis:** in the NNE60 capture, pulses rise 16 to 18 dB and last
  999 to 1183 us, against a quiet floor 0 to 1 dB wide.
- **State across chunks:** a pulse that straddles a chunk boundary is joined.
  A gap in capture time (overflow, retune, standby) closes any open pulse and
  is passed to the tracker as a break.

### Train tracking (pure, `processing/cell_pulse.py`)

Decided after review (my calls):

- **Gaps:** a gap counts only if it is within tolerance of k x an allowed
  cycle. NNE60's first gap of 63 ms is not, so that pulse stays a lone
  candidate and expires.
- **Short grids:** grids under 64 ms need `2 x CELL_MIN_PULSES` pulses,
  because random impulses hit a 10 or 20 ms grid far more often.
- **Candidates:** a candidate with one pulse waits up to 3 x 2560 ms. At
  most 64 candidates are open at once; past that, the oldest is dropped and
  counted.
- **Anchor:** the train's anchor stays at its first pulse. Shrinking the
  grid keeps every earlier pulse on it, so the anchor never needs
  re-fitting.
- **Tuning:** state is not kept per tuning. A retune is a break, so a
  sweeping sensor effectively never confirms a train. The HCRO sensors are
  fixed at 915 MHz.

- **Allowed cycles (ms):** 10, 20, 32, 40, 64, 80, 128, 160, 256, 320, 512,
  640, 1024, 1280, 2048, 2560. That is the union of the `longDRX-CycleStartOffset`
  and `shortDRX-Cycle` values in TS 36.331. A 1 ms subframe grid underlies
  all of them.
- **Candidate trains:** a pulse joins an existing train when its start lies
  within `CELL_GRID_TOL_MS` (default 0.4 ms, 2 rows) of
  `anchor + k * base_ms`, where `base_ms` is the train's grid. Otherwise it
  starts a new candidate.
- **Grid:** the largest allowed cycle that divides every gap seen so far,
  within tolerance. In the NNE60 example it settles on 80 ms, and the
  320 ms gaps are 4 x 80.
- **Cycles seen:** the distinct gap values (as allowed cycles) are kept per
  train, for example `[80, 320]`.
- **Confirmed train:** `CELL_MIN_PULSES` (default 4) pulses on one grid,
  with at least one gap of 10 ms or more. 4 is chosen because the chance of
  4 random impulses falling within 0.4 ms of one grid is negligible.
- **Several UEs:** each pulse is matched against every open train first.
  More than one train can be open, each with its own anchor and grid.
- **Train end:** no on-grid pulse for `max(3 x the largest cycle seen, 2 s)`,
  or a capture break, or the detector stopping.
- **Long trains are split:** a train is written and restarted (same grid and
  anchor) every `CELL_SEGMENT_SEC` (default 600 s), so a UE that stays for
  hours shows up in the Bursts chart within 10 minutes.
- **Discarded:** unconfirmed candidates are dropped when they expire. They
  are only counted in stats.

### Writing rows (`pipeline/cell_detector.py`)

The integration follows `ToneDetector` and is started and stopped beside it.
Each written train is one `detections` row:

- `burst_id`: a new uuid; `model`: "Cellular-UE"; `protocol_id`: NULL.
- `start_time`: the first pulse's start; `stop_time`: the last pulse's end;
  `duration_ms`: their difference.
- `center_freq_hz` and `sdr_center_freq_hz`: the tuned centre.
  `bandwidth_hz`: the sample rate, since the energy fills the band.
- `peak_power_db`: the largest pulse level. `peak_snr_db`: the largest rise
  over the floor.
- `attribution`: JSON in the Tone rows' shape, so existing readers work
  (my call after review):

  ```json
  {"decoded": true, "at": "<iso>", "source": "cell-drx",
   "frames": [{"model": "Cellular-UE", "pulses": n, "grid_ms": g,
     "cycles_ms": [...], "pulse_ms_median": x, "rise_db_median": y,
     "segment": i, "note": "LTE/NR uplink, out of band"}]}
  ```

  `segment` is the segment number within a split train.

  The fleet Detections dialog labels any decoded row "Decoded by rtl_433".
  It changes to name the attribution's `source` when there is one: "Tone",
  "cell-drx" or rtl_433. This is a small UI change beyond the colour.

- **Exclusions:** not linked to `hs_run`, never isolated, never sent to
  OpenZMS. The ZMS decoder list is unchanged.

### Settings (`config.py`, Config page Burst group)

| Setting | Default |
|---|---|
| `CELL_DETECTOR_ENABLED` | True. Cheap; writes only confirmed trains. |
| `CELL_PULSE_RISE_DB` | 6.0 |
| `CELL_GRID_TOL_MS` | 0.4 |
| `CELL_MIN_PULSES` | 4 |
| `CELL_SEGMENT_SEC` | 600 |

Status: `/api/health` (or the existing pipeline stats block) carries the
detector's counters: pulses, candidates, trains written, open trains.

### UI

- `burstColour` gets a fixed colour for "Cellular-UE".
- The Detections page shows the row like any attributed one. Its duration is
  the train's span, and its attribution JSON holds the details.

### Validation

- **Fixture:** derive the per-row median-level series from the NNE60 2 s
  capture (`3227508-hcro-jet-001-20261217T200308000-sched-9ee8bf5f2c7e-0`)
  and store it as a small `.npy` test fixture, about 10k float32 values.
- **Fixture test:** the detector finds the 10 pulses at the times in the
  debugging note, within 0.2 ms. The tracker confirms one train on an 80 ms
  grid with cycles seen [80, 320] (pulse 1, 63 ms early, is not on the grid
  and is left out).
- **Synthetic tests:**
  - random impulses make no train;
  - two interleaved UEs make two trains;
  - a train crossing a chunk boundary;
  - a capture break ends a train;
  - long-train segmentation;
  - narrowband bursts do not move the row median.
- **Hardware:** running it on HCRO sensors needs the user's go-ahead, as
  with any rollout there.

## Left to the builder

- The exact floor tracker: EMA constant and how pulse rows are kept out of
  it.
- Internal data structures and how stats are exposed, within the counters
  named above.
- The colour value for "Cellular-UE".
