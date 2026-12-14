# Fast retune without re-opening the SDR, and a fleet retune API

Date: 2026-12-14. Branch: `feat/fast-retune` (from main a41fac3).

## Intent

Something outside RFObserver (a script, the fleet, a future scheduler) will move
sensors to another centre frequency and may later move them back. The move has to
be fast. Today every `/config/apply` change, frequency included, re-opens the USRP
(about 2.3 s, measured 2026-12-14 on nano-super's B200mini 322750B), rebuilds every
buffer and restarts the pipeline. The radio itself retunes in about 4 ms for hops
under 100 MHz, and 55 to 130 ms past 100 MHz (AD936x recalibration). The user's
rule: do not open and close the UHD connection unless there is a need.

This is step 1 of a larger change (approach B below): the frequency fast path plus
a fleet API. Step 2, handling gain, sample rate and FFT settings without a re-open,
is a later design.

## Goals

1. A frequency-only change through `POST /config/apply` (body
   `{"frequency_start": F, "frequency_end": F}`) retunes the running stream. There is
   no USRP re-open, no buffer rebuild and no pipeline thread restart.
2. While the retune runs, the pipeline may stall. Nothing at the old frequency is
   labelled with the new one, and nothing at the new one with the old.
3. All metadata produced after the retune describes the frequency the samples were
   actually taken at. That covers PSD results, averaged windows, OpenZMS
   observations and annotations, detections, bursts and attribution, IQ captures and
   recordings, PSD grids, scheduled captures and `/api/identity`.
4. The apply call returns when the retune is done. It reports the tuned frequency
   and the time from which data is at that frequency, so the caller knows when the
   data is valid.
5. A fleet endpoint `POST /fleet/api/retune` retunes a chosen set of sensors in
   parallel and reports a result for each sensor.

## Non-goals

- Gain, sample rate, FFT bins, PSD resolution and thresholds keep today's full
  reconfigure. That is step 2.
- Moving between single frequency and sweep (`FREQUENCY_STEP > 0`) keeps today's
  behaviour. The pipeline class differs: streaming for single frequency, batch
  `ContinuousProcessor` for sweeps.
- The batch sweep pipeline (`ContinuousProcessor`) is unchanged.
- Time-synchronised retunes across sensors ("all at device time T"). The fleet sends
  in parallel, but each sensor retunes when its request arrives.
- Automatic return to the previous frequency (expiry). The driver sends a second
  retune.
- A fleet UI control. The API is the deliverable; a UI can follow.
- Tuning while the stream keeps running and cutting samples by device time
  (approach C). Rejected.

## Anti-goals (a failure even if it "works")

- Any PSD row, window, observation, capture, burst or detection carrying a centre
  frequency other than the one its samples were taken at.
- A recording, IQ capture, pre-roll, isolation cut or scheduled cut that mixes
  samples from two tunings.
- The retune path silently re-opening the device (it would "work", just slowly).
- A retune that leaves the pipeline wedged, for example the receiver thread waiting
  on a lossless lead that never comes, or the apply call hanging with no timeout.

## Constraints

- Python 3.10 compatible. The checks in CLAUDE.md must all pass: ruff check, ruff
  format, mypy, unit and integration tests.
- UHD is not a pip dependency. Unit tests use the mock receiver and fakes; hardware
  verification is on nano-super's B200mini (not on HCRO sensors).
- Receivers: the USRP `Receiver`, `RtlSdrReceiver` and `MockReceiver`. The replay
  receiver has no retune; see Replay below.
- The settings, naming and health-key conventions of the codebase (UPPER_CASE
  settings, `_sec` and `_ms` suffixes, `_hz` for frequencies).

## Approaches considered

- **A. Frequency fast path only.** Frequency-only changes retune through a separate
  tune path; everything else re-opens as today.
- **B. A, then per-setting handling.** Each setting is classed by what it really needs
  (retune, a radio call, a buffer rebuild, a re-open), and the device is re-opened
  only when nothing else fits.
- **C. Tune without stopping the stream.** Keep streaming through the tune and drop
  samples by device time until lock. It saves about 0.5 ms a hop. It needs an exact
  cut point and a settling time nobody has measured.

**Picked: B, starting with the frequency fast path (this document).** This is the
user's choice. B matches "don't open and close UHD unless there is need" across all
settings, and the frequency step delivers the speed on its own.

## How it works today (what this touches)

- `web/routes/config.py` `apply_config` sets the settings attributes. If any changed
  attribute is in `pipeline_fields` (which includes `FREQUENCY_START/END/STEP`), it
  calls `processor.reconfigure()`, then persists the settings to `.env`
  (except during a replay).
- `StreamingProcessor.reconfigure()` increments `_config_generation` and ends
  high-sensitivity ("retune"). The generation counter is read by:
  - the receiver loop, which stops the stream, stops the schedule engine
    ("retuned"), calls `_reconfigure_receiver()` (the full `initialize()`, i.e. a new
    `MultiUSRP`), then `_recompute_chunk_params()` and `_compute_lead_limit()`;
  - the dispatch loop, which rebuilds the grid config and takes `center_freq` from
    the frequency list. This is the thread that labels PSD results;
  - the burst loop, which rebuilds the burst config and resets the rolling detector;
  - `_wait_for_burst_lead`, which stops waiting on a generation change.
- The receiver loop's `_ensure_streaming(target)` already retunes with no re-open:
  `stop_streaming()` then `start_streaming(freq)`. `start_streaming` calls
  `set_rx_freq`, waits for `lo_locked` (1 s cap) and issues `start_cont`. The USRP
  and RTL-SDR receivers both tune inside `start_streaming`.
- **Chunks do not carry their frequency.** The chunk queue item is
  `(buf, recv_time, chunk_start, capture_time)`. The dispatch thread labels results
  with the `center_freq` it computed at the last generation change, so chunks queued
  before a reconfigure but dispatched after it get the new frequency. This is a
  pre-existing labelling race; this design removes it.
- Several places read `settings.FREQUENCY_START` at the time they finish, not the
  frequency of their samples:
  - recording finalize: the IQ capture `meta.json` `center_freq_hz` and the
    `insert_iq_capture` `sdr_center_freq_hz`;
  - the PSD grid `write_meta` `center_freq_hz`;
  - the burst detector's `center_freq` when it is created.
- The pre-trigger ring (`_pre_trigger_buf`) holds the last `TRIGGER_PRE_SEC` (or the
  isolation lookback) of samples, by stream position. Recording pre-roll, isolation
  cuts and scheduled cuts read from it by position.
- `stop_streaming()` does not drain the stream. Measured: up to 9k samples (0.34 ms)
  stay buffered at 26 Msps, and up to 265k (4.7 ms) at 56 Msps. They are read after
  the next `start_cont` and currently land at the start of the new tuning.
- The result loop already flushes the averaged window and ends high-sensitivity when
  `result.center_freq_hz` changes. That is correct once results carry the right
  frequency.

## Design

### 1. Classifying the change (config route)

In `apply_config`, after the settings are applied:

- **Retune** when all of these hold:
  - the changed set is not empty and is a subset of `{FREQUENCY_START, FREQUENCY_END}`;
  - before and after, the frequency list is a single frequency (`FREQUENCY_STEP <= 0`
    or `FREQUENCY_END <= FREQUENCY_START`);
  - the processor has a `retune` method;
  - no replay is active.

  The route calls `await processor.retune(new_freq_hz, timeout_sec=...)`, where
  `new_freq_hz` is the new `FREQUENCY_START`.
- Otherwise it does today's `reconfigure()`, unchanged.
- Changes outside `pipeline_fields` (for example a ZMS field) that arrive in the same
  body as a frequency change do not prevent the fast path. Only pipeline fields other
  than `FREQUENCY_START/END` force the full reconfigure.
- Validation: a frequency the receiver cannot tune to returns 400 before anything
  changes. The frequency range check moves ahead of the settings-mutation loop, so a
  rejected body leaves no field applied. The USRP range comes from the device (`get_rx_freq_range`), or from a
  static per-receiver range when no device is open.
- Persistence is unchanged: the new frequency is written to `.env`, so a restart comes
  back at the last tuned frequency.

### 2. `StreamingProcessor.retune()`

- A new counter, `_tune_generation`, separate from `_config_generation`, plus a
  pending target frequency and a completion handle. A `concurrent.futures.Future` set
  from the receiver thread and awaited with `asyncio.wrap_future` is one option; the
  builder may choose.
- `retune()`:
  1. ends high-sensitivity now ("retune"), as `reconfigure()` does;
  2. sets the target and bumps `_tune_generation`;
  3. waits for the receiver thread to report, with a timeout (default 5 s);
  4. returns the result (below).

  A second retune while one is pending replaces the target. Both callers get the final
  result; the first does not fail.
- **Standby.** In Standby there is no processor, so the route's existing path applies:
  the settings are updated and persisted, and the next activation tunes there. The
  response has `"retune": {"applied": "settings"}` and no radio timings. If a
  processor exists but its receiver loop is not running (stopping or crashed),
  `retune()` returns the same `applied: "settings"` result immediately and does not
  wait.
- **Interaction with a full reconfigure (my call).** If `_config_generation` changes
  while a retune is pending, the reconfigure wins. It re-opens the device and tunes to
  the settings frequency, which already holds the retune target. The pending retune
  completes with `applied: "reconfigure"` once the reconfigured stream reaches
  LO lock, with the same fields filled. A retune that arrives during a reconfigure
  waits for it, then runs as normal (usually as a no-op, because the stream is
  already at the target).
- **Tune failure (my call).** If tuning raises (`set_rx_freq` or `start_streaming`),
  the receiver loop catches it inside the retune step. It does not reach the loop's
  crash handler. It retunes to the previous frequency and completes the retune with
  an error. The route then restores `FREQUENCY_START/END` to their previous values,
  does not persist them, and answers 502 with `detail`. If restoring the old frequency
  also fails, the loop falls back to a full reconfigure, which re-opens the device. A
  failed tune never leaves `.env` or `/api/identity` naming a frequency the radio is
  not at.
- **Source of truth.** `settings.FREQUENCY_START` is the target. The health
  `tuning.center_freq_hz` is what the radio is at (the read-back of the last tune).
  They differ only during a retune.

### 3. Receiver loop

At the top of each chunk iteration, and in the dwell loop's break condition, a
`_tune_generation` change is handled like this:

1. **Stop and drain.** `stop_streaming()`, then read and discard whatever the stream
   still holds until a read returns nothing. Per the measurements, a 10 ms per-read
   timeout is enough. This drain belongs inside `stop_streaming()` so that every stop
   (sweep steps and the full reconfigure included) stops leaking old-frequency samples
   into the next tuning. The drain is a property of the receiver: the USRP drains, the
   RTL-SDR and mock receivers do what makes sense for them.
2. **End anything that spans tunings:**
   - the schedule engine stops its runs with the existing reason "retuned";
   - an active recording is finalized now (see 5);
   - high-sensitivity has already ended.
3. **Tune.** `start_streaming(new_freq)` tunes, waits for the LO lock and starts the
   stream. The receiver records:
   - `lo_lock_ms` (also flag a lock timeout). Fields a receiver cannot report are
     `null`: the RTL-SDR has no lock sensor or read-back, and the mock has no device
     time. A `null` `lo_locked` means "not reported", not "unlocked". The receiver
     protocol gains an optional `last_tune` attribute (`None` when unsupported), read
     with `getattr`, so the Protocol stays compatible;
   - the tuned frequency read back (`get_rx_freq`), so the result reports what the
     hardware actually tuned to;
   - the device time at lock: `get_time_now()`, read after `lo_locked` is true and
     before `start_cont`. Every sample streamed afterwards is post-lock and has a device
     time at or after this. That gives `valid_from_utc` exactly, with no wait for data.
     The RTL-SDR has no lock sensor or device clock, so it uses the host time after
     `rtlsdr_set_center_freq` returns, and `lo_locked` is `null`.
4. **Mark the boundary.** Store the tune boundary: the stream position
   (`_pre_trigger_buf.total_written` at the restart), the frequency and the
   time. A short history of boundaries, of the ring's length, lets readers of the ring
   clip at the boundary (see 6).
5. **Tag every chunk** with the frequency it was received at: the queue item gains
   `center_freq_hz`. The dispatch thread labels results from the item, not from its
   own copy. The same tag goes to the module manager, the schedule engine (which
   already receives `center_freq` per chunk) and the burst thread items (which
   already carry `freq_hz`).
6. **Complete the retune at LO lock.** This is the user's decision (2026-12-14):
   return as soon as the LO is locked and the stream has been restarted, without
   waiting for data. Set the completion with:
   - `center_freq_hz`: the tuned frequency read back;
   - `requested_hz`;
   - `lo_lock_ms`;
   - `stall_ms`: the time from the receiver thread taking the retune to `start_cont`,
     which is the pipeline's gap;
   - `valid_from_utc`: the device time at lock, converted to UTC the way the capture
     clock does it (`capture/clock.py`);
   - `stream_position`: the ring position where the new tuning starts, which is
     `total_written` at the restart.

   The boundary (step 4) is recorded at that same position, because no new samples
   have been written yet. Caveat: `lo_locked` means the synthesizer is locked, not
   that the signal has fully settled. Settling is unmeasured; see Open.

**What a retune does not do:** it does not call `_reconfigure_receiver()`,
`_recompute_chunk_params()` or `_compute_lead_limit()`, and it does not bump
`_config_generation`. The ring, the buffer pool and the PSD and burst configs are
kept, because the sample rate and FFT size are unchanged.

### 4. Dispatch, burst and result threads

- **Dispatch:** uses the chunk's `center_freq_hz` for each result. Its
  generation-change branch no longer sets the frequency.
- **Burst:** when an item's `freq_hz` differs from the detector's centre, the rolling
  detector is reset, as it already is for an axis change. Bursts never straddle a
  retune. Bursts the detector has already completed keep the frequency they were
  detected at.
- **Result loop:** unchanged. It already flushes the window and ends high-sensitivity
  when `center_freq_hz` changes. The flushed window carries the old frequency and the
  next window the new one. This also covers OpenZMS observations and annotations.
- **Tone detector:** no change. It already re-places each listed frequency when
  `result.center_freq_hz` changes. It finalizes the old tracker, and a tone outside the
  new band shows as "out of band" (`pipeline/tone_detector.py` `_track`).

### 5. Recordings and captures

- A recording (trigger-initiated or manual) that is active at a retune is finalized at
  the boundary with `stopped_reason: "retune"`. If continuous triggering is on, the
  trigger re-arms on the new frequency.
- When a recording starts, it records the centre frequency of its first chunk.
  Finalize uses that value for `meta.json` `center_freq_hz`, the
  `insert_iq_capture(sdr_center_freq_hz=...)` row and the PSD grid `write_meta`. It
  stops reading `settings.FREQUENCY_START` at finalize.
- **Pre-roll:** a recording starting just after a retune takes pre-roll only from
  samples after the boundary, so its pre-roll may be shorter than `TRIGGER_PRE_SEC`.
  Its metadata already reports the actual span.

### 6. Readers of the ring (isolation, scheduled cuts)

- Isolation lookback cuts and scheduled-capture cuts are clipped at the most recent
  boundary at or before their end. A cut that would start before the boundary starts
  at it. A burst detected before the boundary but cut after it reads its own samples,
  which are older than the boundary and still in the ring; only cuts that cross a
  boundary are clipped.
- The schedule engine already stops runs with "retuned" at a reconfigure. A retune
  does the same, and the next run starts on the new frequency.

### 7. Response of `/config/apply` on the fast path

```json
{
  "status": "ok",
  "changed": ["FREQUENCY_START", "FREQUENCY_END"],
  "retune": {
    "applied": "radio",
    "center_freq_hz": 2450000000.0,
    "requested_hz": 2450000000,
    "lo_lock_ms": 105.7,
    "lo_locked": true,
    "stall_ms": 112.3,
    "valid_from_utc": "2026-12-14T18:03:21.402113+00:00",
    "stream_position": 123456789
  }
}
```

- Today's response (`status`, `changed`) is unchanged for full reconfigures.
- If the retune times out, the route answers 504 with `detail`. The settings stay
  applied, the pipeline keeps trying, and `/api/health` shows the state (below).
- If the LO does not lock within its 1 s cap, the result has `lo_locked: false`. The
  stream still starts, as today, and a warning is logged.

### 8. Health

`/api/health` gains a `tuning` object:

- `center_freq_hz`;
- `last_retune_utc`;
- `last_retune` (the result above);
- `retunes_total`;
- `full_reconfigures_total`.

The last counter exists so a slow path that sneaks in shows up.

### 9. Fleet API: `POST /fleet/api/retune`

- Body: `{"sensors": ["hcro-jet-001", ...], "frequency_start": F, "frequency_end": F}`.
  `frequency_end` defaults to `frequency_start`. The fleet always sends both, so a
  stale `FREQUENCY_END` on a sensor cannot leave it ambiguous. A direct
  `/config/apply` caller should also send both (documented). The fast path applies
  whenever the resulting frequency list is the single frequency `[FREQUENCY_START]`. `sensors` is required and must name
  known sensors (the same checks as `/fleet/api/schedules`).
- The fleet sends `POST config/apply` with `{"frequency_start", "frequency_end"}` to
  every sensor in parallel (`asyncio.gather` and `hub.send`). The hub timeout for this
  call must cover the sensor's retune wait (at least 7 s), so it does not use the
  default 5 s `TIMEOUT_SEC`.
- Response: `{"results": {id: {"ok", "status", "detail", "retune", "elapsed_ms"}}}`.
  The HTTP status follows the schedules endpoint:
  - 200 if any sensor succeeded;
  - 400 if all failed and any of them with a 4xx;
  - otherwise 502.

  `retune` is the sensor's block as returned. A sensor that did a full reconfigure
  instead (for example because it is sweeping) reports `ok: true` with no `retune`
  block, and the fleet adds a warning for it.
- There is no rollback across sensors: a partial result is reported, and the caller
  decides.
- Documented in `docs/retune-api.md`, next to `high-sensitivity-api.md` and
  `schedules-api.md`.

### 10. Replay

During a replay, `settings` holds the capture's tuning. A frequency change during a
replay behaves as today: no fast path, no persistence. The replay receiver gets no
retune.

## Testing

- **Unit tests with the mock receiver and fake timing:**
  - a frequency-only apply calls `retune` and never `_reconfigure_receiver`, verified
    with a counter or spy;
  - a gain change still reconfigures;
  - a frequency change with a step does the full reconfigure;
  - results before and after the boundary carry the old and new frequencies, with no
    result mislabelled across the boundary. This covers the queued-chunk race:
    enqueue chunks, retune, then dispatch;
  - a recording active at a retune is finalized with "retune" and its metadata has
    the old frequency; one started after it has the new frequency and its pre-roll is
    clipped at the boundary;
  - the burst detector resets on a frequency change, and no burst spans the boundary;
  - an isolation or scheduled cut crossing the boundary is clipped;
  - `retune` while in Standby updates the settings only;
  - a retune timeout returns 504, and a second retune while one is pending works;
  - the fleet endpoint covers the parallel fan-out, a partial failure, an unknown
    sensor and the long timeout (with respx);
  - the health `tuning` counters.
- **Hardware, on nano-super's B200mini:**
  - retune 915 to 941 MHz to 2450 MHz and back. Record `stall_ms` and `lo_lock_ms`,
    and confirm there was no device re-open in the log ("Initializing USRP hardware"
    must not appear);
  - confirm the averaged windows, PSD frames and a triggered capture's metadata match
    the tuned frequency;
  - confirm no overflow storm after the retune.

  Expected (from the 2026-12-14 benchmark), with the call returning at lock:
  `stall_ms` and the apply round trip are about 5 to 10 ms for hops under 100 MHz,
  about 55 to 110 ms past 100 MHz, and up to about 150 ms for hops of 500 MHz or more,
  plus HTTP overhead. Lower sample rates recalibrate more slowly: about 105 ms at
  26 Msps against 55 ms at 56 Msps.

## Left to the builder

- The exact synchronisation primitive between the route and the receiver thread.
- Where the boundary history lives, and its exact shape.
- The drain implementation for each receiver.
- Log wording.
- Whether retune validation uses the live device range or a static range when the
  device is closed.
- Splitting the work into commits and tasks (the plan).

## Open, not decided here

- Settling time after `lo_locked` is not measured. If later measurement shows the
  first few milliseconds after lock are bad, the boundary can be moved forward by a
  settle interval. The boundary design makes that a one-line change.
- Step 2 (gain, sample rate and FFT settings without a re-open) is a separate design.
