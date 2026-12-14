# Fast Retune Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A frequency-only `/config/apply` retunes the running stream at LO lock, with
no USRP re-open. All metadata follows the tuning. `POST /fleet/api/retune` retunes
selected sensors in parallel.

**Architecture:**
- A second counter, `_tune_generation`, sits next to `_config_generation`. The
  receiver thread handles it with the existing stop, tune and start path, and
  completes a future the route awaits.
- Every chunk is tagged with the frequency it was received at, so the dispatch, burst
  and recording paths label from the data, not from `settings`.
- The ring records retune boundaries, so pre-roll and isolation cuts never cross one.

**Tech Stack:** Python 3.10+, FastAPI, httpx/respx, UHD Python bindings (faked in
unit tests), pytest-asyncio.

**Spec:** `docs/superpowers/specs/2026-12-14-fast-retune-design.md` (approved 2026-12-14)

## Global Constraints

- Python 3.10 compatible. Before every commit, run all of these:
  - `ruff check src/ tests/`
  - `ruff format --check src/ tests/`
  - `PYTHONPATH= .venv/bin/mypy src/rfobserver/`
  - `PYTHONPATH= .venv/bin/pytest tests/unit/ -x -q`
  - `PYTHONPATH= .venv/bin/pytest tests/integration/ -x -q`
- Commit and push rules:
  - stage explicit paths only (never `git add -A` or `git add .`);
  - no Co-Authored-By or other attribution lines;
  - no emojis, and no em-dashes in code, UI or docs.
- Settings are UPPER_CASE. Health and response keys use `_hz`, `_ms`, `_sec` and
  `_utc` suffixes.
- The retune path must never call `Receiver.initialize()`, `_reconfigure_receiver()`,
  `_recompute_chunk_params()` or `_compute_lead_limit()`, and must never bump
  `_config_generation`.
- The call returns at LO lock: `valid_from_utc` is the device time at lock, read
  after `lo_locked` and before `start_cont`.
- On a failed tune: retune back to the old frequency, restore
  `FREQUENCY_START/END`, do not persist, and answer 502. If going back also fails,
  fall back to a full reconfigure.
- No hardware runs on the HCRO sensors. Hardware verification is on nano-super's
  B200mini (`ocollaco@192.168.97.153`, serial 322750B).

## Review Focus

1. A burst detected before a retune whose padded cut ends after it must not include
   new-frequency samples. Its end is clipped. Tested in Task 5
   (`test_isolation_cut_clipped_at_boundary_on_both_sides`).
2. Many retunes in a row (a driver hopping every 100 ms) must not leak futures or
   boundaries, and the last one wins. Tested in Task 4
   (`test_rapid_retunes_last_wins_no_leak`).
3. A retune to the frequency the radio is already on returns quickly with a result,
   not a hang. Tested in Task 4 (`test_retune_to_same_frequency_completes`).
4. A frequency body that also changes `GAIN` takes the full reconfigure, not the fast
   path. Tested in Task 6 (`test_frequency_plus_gain_reconfigures`).
5. A body with `frequency_start` only, on a sensor whose `FREQUENCY_END` is still above
   it with `FREQUENCY_STEP <= 0`, is single-frequency and takes the fast path. Tested
   in Task 6 (`test_start_only_body_is_fast_path`).

---

## File map

| File | Change |
|---|---|
| `src/rfobserver/capture/tuning.py` (new) | `TuneInfo` dataclass, `RetuneResult` dataclass |
| `src/rfobserver/capture/receiver.py` | USRP: drain in `stop_streaming`, `last_tune` set in `start_streaming`, `rx_freq_range()` |
| `src/rfobserver/capture/mock_receiver.py`, `rtlsdr_receiver.py` | `last_tune`, `rx_freq_range()` |
| `src/rfobserver/capture/buffer.py` | `CircularBuffer.mark_boundary`, `boundary_in` |
| `src/rfobserver/pipeline/streaming.py` | chunk frequency tag; `retune()`; receiver-loop tune handling; recording centre; burst reset; pre-roll clip; tuning status |
| `src/rfobserver/pipeline/isolation.py` | clip cut ranges at ring boundaries |
| `src/rfobserver/web/routes/config.py` | classify the change, validate before mutating, await the retune, revert on failure, response |
| `src/rfobserver/web/app.py` | `body["tuning"]` in health |
| `src/rfobserver/fleet/app.py` | `POST /fleet/api/retune` |
| `src/rfobserver/fleet/sensors.py` | `send(..., timeout=)` parameter |
| `docs/retune-api.md` (new) | the sensor and fleet retune API |

---

### Task 1: Tune info and drain in the receivers

**Files:**
- Create: `src/rfobserver/capture/tuning.py`
- Modify: `src/rfobserver/capture/receiver.py` (`start_streaming` ~227, `stop_streaming` ~298, protocol ~40-80)
- Modify: `src/rfobserver/capture/mock_receiver.py`, `src/rfobserver/capture/rtlsdr_receiver.py`
- Test: `tests/unit/test_receiver_tune.py` (new; reuse the UHD fakes pattern of `tests/unit/test_receiver_gaps.py`)

**Interfaces:**
- Produces:
  ```python
  @dataclass(frozen=True)
  class TuneInfo:
      requested_hz: int
      center_freq_hz: float | None      # hardware read-back; None if not reported
      lo_locked: bool | None            # None = receiver has no lock sensor
      lo_lock_ms: float | None
      locked_device_time: float | None  # device seconds at lock; None without a device clock
      locked_host_time: float           # time.time() at lock
  ```
  - Every receiver has the attribute `last_tune: TuneInfo | None`, set by each
    `start_streaming(center_freq_hz)` before streaming starts.
  - Every receiver has `rx_freq_range() -> tuple[float, float]`:
    - USRP: from `usrp.get_rx_freq_range(0)` (`.start()`, `.stop()`) when open;
      otherwise `(70e6, 6e9)`.
    - RTL-SDR: `(24e6, 1.766e9)`.
    - Mock: `(0.0, 1e12)`.
  - The USRP `stop_streaming()` drains: after `stop_cont` it calls
    `rx_streamer.recv(scratch, md, 0.01)` until it returns 0. It stops early after
    1.0 s and logs a warning. The scratch buffer is preallocated at
    `get_max_num_samps()`.
  - Mock and RTL-SDR: `stop_streaming` is unchanged (nothing to drain).
- `IReceiver` Protocol: add `last_tune: TuneInfo | None` and `rx_freq_range()`. All
  three receivers implement them. The replay receiver gets `last_tune = None` and the
  Mock range.

- [ ] **Step 1: Write failing tests** in `tests/unit/test_receiver_tune.py`:
  - `test_usrp_start_streaming_records_tune_info`: a fake usrp whose `lo_locked` turns
    true on the 3rd poll, `get_rx_freq` returns 915000123.0 and `get_time_now()` returns
    a TimeSpec of 1000.5 s. Assert `last_tune.requested_hz == 915_000_000`,
    `center_freq_hz == 915000123.0`, `lo_locked is True`, `lo_lock_ms >= 0` and
    `locked_device_time == 1000.5`. Assert `get_time_now` was called before the
    `start_cont` stream command (record the call order in the fake).
  - `test_usrp_lock_timeout_sets_unlocked`: `lo_locked` never true (monkeypatch the
    1.0 s cap to 0.01). Assert `last_tune.lo_locked is False` and the stream still
    started.
  - `test_usrp_stop_streaming_drains`: the fake streamer has 3 packets queued after
    `stop_cont`, then returns 0. Assert all were read and `recv` was called with a
    0.01 timeout.
  - `test_mock_and_rtl_tune_info_nullable`: the Mock `last_tune` has
    `lo_locked is None`, `locked_device_time is None` and `center_freq_hz == requested`.
    RTL-SDR (with the ctypes lib faked as in `test_rtlsdr_receiver.py`) has
    `lo_locked is None` and `center_freq_hz` from `rtlsdr_get_center_freq`.
  - `test_rx_freq_range_defaults`: the three receivers return the ranges above when no
    device is open.
- [ ] **Step 2: Run** `PYTHONPATH= .venv/bin/pytest tests/unit/test_receiver_tune.py -q`. Expected: fails (no `tuning` module).
- [ ] **Step 3: Implement** `tuning.py`, then the receiver changes. In the USRP
  `start_streaming`, read `get_rx_freq(0)`, `get_time_now().get_real_secs()` and
  `time.time()` after the lock loop and before `issue_stream_cmd(start_cont)`.
- [ ] **Step 4: Run** the new tests, then `tests/unit/test_receiver_gaps.py tests/unit/test_rtlsdr_receiver.py tests/unit/test_receiver_close.py`. Expected: pass.
- [ ] **Step 5: Run all checks, then commit:**
  ```bash
  git add src/rfobserver/capture/tuning.py src/rfobserver/capture/receiver.py src/rfobserver/capture/mock_receiver.py src/rfobserver/capture/rtlsdr_receiver.py src/rfobserver/capture/replay_receiver.py tests/unit/test_receiver_tune.py
  git commit -m "capture: receivers report tune info at LO lock; USRP stop drains old samples"
  ```

### Task 2: Retune boundaries in the ring

**Files:**
- Modify: `src/rfobserver/capture/buffer.py` (`CircularBuffer`, ~203-340)
- Test: `tests/unit/test_ring_boundaries.py` (new)

**Interfaces:**
- Produces:
  - `CircularBuffer.mark_boundary() -> int`: records `total_written` as a boundary
    and returns it. Thread-safe under the ring's existing lock. Boundaries older than
    `total_written - capacity` are pruned at each mark.
  - `CircularBuffer.boundary_in(start: int, end: int) -> int | None`: the latest
    boundary `b` with `start < b < end`, or None.
  - `clear()` drops all boundaries.

- [ ] **Step 1: Write failing tests:**
  - `test_boundary_in_finds_latest_inside_range`: write 100, mark (100), write 50, mark
    (150), write 10. Assert `boundary_in(90, 160) == 150`, `boundary_in(90, 120) == 100`,
    `boundary_in(100, 120) is None` (the start equals the boundary) and
    `boundary_in(0, 100) is None` (the end equals the boundary).
  - `test_boundaries_pruned_past_capacity`: capacity 64, mark at 10, write 200, mark.
    Assert there is one boundary in an internal count (`len(ring._boundaries) == 1`).
  - `test_clear_drops_boundaries`.
- [ ] **Step 2: Run** `PYTHONPATH= .venv/bin/pytest tests/unit/test_ring_boundaries.py -q`. Expected: fail.
- [ ] **Step 3: Implement** with a `collections.deque[int]`.
- [ ] **Step 4: Run** the tests and `tests/unit/test_isolation_ring.py`. Expected: pass.
- [ ] **Step 5: Run all checks, then commit:**
  ```bash
  git add src/rfobserver/capture/buffer.py tests/unit/test_ring_boundaries.py
  git commit -m "capture: CircularBuffer records retune boundaries"
  ```

### Task 3: Every chunk carries its frequency

This removes the pre-existing labelling race: chunks queued before a reconfigure but
dispatched after it get the new frequency. It also makes recordings, grids and bursts
label from the data.

**Files:**
- Modify: `src/rfobserver/pipeline/streaming.py`:
  - the receiver loop's chunk enqueue, ~2160-2180;
  - the dispatch loop, ~3519-3700;
  - the burst loop, ~3810-3880;
  - `_begin_recording` ~2441, the recording finalize meta ~3239 and the DB insert ~3311;
  - the grid `write_meta` ~2934.
- Test: `tests/unit/test_chunk_frequency.py` (new)

**Interfaces:**
- Produces:
  - The chunk queue item becomes `(buf, recv_time, chunk_start, capture_time, center_freq_hz: int)`.
  - `StreamingProcessor._tuned_hz: int`: the frequency the receiver is currently
    streaming at. It is set by the receiver thread in `_ensure_streaming` and read by
    `_begin_recording`.
  - `StreamingProcessor._recording_center_hz: int`: set in `_begin_recording` from
    `_tuned_hz`. Used by the finalize meta `center_freq_hz`,
    `insert_iq_capture(sdr_center_freq_hz=...)` and `psd_grid.write_meta(center_freq_hz=...)`,
    replacing `settings.FREQUENCY_START` in those three places.
  - Dispatch: each result's `center_freq_hz` is the chunk's tag. The
    generation-change branch no longer computes `center_freq`.
  - Burst loop: when `freq_hz` of an item differs from the detector's centre, set
    `rolling_detector = None` (log "Burst detection: centre changed; new window"). The
    new detector is built with `center_freq_hz=freq_hz` from the item, not from
    `freqs[0]`.

- [ ] **Step 1: Write failing tests**, driving the dispatch and burst code with
  hand-built items. Follow the processor construction in
  `tests/unit/test_streaming.py::TestIntervalEnvelopeStatistics._make_processor`.
  - `test_dispatch_labels_from_chunk_not_settings`: put a chunk tagged 915e6 in the
    queue, set `settings.FREQUENCY_START = 2450e6` and bump `_config_generation`, then
    run the dispatch for that chunk. Assert the produced result has
    `center_freq_hz == 915_000_000`.
  - `test_recording_meta_uses_recording_center`: set `_tuned_hz = 915e6`, begin a
    manual recording, set `settings.FREQUENCY_START = 2450e6`, then finalize. Assert
    `meta.json` `center_freq_hz == 915000000` and the `insert_iq_capture` call (fake
    db) has `sdr_center_freq_hz == 915e6`.
  - `test_burst_detector_resets_on_centre_change`: feed two burst items with
    `freq_hz` 915e6 and then 941e6. Assert a new `RollingBurstDetector` was built
    (patch its constructor and count the calls), the second with
    `center_freq_hz == 941e6`.
- [ ] **Step 2: Run** `PYTHONPATH= .venv/bin/pytest tests/unit/test_chunk_frequency.py -q`. Expected: fail.
- [ ] **Step 3: Implement.** Update every producer and consumer of the chunk tuple
  (grep for `_chunk_queue.put` and `_chunk_queue.get`, including the replay path and
  tests that build items).
- [ ] **Step 4: Run** the unit suite and `tests/integration/test_recording_grids.py tests/integration/test_burst_detection.py tests/integration/test_pipeline.py`. Expected: pass.
- [ ] **Step 5: Run all checks, then commit:**
  ```bash
  git add src/rfobserver/pipeline/streaming.py tests/unit/test_chunk_frequency.py <any test files whose chunk tuples changed>
  git commit -m "pipeline: chunks carry their centre frequency; recordings, grids and bursts label from it"
  ```

### Task 4: `StreamingProcessor.retune()` and the receiver-loop fast path

**Files:**
- Modify: `src/rfobserver/pipeline/streaming.py`:
  - `__init__` ~975;
  - `reconfigure` ~1747;
  - the receiver loop ~1994-2190;
  - `_wait_for_burst_lead` ~1313.
- Modify: `src/rfobserver/capture/tuning.py` (add `RetuneResult`)
- Test: `tests/unit/test_streaming_retune.py` (new; threads with `MockReceiver` and
  small settings, as in the `tests/integration/test_config_live.py` fixture)

**Interfaces:**
- Consumes: `TuneInfo` and `last_tune` (Task 1), `CircularBuffer.mark_boundary`
  (Task 2), the chunk tag and `_tuned_hz` (Task 3).
- Produces:
  ```python
  @dataclass(frozen=True)
  class RetuneResult:
      applied: str                  # "radio" | "reconfigure" | "settings"
      requested_hz: int
      center_freq_hz: float | None
      lo_locked: bool | None
      lo_lock_ms: float | None
      stall_ms: float | None        # receiver thread took the retune -> start_cont
      valid_from_utc: str | None    # ISO-8601 UTC of the device time at lock
      stream_position: int | None   # ring total_written at the restart (= boundary)
      error: str | None = None      # set when the tune failed and the old frequency was restored
      def to_dict(self) -> dict[str, Any]: ...
  ```
  - `async def retune(self, freq_hz: int, timeout_sec: float = 5.0) -> RetuneResult`,
    which raises `TimeoutError` on timeout. Its steps:
    1. `high_sensitivity.end_now("retune")`;
    2. under `_tune_lock`, set `_tune_target = freq_hz`, attach a
       `concurrent.futures.Future` to `_tune_waiters: list[Future]`, and bump
       `_tune_generation`;
    3. `await asyncio.wait_for(asyncio.wrap_future(fut), timeout_sec)`.

    If the receiver thread is not alive, return
    `RetuneResult(applied="settings", requested_hz=freq_hz, ...None)` at once.
  - Receiver loop: in the dwell loop's break condition and at the top of the frequency
    loop, check `self._tune_generation != my_tune_gen`. When set, it calls
    `_do_retune(target)`, which:
    1. stops the schedule engine with `"retuned"`;
    2. requests the end of an active recording with `reason="retune"`, `wait=False`
       (Task 5 tests this);
    3. calls `self._receiver.stop_streaming()` (it drains, per Task 1);
    4. calls `start_streaming(target)` and sets `current_streaming_freq` and
       `_tuned_hz`;
    5. calls `boundary = self._pre_trigger_buf.mark_boundary()`;
    6. converts `last_tune.locked_device_time` (or `locked_host_time` when None) to
       UTC through the same path `_capture_clock.chunk_start` uses;
    7. resolves every waiter in `_tune_waiters` with one `RetuneResult`, clearing the
       list under `_tune_lock`.

    The tune target used is the latest `_tune_target`. `_build_frequency_list()` is
    not re-read for a retune.
  - Failure: if `start_streaming(target)` raises, catch it in `_do_retune`, call
    `start_streaming(previous)`, and resolve the waiters with
    `RetuneResult(applied="radio", requested_hz=target, center_freq_hz=<previous read-back>, error=str(exc), ...)`.
    If that also raises, bump `_config_generation` (full reconfigure) and resolve with
    `error` set and `applied="reconfigure"`.
  - Reconfigure wins: in the existing `_config_generation` branch, after
    `_reconfigure_receiver()` and the first `_ensure_streaming`, resolve any pending
    waiters with `applied="reconfigure"` and the new `last_tune` fields. Also sync
    `my_tune_gen`.
  - `_wait_for_burst_lead` also returns when `_tune_generation` changes, so a lossless
    replay cannot wedge a retune.
  - Counters: `_retunes_total`, `_full_reconfigures_total` and `_last_retune: RetuneResult | None`.
    `def tuning_status(self) -> dict[str, Any]` returns `center_freq_hz` (from
    `_tuned_hz`), `last_retune_utc`, `last_retune` (`to_dict()`), `retunes_total` and
    `full_reconfigures_total`.

- [ ] **Step 1: Write failing tests**, with a live processor on `MockReceiver`
  (bandwidth 1e6, 256 bins, `STREAMING_CHUNK_SLICES=10`):
  - `test_retune_does_not_reopen`: spy `MockReceiver.initialize` and
    `StreamingProcessor._reconfigure_receiver`. Retune 915e6 to 941e6. Assert neither
    was called, `result.applied == "radio"`, `result.requested_hz == 941_000_000`,
    `result.stream_position` equals a ring boundary, and `_config_generation` is
    unchanged.
  - `test_results_switch_frequency_at_boundary`: collect the results broadcast for
    about 0.5 s around a retune. Every result is labelled with exactly one of the two
    frequencies, and all 915e6 results come before all 941e6 results (by
    `capture_time`).
  - `test_retune_to_same_frequency_completes`: a retune to the current frequency
    returns within 1 s, with `applied == "radio"`.
  - `test_rapid_retunes_last_wins_no_leak`: start 10 retunes concurrently
    (`asyncio.gather`) to distinct frequencies. All return. The final `_tuned_hz` is
    one of the requested frequencies, and every result names that same final
    frequency or an earlier completed one. `_tune_waiters` is empty after, and
    `len(ring._boundaries) <= 11`.
  - `test_retune_failure_restores_previous`: monkeypatch `MockReceiver.start_streaming`
    to raise for 2450e6 only. The result has `error` set and `center_freq_hz == 915e6`,
    `_tuned_hz == 915_000_000`, and the pipeline still produces results afterwards.
  - `test_reconfigure_during_retune_wins`: hold the receiver loop (patch `stop_streaming`
    to sleep 0.2 s), call `retune(941e6)` and `reconfigure()` together. The retune
    resolves with `applied == "reconfigure"`.
  - `test_retune_without_receiver_thread_is_settings_only`: a processor that has not
    been started returns `applied == "settings"`.
  - `test_tuning_status_counts`: after one retune and one reconfigure,
    `retunes_total == 1` and `full_reconfigures_total == 1`.
- [ ] **Step 2: Run** `PYTHONPATH= .venv/bin/pytest tests/unit/test_streaming_retune.py -q`. Expected: fail.
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** the new tests, `tests/unit/test_isolation_lead.py tests/unit/test_high_sensitivity_streaming.py`, then all checks. Expected: pass.
- [ ] **Step 5: Commit:**
  ```bash
  git add src/rfobserver/capture/tuning.py src/rfobserver/pipeline/streaming.py tests/unit/test_streaming_retune.py
  git commit -m "pipeline: StreamingProcessor.retune() retunes the running stream without re-opening the SDR"
  ```

### Task 5: Nothing spans a retune (recordings, pre-roll, isolation, schedules)

**Files:**
- Modify: `src/rfobserver/pipeline/streaming.py`:
  - `_do_retune` from Task 4;
  - `_begin_recording` pre-roll ~2501-2513;
  - the finalize `stopped_reason`.
- Modify: `src/rfobserver/pipeline/isolation.py` (the read sites ~85, ~409-446)
- Test: `tests/unit/test_retune_spans.py` (new)

**Interfaces:**
- Consumes: `CircularBuffer.boundary_in` (Task 2), `_do_retune` (Task 4).
- Produces:
  - A recording active at a retune ends with `stopped_reason == "retune"` in its
    `meta.json`. If `TRIGGER_CONTINUOUS` is on, the trigger is armed again afterwards
    (existing re-arm logic).
  - Pre-roll: in `_begin_recording`, if `b = ring.boundary_in(pre_start, pre_end)` is
    not None, drop `pre_data[: b - pre_start]` and set `pre_start = b` before the
    grid prebuffer drain. The drain uses the clipped `pre_start`.
  - Isolation: before reading `[rng.start, rng.stop)`, clip with
    `b = ring.boundary_in(rng.start, rng.stop)`. If the burst's own start
    (`burst` sample position) is at or after `b`, then `start = b`; otherwise
    `stop = b`. Keep the existing offsets consistent with the new `start` (the code
    computes burst offsets relative to `rng.start`; reuse the same object with
    replaced fields).
  - Schedules: no change beyond `_do_retune` stopping the engine with `"retuned"`. A
    test pins it.

- [ ] **Step 1: Write failing tests:**
  - `test_recording_ended_at_retune`: start a manual recording on the live mock
    processor, then retune. Assert the capture's `meta.json` has
    `stopped_reason == "retune"` and `center_freq_hz` is the old frequency.
  - `test_preroll_clipped_at_boundary`: ring with a boundary 1000 samples before the
    tail and `TRIGGER_PRE_SEC` covering 5000 samples. `_begin_recording` queues
    exactly 1000 pre-roll samples, and the `pre_start` handed to the prebuffer drain
    equals the boundary.
  - `test_isolation_cut_clipped_at_boundary_on_both_sides`: one burst starting after
    the boundary with lookback padding before it, whose read starts at the boundary;
    and one burst ending before the boundary with post padding after it, whose read
    stops at the boundary.
  - `test_schedule_run_stopped_retuned`: a fake schedule engine records
    `stop("retuned")` on a retune.
- [ ] **Step 2: Run** `PYTHONPATH= .venv/bin/pytest tests/unit/test_retune_spans.py -q`. Expected: fail.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the new tests, `tests/unit/test_isolate.py tests/unit/test_isolation_stage.py tests/unit/test_recording_gaps.py tests/integration/test_isolation_replay_lookback.py`, then all checks. Expected: pass.
- [ ] **Step 5: Commit:**
  ```bash
  git add src/rfobserver/pipeline/streaming.py src/rfobserver/pipeline/isolation.py tests/unit/test_retune_spans.py
  git commit -m "pipeline: recordings, pre-roll and isolation cuts never cross a retune"
  ```

### Task 6: `/config/apply` fast path and health

**Files:**
- Modify: `src/rfobserver/web/routes/config.py` (`apply_config` ~97-330)
- Modify: `src/rfobserver/web/app.py` (health ~143-176)
- Test: `tests/integration/test_config_retune.py` (new; reuse the `live_app` fixture
  shape of `tests/integration/test_config_live.py`), `tests/unit/test_web_routes.py`
  (health key)

**Interfaces:**
- Consumes: `processor.retune()`, `RetuneResult.to_dict()` and
  `processor.tuning_status()` (Task 4), `receiver.rx_freq_range()` (Task 1).
- Produces:
  - Validation before any mutation. If `frequency_start` or `frequency_end` is in the
    body, cast both to int and check each against `rx_freq_range()` of the
    supervisor's receiver, or the static range for `settings.RECEIVER` when no
    receiver is open. Out of range answers 400 with
    `detail="frequency_start 7000000000 Hz is outside this receiver's range (70e6-6e9 Hz)"`,
    and no setting changes.
  - Fast path when all hold:
    - `changed & pipeline_fields <= {"FREQUENCY_START", "FREQUENCY_END"}` and that
      intersection is not empty;
    - the frequency list is single both before and after (compute "before" from the
      old values captured ahead of the mutation);
    - not replaying;
    - the processor has `retune`.

    In that case:
    `result = await processor.retune(settings.FREQUENCY_START, timeout_sec=5.0)`.
    1. On `TimeoutError`: persist (the settings are the target), then raise 504 with
       `"Retune did not complete within 5 s; see /api/health tuning"`.
    2. If `result.error` is set: restore the old `FREQUENCY_START/END`, skip
       persistence, and raise 502 with `detail=f"Retune failed: {result.error}"`.
    3. Otherwise: persist, and return
       `{"status": "ok", "changed": changed, "retune": result.to_dict()}`.
  - No processor (Standby): unchanged, plus `"retune": {"applied": "settings"}` when
    the change was frequency-only.
  - Health: `body["tuning"] = proc.tuning_status()` when the processor has it, under
    the same guard as `isolation_status`.

- [ ] **Step 1: Write failing tests:**
  - `test_frequency_apply_retunes_fast`: POST `{"frequency_start": 941000000, "frequency_end": 941000000}`.
    Assert 200, `body["retune"]["applied"] == "radio"`, `MockReceiver.initialize` was
    not called (spy), `.env` contains `RFOBS_FREQUENCY_START=941000000`, and
    `/api/identity` `center_freq_hz == 941e6`.
  - `test_frequency_plus_gain_reconfigures`: the body also has `"gain": 40`. Assert
    there is no `"retune"` key and `full_reconfigures_total` went up by 1.
  - `test_start_only_body_is_fast_path`: settings have `FREQUENCY_END=930e6` and
    `FREQUENCY_STEP=0`. POST `{"frequency_start": 941000000}`. Assert
    `retune.applied == "radio"`.
  - `test_out_of_range_rejected_before_mutation`: the Mock range is patched to
    `(70e6, 6e9)`. POST `{"gain": 40, "frequency_start": 7000000000}`. Assert 400, and
    `settings.GAIN` and `FREQUENCY_START` are unchanged.
  - `test_failed_retune_reverts_and_is_not_persisted`: `start_streaming` raises for
    2450e6. Assert 502, `settings.FREQUENCY_START == 915_000_000`, and `.env` without
    2450000000.
  - `test_retune_timeout_504`: `processor.retune` patched to raise `TimeoutError`.
    Assert 504.
  - `test_replay_frequency_change_is_not_fast_path`: with a replay active (set
    `supervisor.replay_status` to return a status), a frequency-only POST has no
    `"retune"` key and does not write `.env`.
  - `test_health_has_tuning`: `/api/health` `tuning.center_freq_hz == 915e6` and the
    key set equals the five keys of `tuning_status()`.
- [ ] **Step 2: Run** `PYTHONPATH= .venv/bin/pytest tests/integration/test_config_retune.py -q`. Expected: fail.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `tests/integration/test_config_live.py tests/unit/test_web_routes.py tests/unit/test_storage_health.py`, then all checks. Expected: pass.
- [ ] **Step 5: Commit:**
  ```bash
  git add src/rfobserver/web/routes/config.py src/rfobserver/web/app.py tests/integration/test_config_retune.py tests/unit/test_web_routes.py
  git commit -m "web: frequency-only /config/apply retunes at LO lock; tuning in /api/health"
  ```

### Task 7: Fleet `POST /fleet/api/retune` and API doc

**Files:**
- Modify: `src/rfobserver/fleet/sensors.py` (`SensorHub.send` ~208)
- Modify: `src/rfobserver/fleet/app.py` (next to `fleet_schedule_create` ~550)
- Create: `docs/retune-api.md`
- Test: `tests/unit/test_fleet_retune.py` (new; follow `tests/unit/test_fleet_schedules.py`'s `Sensors` handler pattern)

**Interfaces:**
- Produces:
  - `SensorHub.send(sensor, method, path, body=None, *, timeout: float = TIMEOUT_SEC) -> Reply`.
  - `RETUNE_TIMEOUT_SEC = 8.0` in `fleet/app.py` (it must exceed the sensor's 5 s
    retune wait).
  - `POST /fleet/api/retune`:
    - body `{"sensors": [ids], "frequency_start": int, "frequency_end": int?}`;
    - 400 for a missing, empty or unknown `sensors` list (the same messages as
      schedules), or a non-integer or bool `frequency_start`;
    - sends `POST config/apply` with `{"frequency_start": F, "frequency_end": E or F}`
      to each sensor through `asyncio.gather`;
    - per-sensor entry `{"ok", "status", "detail", "retune", "elapsed_ms"}`, where
      `elapsed_ms` is measured around `hub.send`;
    - a 200 sensor answer without a `retune` block adds the warning
      `"<id>: retuned with a full reconfigure (sweeping or other settings changed)"`;
    - status 200 if any `ok`, else 400 if any 4xx, else 502;
    - response `{"results": {...}, "warnings": [...]}`, with results in request order.

- [ ] **Step 1: Write failing tests:**
  - `test_retune_fans_out_and_reports_each`: two sensors answer 200 with retune
    blocks. Both receive `{"frequency_start": 941000000, "frequency_end": 941000000}`.
    The response is 200 and both are `ok` with `retune.applied == "radio"` and
    `elapsed_ms >= 0`.
  - `test_retune_partial_failure`: one sensor is down (ConnectError). Status 200; the
    down one has `ok: false, status: 502`.
  - `test_retune_unknown_sensor_400` and `test_retune_bad_frequency_400` (a string,
    and `true`).
  - `test_retune_uses_long_timeout`: assert the hub was called with `timeout=8.0` (spy
    on `SensorHub.send`).
  - `test_retune_without_block_warns`: a sensor answers 200 without `retune`; a
    warning is present.
  - `test_retune_api_doc_lists_fields`: `docs/retune-api.md` mentions
    `/fleet/api/retune`, `/config/apply`, `valid_from_utc`, `lo_locked`, `stall_ms`
    and `applied` (mirror `tests/unit/test_schedules_api_doc.py`).
- [ ] **Step 2: Run** `PYTHONPATH= .venv/bin/pytest tests/unit/test_fleet_retune.py -q`. Expected: fail.
- [ ] **Step 3: Implement** the endpoint and write `docs/retune-api.md`. The doc
  covers:
  - the sensor request and response (spec section 7);
  - error codes 400, 502 and 504;
  - the Standby `applied: "settings"` and the `applied: "reconfigure"` cases;
  - the fleet request and response;
  - the advice to send both `frequency_start` and `frequency_end`;
  - the expected timings from the spec's testing section;
  - the `lo_locked` caveat (synthesizer lock, settling unmeasured).
- [ ] **Step 4: Run** `tests/unit/test_fleet*.py`, then all checks. Expected: pass.
- [ ] **Step 5: Commit:**
  ```bash
  git add src/rfobserver/fleet/sensors.py src/rfobserver/fleet/app.py docs/retune-api.md tests/unit/test_fleet_retune.py
  git commit -m "fleet: POST /fleet/api/retune retunes the chosen sensors in parallel"
  ```

### Task 8: Hardware verification on nano-super

**Files:**
- Create: `docs/debugging/2026-12-14_fast-retune-b200mini.md` (results, in the
  debugging-doc format from the user's CLAUDE.md)

- [ ] **Step 1:** Push the branch tip to nano-super's checkout:
  - `git push` to a temp branch on the box, then `git checkout -B feat/fast-retune <temp>` there;
  - `rsync` must use `--exclude .env`;
  - stop any test run by port with `fuser -k 8888/tcp`, never `pkill -f`.

  Start a run from a scratch dir with the real B200mini:
  `RFOBS_WEB_PORT=8888 RFOBS_SENSOR_ACTIVE=true RFOBS_FREQUENCY_START=915000000 RFOBS_FREQUENCY_END=915000000 RFOBS_BANDWIDTH=26000000`.
- [ ] **Step 2:** Run 20 retunes each for 915 to 941 MHz, 915 to 2450 MHz and back,
  through `POST /config/apply`, from the workstation. Record `stall_ms`, `lo_lock_ms`
  and the round-trip time.

  Pass criteria:
  - median round trip under 20 ms for the 26 MHz hop, and under 200 ms for the
    2450 MHz hop;
  - every `lo_locked` true;
  - the log contains no "Initializing USRP hardware" after start-up;
  - `/api/health` `tuning.full_reconfigures_total == 0`.
- [ ] **Step 3:** After a retune to 941 MHz, check that:
  - `/api/identity` reports it;
  - the next averaged window's `center_freq_hz` is 941e6;
  - a manual capture's `meta.json` has 941000000;
  - `overflow_events` did not grow by more than a handful per retune.
- [ ] **Step 4:** Write the results doc (the question, the answer, the procedure, the
  raw timings, anything rejected, traps), then commit it:
  ```bash
  git add docs/debugging/2026-12-14_fast-retune-b200mini.md
  git commit -m "docs: fast retune measured on the B200mini"
  ```
