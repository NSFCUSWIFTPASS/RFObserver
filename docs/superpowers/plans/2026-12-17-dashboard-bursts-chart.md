# Dashboard Bursts Chart Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the Dashboard's kurtosis chart with a stacked per-model burst-count chart on the page's own time range, drop the Detections in Range card, and make the page fill the screen height, on both the sensor and fleet Dashboards.

**Architecture:** A new `GET /api/detections/counts` returns per-bucket counts per model plus unattributed. Buckets of 1 h or more read the existing `detection_hours` rollup (the same path `/api/detections/hourly` uses, factored into a shared helper). Shorter buckets count `detections` directly. The fleet reaches the endpoint through its per-sensor proxy. `averaged.js` fetches it in place of `/api/detections.json` and draws it on the canvas that held kurtosis.

**Tech Stack:** Python 3.10+ / FastAPI / aiosqlite; vanilla JS canvas charts (`averaged.js`, `shared-charts.js`); pytest; node for JS helper tests.

**Spec:** `docs/superpowers/specs/2026-12-17-dashboard-bursts-chart-design.md`

## Global Constraints

- No emojis anywhere. No em-dashes in code, UI or README. Apple-style UI.
- Never `git add -A` or `git add .`; stage explicit paths. No Claude co-author lines in commits.
- Before each commit run all checks in CLAUDE.md order: `ruff check src/ tests/`, `ruff format --check src/ tests/`, `PYTHONPATH= .venv/bin/mypy src/rfobserver/`, `PYTHONPATH= .venv/bin/pytest tests/unit/ -x -q`, `PYTHONPATH= .venv/bin/pytest tests/integration/ -x -q`. The known unrelated failure `test_isolation_storage.py::test_storage_tick_under_the_cap_does_not_walk_again` (disk 97% full) may be deselected; say so in the report.
- High-sensitivity rows (`hs_run IS NOT NULL`) are excluded from all counts, as in `count_detections_by_hour`.
- "Unattributed" means `model` NULL or empty, whether or not a decoder was tried.
- The Live page (`/live/`, `dashboard.html`) and the fleet Live page keep kurtosis. Only `averaged.html` / `averaged.js` change on the client.
- Below 900 px wide the existing one-column layout is unchanged.

## Review Focus

- A range that starts before the sensor began counting hours (`covered_since`): hours before it must still be counted (by scanning), not silently show zero. Test in Task 2.
- The current, unsettled hour on a 1 h+ bucket range: counted live, not missing. Test in Task 2.
- A detection at hh:59:59.9996 must land in its own bucket, not the next (the SQLite ms-rounding trap documented on `count_detections_by_hour`). Test in Task 1.
- A fleet sensor on an older version answers 404 for the endpoint: the chart shows "Not available on this sensor's version" and the rest of the page loads. Covered by the Task 3 manual check plus the null-tolerant render path.
- A range with zero detections: the chart draws empty axes with "No bursts in range", not an error. Test in Task 3 (JS helper on an empty input).

---

### Task 1: Per-bucket counts in the database

**Files:**
- Modify: `src/rfobserver/storage/database.py` (next to `count_detections_by_hour`, ~line 2223)
- Test: `tests/unit/test_detection_counts.py` (create)

**Interfaces:**
- Produces: `SensorDatabase.count_detections_by_bucket(self, since: int, until: int, bucket_sec: int) -> list[tuple[int, str, int]]`, rows `(bucket_start_epoch, model_or_empty, count)` for detections with `since <= start < until` (epoch seconds), `hs_run IS NULL`, `bucket_start = floor(start / bucket_sec) * bucket_sec`.

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_detection_counts.py`, using the same temp-DB fixture style as `tests/unit/test_detection_hours.py`:
  - `test_groups_by_bucket_and_model`: insert detections at t0+1 s (model "RFID-Reader"), t0+2 s (no model), t0+61 s (model "RFID-Reader"); `count_detections_by_bucket(t0, t0+120, 60)` returns `{(t0, "RFID-Reader", 1), (t0, "", 1), (t0+60, "RFID-Reader", 1)}` (compare as a set; `t0` a multiple of 3600).
  - `test_excludes_hs_run_rows`: an `hs_run="r1"` row is not counted.
  - `test_end_of_bucket_stays_in_its_bucket`: a detection starting at `t0 + 59.9996` s with `bucket_sec=60` is in bucket `t0`.
  - `test_range_is_half_open`: a detection exactly at `until` is excluded; one exactly at `since` is included.
- [ ] **Step 2: Run** `PYTHONPATH= .venv/bin/pytest tests/unit/test_detection_counts.py -v`. Expected: FAIL, `count_detections_by_bucket` not defined.
- [ ] **Step 3: Implement `count_detections_by_bucket`.** Bound the range with the same `_utc_iso` string comparison as `count_detections_by_hour`. Compute the bucket from the stored ISO string cut to whole seconds (`substr(start_time, 1, 19)`), never from the full value, for the reason in that method's docstring: `(CAST(strftime('%s', substr(start_time, 1, 19)) AS INTEGER) / ?) * ?`. Group by bucket and `COALESCE(model, '')`.
- [ ] **Step 4: Run** the test file. Expected: PASS.
- [ ] **Step 5: Run all checks and commit**: `git add src/rfobserver/storage/database.py tests/unit/test_detection_counts.py`, message `feat: count detections per time bucket and model`.

### Task 2: `/api/detections/counts` and the fleet proxy

**Files:**
- Modify: `src/rfobserver/web/routes/api.py` (factor the rollup-plus-live row gathering out of `detections_hourly`; add the new route right after it)
- Modify: `src/rfobserver/fleet/sensors.py` (`PROXY_PATHS`)
- Test: `tests/unit/test_detection_counts.py` (extend), `tests/unit/test_fleet.py` (one test)

**Interfaces:**
- Consumes: `count_detections_by_bucket` (Task 1); existing `db.detection_hours`, `db.count_detections_by_hour`, `DET_HOURS_SINCE_KEY`, `DET_HOURS_DONE_KEY`, `_opt_utc_dt`, `InvalidTimeFilterError`.
- Produces:
  - `async def _hour_rows(db, lo: int, hi: int) -> tuple[list[tuple[int, str, int, int]], int | None, int | None]`, returning `(rows, covered_since, finalized_until)`. Rows are `(hour, model, tried, count)` for hours in `[lo, hi)`: stored hours from `detection_hours`, the rest counted live. `detections_hourly` is rewritten on top of it, with its response unchanged.
  - `def pick_count_bucket(span_sec: float) -> int` picks the smallest value in `COUNT_BUCKETS = (1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 3600, 7200, 10800, 21600, 43200, 86400)` (no 900 or 1800, so ranges past about 4 days go to the hourly rollup instead of scanning millions of rows) that is `>= span_sec / 600`, or the last value if none is.
  - The route `GET /api/detections/counts?since&until` returns `{"bucket_sec": int, "covered_since": int | None, "buckets": [{"t": int, "models": {name: int}, "unattributed": int}], "models": [name, ...]}`. `buckets` is sorted by `t` and leaves out empty buckets. `models` is sorted by total count, descending. It answers 400 on bad or missing times or `since >= until`, and 503 with no DB.

- [ ] **Step 1: Write the failing tests** (FastAPI `TestClient` against a temp DB, following the existing route tests that use `app.state.db`):
  - `test_pick_count_bucket`: `pick_count_bucket(300) == 1`, `pick_count_bucket(6*3600) == 60`, `pick_count_bucket(7*86400) == 3600`, `pick_count_bucket(30*86400) == 7200`, `pick_count_bucket(10**9) == 86400`.
  - `test_counts_route_short_range_groups_models`: this is the Task 1 data through the route over a 120 s range. `bucket_sec == 1`. The bucket at `t0+1` has `models == {"RFID-Reader": 1}` and `unattributed == 0`, the bucket at `t0+2` has `unattributed == 1`, and `models == ["RFID-Reader"]`.
  - `test_counts_route_hour_buckets_use_rollup_and_live`:
    - Setup: set `DET_HOURS_SINCE_KEY` to `t0`. Store hour `t0` through `store_detection_hours` with model "X" and count 5. Set `DET_HOURS_DONE_KEY` to `t0+3600`. Insert 2 live rows in hour `t0+3600` with no model.
    - Query a 30-day range ending at `t0+7200`, so the bucket is 7200 and the route takes the rollup path.
    - Expected on the rollup path: the bucket containing `t0` has `models == {"X": 5}` and `unattributed == 2` (7200 s buckets aligned to epoch multiples of 7200; choose `t0` a multiple of 7200).
  - `test_counts_route_scans_hours_before_coverage`: set `covered_since` to `t0+3600`, insert a live row with model "Y" at `t0+10`, then query the 30-day range. Expected: "Y" is counted, and `covered_since == t0+3600` is returned.
  - `test_counts_route_rejects_bad_range`: `since >= until` gives 400.
  - In `tests/unit/test_fleet.py`: `test_proxy_allows_detection_counts`: `proxy_allowed("detections/counts") is True`.
- [ ] **Step 2: Run** the two test files. Expected: FAIL (no route, no helper, proxy false).
- [ ] **Step 3: Implement.**
  - When `bucket_sec >= 3600`: take hourly rows from `_hour_rows` for `[covered, hi)`. Count hours before `covered_since` (or all hours, when nothing is covered) with `count_detections_by_hour`. Fold hours into `bucket_sec` buckets by `hour // bucket_sec * bucket_sec`.
  - Otherwise: use `count_detections_by_bucket(lo, hi, bucket_sec)`.
  - `lo` and `hi` are `since` and `until` floored and ceiled to the bucket.
  - Take `stats_sem` around the DB work and return 499 on disconnect, as `/api/averaged/stats` does.
  - Add `"detections/counts"` to `PROXY_PATHS`.
- [ ] **Step 4: Run** the tests. Expected: PASS, and the existing `/api/detections/hourly` tests still pass unchanged.
- [ ] **Step 5: Measure the scan path.** Insert 300k detections over 6 h into a temp DB (this is about HCRO's rate), time the 6 h query (bucket 60) and the 7 d query, and record both timings in the report. If the 6 h query takes more than 2 s on this host, say so in the report rather than optimising.
- [ ] **Step 6: Run all checks and commit:** `git add src/rfobserver/web/routes/api.py src/rfobserver/fleet/sensors.py tests/unit/test_detection_counts.py tests/unit/test_fleet.py`, with the message `feat: /api/detections/counts for the Dashboard, proxied by the fleet`.

### Task 3: Dashboard chart, card removal, full-height layout

**Files:**
- Modify: `src/rfobserver/web/static/shared-charts.js` (pure helpers)
- Modify: `src/rfobserver/web/static/averaged.js`
- Modify: `src/rfobserver/web/templates/averaged.html`
- Modify: `src/rfobserver/web/static/style.css` (the averaged-page block, around lines 1500-1560)
- Test: `tests/unit/test_dashboard_bursts_js.py` (create, node, skipped when node is missing, same harness as `tests/unit/test_dashboard_selection_js.py`), `tests/unit/test_dashboard_bursts_page.py` (create; the template renders through TestClient `GET /`)

**Interfaces:**
- Consumes: the `/api/detections/counts` response (Task 2).
- Produces, in `shared-charts.js`:
  - `burstStacks(counts) -> {buckets: [{t, total, segs: [{model, n, y0, y1}]}], max: number, models: [name]}`. It stacks the models in `counts.models` order with unattributed last (`model: ""`). `max` is the largest bucket total, or 0. It accepts `null` and returns empty buckets with `max = 0`.
  - `burstColour(model) -> string`. The fixed map is `"RFID-Reader": "#3987e5"`, `"SilverSpring-Mesh": "#d95926"`, `"SSM": "#199e70"`, `"Tone": "#c98500"`, and `""` (unattributed) `"#6b6f7a"`. Any other model gets a stable colour from a string hash into the plot palette, so the same name always gets the same colour.

- [ ] **Step 1: Write the failing tests.**
  - JS tests:
    - `test_stacks_models_in_order_with_unattributed_on_top`: the input is one bucket with `models {"A":2,"B":1}`, `unattributed 3`, and `models ["A","B"]`. Expect segments `A [0,2]`, `B [2,3]`, `"" [3,6]`, `total == 6` and `max == 6`.
    - `test_null_counts_give_empty_stack`: `burstStacks(null)` returns `buckets == []` and `max == 0`.
    - `test_colour_is_stable_and_fixed_for_known`: `burstColour("RFID-Reader") == "#3987e5"`, and `burstColour("foo") == burstColour("foo")`.
  - Page test (`GET /` with a temp DB):
    - The HTML contains `id="avg-bursts"`.
    - It does not contain `id="avg-kurt"` or `avg-det-tbody`.
    - It does not contain the text `Detections in Range`.
- [ ] **Step 2: Run** both test files. Expected: FAIL.
- [ ] **Step 3: Implement the helpers** in `shared-charts.js`.
- [ ] **Step 4: Change the template, JS and CSS.**
  - **`averaged.html`:**
    - The `.avg-grid-kurt` card becomes `.avg-grid-bursts`, titled "Bursts", with a canvas `#avg-bursts` and a tooltip `#avg-bursts-tooltip`.
    - Under the chart, a legend row `#avg-bursts-legend` lists each model's swatch, name and range total.
    - Delete the "Detections in Range" card.
  - **`averaged.js`:**
    - In the main load and in the fleet prefetch, replace the `detections.json` fetch with `/api/detections/counts` for the full current range (`since`/`until` of the range, not the tail plan). Store the result as `state.burstCounts`, and in the fleet per-sensor cache as `burstCounts`.
    - Remove the detections-table code and `state.detections`.
    - Replace `renderKurtosisChart` with `renderBurstsChart`, and update every call site, drag-zoom and hover.
    - Draw the bars on the same time-to-x mapping and axes styling as `renderTimeChart`. Each bar spans `[t, t+bucket_sec)`.
    - Hover shows the bucket time, then one line per model with its count, then the total.
    - With a 404 answer, show "Not available on this sensor's version". With zero buckets, show "No bursts in range".
    - Remove kurtosis from this page's chart series only.
  - **`style.css`:**
    - `.content:has(.avg-picker-card)` becomes `height: calc(100vh - <header+footer>)`, reusing the existing `min-height` calc values.
    - `.avg-grid` takes `flex: 1; min-height: 0; grid-template-rows: 1fr 1fr`, and `.avg-grid-kurt` becomes `.avg-grid-bursts`, with grid area `bursts`.
    - Each chart card body flexes, and the canvases resize to their card. Reuse the page's existing canvas-resize hook, the one at averaged.js:855 that lists canvas ids; add `avg-bursts` there and remove `avg-kurt`.
    - Keep the `@media (max-width: 900px)` one-column layout with its current heights.
- [ ] **Step 5: Run** the two test files, then the full unit suite. Expected: PASS.
- [ ] **Step 6: Check it by hand in the browser.**
  - Start the mock pipeline: `PYTHONPATH= RFOBS_MOCK_RECEIVER=true RFOBS_SENSOR_ACTIVE=true RFOBS_WEB_PORT=8888 .venv/bin/rfobserver run`, using a fresh `mktemp -d` working directory. Stop it by port with `fuser -k 8888/tcp`; never use `pkill -f`.
  - At 3840x2160:
    - The page has no vertical scroll, the four charts fill the height, and the Bursts chart's time axis lines up with the power chart.
    - Drag-zoom on Bursts zooms every chart.
    - The legend shows the models.
  - At 800 px wide, the layout is one column.
  - Take screenshots of both widths for the report.
- [ ] **Step 7: Run all checks and commit.** `git add` the six files by explicit path, then commit with `feat: Dashboard Bursts chart replaces kurtosis; full-height layout, no detections table`.
