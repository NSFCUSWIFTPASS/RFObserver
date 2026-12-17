# Dashboard: Bursts chart in place of kurtosis, full-height layout

Date: 2026-12-17. Status: approved by the user (short design).

## Intent

The Dashboard (`/`, template `averaged.html`) should say what is on the air, not
just how much power there is. Kurtosis tells an operator little; a count of
bursts per model over the same time range does. The Detections in Range table
duplicates the Detections page and costs vertical space that a 4K display
should give to the charts.

This is the first of three related pieces of work. The other two, designed
separately and later, are:

- a timing-based attributer for out-of-band LTE uplink (1 ms bursts on an
  80/320 ms DRX grid, checked against TS 36.331 / 36.321 / 36.213);
- a lower burst threshold (about 8 dB) with unattributed bursts kept only as
  counts, not rows (user's choice: "keep counts only").

## Goals

- Replace the kurtosis chart (`#avg-kurt`) with a "Bursts" chart: stacked bars
  per time bucket, one colour per attribution model, unattributed bursts as a
  grey band on top, so the bar height is the total. Hover shows the bucket's
  breakdown.
- The chart shares the page's range, presets, bucket size and drag-zoom with
  the power chart, so the time axes line up.
- Remove the Detections in Range card from the Dashboard.
- The page fills the viewport height: the bar at the top, the 2x2 chart grid
  stretched to the remaining height, no page scroll. Below 900 px wide the
  existing one-column layout stays.
- Works on both the sensor Dashboard and the fleet Dashboard (the fleet renders
  the same template with `apiBase = /fleet/s/<id>`).

## Non-goals

- The Live page (`/live/`, `dashboard.html`) and the fleet Live page keep their
  kurtosis traces.
- No change to what is detected or stored. Unattributed rows are still stored
  until the threshold/storage work lands.
- The Detections page and its APIs are unchanged.

## Approaches considered

1. **New endpoint on the page's own buckets (chosen).**
   `GET /api/detections/counts?since&until&bucket_sec` returns counts per
   bucket per model plus unattributed. Called with the same range and bucket
   the power chart uses, so the axes line up and zoom works.
2. Reuse `/api/detections/hourly`. Rejected: fixed 1 h buckets are useless on
   the 5 min to 6 h presets.
3. Add counts to the averaged-window stats. Rejected: schema change and
   backfill for no gain.

## Design

### Endpoint

`GET /api/detections/counts`

- Params: `since`, `until` (same parsing as `/api/averaged/stats`, including
  its time-zone handling), `bucket_sec` (the page's bucket; server clamps to a
  sane minimum and to at most about 2000 buckets per range).
- Response:
  `{"bucket_sec": N, "start_epoch": t0, "buckets": [{"t": epoch, "models": {"RFID-Reader": 3, ...}, "unattributed": 12}, ...], "models": ["RFID-Reader", ...]}`.
  Buckets with no detections may be omitted; the client fills zeros.
- Excludes high-sensitivity run rows (`hs_run IS NOT NULL`), as the hourly
  counts do.
- "Unattributed" means no model (`model` NULL or empty), whether or not a
  decoder was tried.
- Cost: HCRO sensors store about 0.5 M rows a day. When `bucket_sec >= 3600`
  and aligned to the hour, read the existing `detection_hours` rollup instead
  of scanning `detections`; finer buckets scan `detections` on
  `idx_detections_time`, which is bounded because fine buckets only come with
  short ranges. The builder should measure a 6 h range on a realistic row count
  and state the timing.
- 503 when no DB, like the other averaged endpoints.

### Fleet

Add `detections/counts` to `PROXY_PATHS` in `fleet/sensors.py` so the fleet
Dashboard reaches it through `/fleet/s/<id>/...`. A sensor on an older version
answers 404: the chart shows "Not available on this sensor's version" instead
of failing the page.

### Chart

- Lives in the card that held kurtosis (`.avg-grid-kurt`, renamed for what it
  now is), drawn on a canvas with the same plot styling helpers
  (`plot-style.js`) and the same x-axis code as the power chart.
- Model colours: a fixed map for known models, falling back to a stable hash
  of the model name; unattributed is a neutral grey.
- Legend lists the models present in the range with their totals.
- Fetched whenever the page loads a range (alongside `/api/averaged/stats`),
  including the live tail poll.

### Layout

- `averaged.html`: delete the Detections in Range card and its JS
  (`/api/detections.json` fetch, `avg-det-count`, row rendering) where it is
  used only by that card.
- CSS: the content column becomes a full-height flex column; `.avg-grid` takes
  the remaining height with two equal rows; each chart canvas sizes to its
  card. Below 900 px, unchanged.

## Left to the builder

- Exact bucket clamping, the endpoint's minimum bucket, and the colour map.
- Whether the client fills missing buckets or the server does.
- Test coverage: the endpoint (bucketing, model grouping, hs_run exclusion,
  rollup path vs scan path agreeing), the fleet proxy allow-list, and a
  template test that the kurtosis chart and the Detections card are gone.
