# Dashboard: the selected waterfall time jumps on a refresh

## The question

2026-12-16, reported by the user: on the Dashboard, selecting a point in the
waterfall to look at its spectrum works, but on the next update the selection
moves back toward the start, and they have to select again. RFObserver
0.18.0b0 (main 4c2415d), Chromium (headless puppeteer) against a mock-receiver
sensor on the workstation.

## The answer

After each refresh `loadAll` re-finds the selected row by an exact
`start_epoch` match. When the refresh changes the row grid (raw rows become
buckets once the range holds more than `MAX_ROWS` = 600 windows, or the bucket
size changes) no row starts at that time, and the fallback kept the same row
INDEX, which in the new grid is a different, usually much earlier, time. Fix:
on a miss, select the row covering the selected time (`rowAtTime` in
shared-charts.js).

## Procedure

1. Mock sensor (`RFOBS_MOCK_RECEIVER=true`, fresh DB, port 8899); the Dashboard
   in headless Chromium. Click a waterfall column by dispatching
   mousedown/mouseup on `#avg-wf`; record `#avg-slider` value/max, `#avg-time`
   and the waterfall label every 2 s.
2. Short checks (10 s) on 5m, 15m, 30m and 1h ranges with raw rows: the
   selection held. This ruled out the live tail merge (`mergeTail` keeps held
   rows' `start_epoch` unchanged) as the cause.
3. Long check (6 min) on 15m from a fresh DB, so the range crosses 600 windows
   during the recording.

## Evidence

Before the fix (main 4c2415d):

```
time      slider  max  avg-time   label
10:25:38  308     473  10:24:06   474 windows, no averaging (raw rows)
10:26:46  308     600  10:19:27   0 windows, 601 buckets (1.5 s/row)
```

The index stayed 308; the time jumped 4.5 minutes back.

After the fix (`rowAtTime` on a miss):

```
10:32:49  402     468  10:32:11   469 windows, no averaging (raw rows)   (clicked)
10:34:03  526     600  10:32:10   0 windows, 601 buckets (1.5 s/row)
10:36:11  441     600  10:32:10   842 windows, 601 buckets (1.5 s/row)
```

The selected time is kept (the bucket covering 10:32:11) and stays across
later updates while the index follows the sliding range.

## Measured and rejected (do not retry)

- Fleet sensor swaps (`showData`) and the browser-cache restore set the
  selection to the newest row, but only on a sensor switch, preset click or
  page load, not on a live update.
- The live tail merge: rows before the tail keep their exact `start_epoch`, so
  the exact match succeeds (10 s checks on four ranges held).

## Traps

- With little data every range is raw rows, so the bug does not show; the
  range has to cross 600 windows (about 8 minutes of mock data on 15m).
- The waterfall label reads "0 windows" for one refresh at the raw-to-bucket
  switch (both runs). Not investigated; the following refresh shows the count.

## Open

- The "0 windows" label at the switch.
- Whether the HCRO report came from this switch or from another grid change
  (a full reload every 5 minutes with a different bucket size); the fix covers
  both, since it no longer depends on the exact start time.
