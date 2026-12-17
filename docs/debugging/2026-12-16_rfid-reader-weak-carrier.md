# RFID reader visible in the waterfall but not labelled (HCRO, 2026-12-16)

## The question

2026-12-16, about 21:10 UTC. "I currently see the RFID tag reader transmitting, but the
burst detection is not annotating it." HCRO sensors hcro-jet-001 to -006: B200mini/B205mini,
26 Msps, 915 MHz, gain 35, RFObserver 0.18.0b0 (jet-001 on 0.19.0b0). Burst threshold
(`BURST_THRESHOLD_HIGH_DB`) 25 dB on every sensor except jet-003 (35 dB). Low ratio 0.6.

The most recent RFID-Reader labels at that time:

| Sensor | Last label (UTC) |
|---|---|
| jet-001 | 12-15 21:25 |
| jet-002 | 12-15 21:12 |
| jet-003 | 12-16 17:34 |
| jet-005 | 12-16 21:05 |
| jet-006 | 12-16 21:03 |

## The answer

The reader is too weak at every sensor to make a burst. In a 2 s fleet capture it hopped
925.75, 905.75, 913.75, 908.75 and 918.75 MHz, holding each channel for 389 to 394 ms. Its
carrier was:

- 2 to 12 dB over the per-bin floor (median 0.2 ms cell, per channel);
- at most 7 to 17 dB in any single cell;
- 5.5 to 8 dB SNR in 200 kHz on jet-005, the strongest sensor.

The detector needs a cell 25 dB over the floor to start a burst, so it never makes one and the
RFID decoder never sees it. Even if it did, the decoder's test for modulation dips that go
nearly to zero could not pass at that SNR: the deepest dips measured about 10 dB, limited by
the noise.

Nothing regressed. The bursts that do get labelled RFID-Reader are a reader seen about 25 dB
over the floor (`peak_snr_db` 24 to 27 on jet-005 and jet-006).

## Procedure

1. **Which sensors answer and on what version**: `/api/health` on 10.1.42.31:8080 and on .32,
   .33, .35 and .36.
2. **When each sensor last labelled one**: `/api/detections.json?model=RFID-Reader&limit=1`.
   This shows labelling works at all and when it last did.
3. **A synchronised capture**:
   - fleet `POST /fleet/api/schedules`, 2 s on all six sensors at the same instant (schedule
     `24eac89d3e82`, 21:13:06.000 UTC);
   - every capture reported 0 dropped chunks and NTP sync to time1.hcro.org.
   This controls for the reader's position in its hop cycle: every sensor sees the same
   dwells.
4. **Waterfalls**: each capture's `.psd` grid (10155 x 2048, 0.2 ms rows), max-pooled to 10 ms
   rows, minus the per-bin median. The figure is
   `assets/2026-12-16_rfid-reader-weak-waterfalls.png`. The reader shows as thin vertical
   lines a few hundred ms long on jet-001, -003, -005 and -006.
5. **Carrier measurement**: per bin, the runs of 5 ms means more than 3 dB over the bin's 20th
   percentile that last at least 100 ms. This gives each dwell's frequency, start, length and
   level.
6. **The real detector on the same grid**: `rfobserver.processing.burst.detect_bursts` over
   4096-row windows stepped by 2048, which is the live rolling detector's window
   (`BURST_WINDOW_ROWS` 4096 and `BURST_EVAL_INTERVAL_ROWS` 2048). It used each sensor's
   settings (low ratio 0.6, merge 5 bins and 3 ms, median floor, grow depth 25 dB), at
   thresholds 25, 20, 15, 12, 10 and 8 dB. Only bursts inside a dwell, within 100 kHz of its
   channel, were counted.
7. **Per-cell level**: each dwell's per-row maximum over the bins within 30 kHz of the
   channel, minus the per-bin median of the 4096-row window around it.
8. **IQ**: jet-005's `.sc16`.
   - Mixed each channel to baseband, filtered to plus or minus 100 kHz, decimated to 1 Msps.
   - Carrier level taken as the median magnitude in the dwell, against the same channel
     outside the dwell.
   - Dips measured as 25 us means.
9. **Comparison**: the last 8 RFID-Reader labels on jet-005, -003 and -006, with their
   `peak_snr_db`.

## Evidence

Reader dwells, the same on every sensor that saw it (start in capture, channel, length):

```
0.00 s 925.75 MHz 389 ms | 0.41 s 905.75 MHz 389 ms | 0.82 s 913.75 MHz 389 ms
1.22 s 908.75 MHz 389 ms | 1.63 s 918.75 MHz 374 ms (to the end of the capture)
```

Per-cell excess over the window's per-bin median (dB; p50, p99 and max of the per-row maximum):

```
jet-001  925.75: 2/6/7    905.75: 5/8/9    913.75: 3/7/11   908.75: 3/6/8   918.75: 5/8/9
jet-006  925.75: 5/8/9    905.75: 5/8/9    913.75: 6/9/17   908.75: 4/7/8   918.75: 8/10/11
jet-005  925.75: 9/11/12  905.75: 7/9/11   913.75: 11/13/14 908.75: 6/9/11  918.75: 8/10/11
jet-003  925.75: 5/8/9    905.75: 5/7/9    913.75: 12/14/17 908.75: 6/9/9   918.75: 3/9/10
```

The detector on the same grids (the longest burst inside each dwell, ms):

```
            25 dB  20 dB  15 dB         12 dB          10 dB                    8 dB
jet-001     -      -      -             913.75: 3      913.75: 3                905.75: 3, 913.75: 3
jet-006     -      -      913.75: 3     913.75: 4      913.75: 4                905.75: 1, 913.75: 8, 925.75: 4
jet-005     -      -      -             913.75: 85     905.75: 2, 925.75: 35    905.75: 32, 908.75: 16, 913.75: 388, 925.75: 49
jet-003     -      -      913.75: 5     913.75: 40     913.75: 57               908.75: 10, 913.75: 234, 925.75: 3
```

At 25 dB, the bursts near the reader's channels were all unrelated 1.4 to 1.8 ms bursts, at
908.6 to 908.9, 905.5, 913.6 to 913.9 and 918.5 MHz.

IQ, jet-005 (200 kHz channel):

```
913.75 MHz: carrier -70.4 dBFS, channel outside the dwell -78.5 dBFS (SNR 8.0 dB); deepest 25 us dip -10.0 dB
925.75 MHz: carrier -73.9 dBFS, channel outside the dwell -79.4 dBFS (SNR 5.5 dB); deepest 25 us dip -9.5 dB
```

Labelled RFID-Reader bursts for comparison (`peak_snr_db`): jet-005 23.8 to 27.2, jet-006
24.1 to 26.2. They are 19 to 156 ms long, on 0.5 MHz channel centres such as 903.75, 909.25
and 921.25 MHz.

## Measured and REJECTED (do not retry)

- **"The median floor swallows a long carrier"**: rejected. The live rolling window is 4096
  rows (820 ms), so a 390 ms dwell is under half of it, and the per-bin median stays at the
  true floor. The measured per-cell excess over that median (above) is the real margin.
- **"Bursts are cut at the 40 ms chunk boundary"**: rejected. It came from a query that was
  truncated (see the traps below). Labelled readers of 150 to 156 ms exist on jet-003 and
  jet-005, so bursts do span chunks.
- **"A regression from the fast-retune or fleet-master changes"**: rejected. Labels continue
  on 0.18.0b0 sensors (jet-005 at 21:05 and 21:18, jet-006 at 21:03). At 25 dB the detector
  finds nothing in the reader's dwells on any version, because of the level.

## Measurement traps hit

- **`detections.json` with `since=` and `limit=2000`** returns the newest 2000 rows. On
  jet-003, -005 and -006 that covered only the last few minutes of a 10-minute window, so
  "nothing longer than 40 ms in 10 minutes" was wrong there. Check whether `n == limit`
  before reading a window as complete.
- **A 10 dB per-cell cut** hid the reader entirely. Its dwells are 2 to 12 dB over the floor.
  Use 3 dB on 5 ms means to find weak carriers.
- **The IQ "outside the dwell" reference for 905.75 MHz** fell inside that channel's own dwell
  (0.45 to 0.75 s against a dwell of 0.41 to 0.80 s) and read 0 dB SNR. That row was
  discarded. Take the reference from another dwell's time.
- **jet-001's `/captures/list`** is 33 MB and takes longer than 20 s. Give it 120 s.
- **The waterfall image's colour scale** (0 to 40 dB over the median) makes a 10 dB carrier
  look plain. Being visible in a waterfall is not the same as crossing the burst threshold.

## Possible side finding, not investigated

At 21:19:16 to 21:19:19, jet-003 and jet-005 labelled 85 to 100 ms bursts at 912.378,
914.854 and 915.102 MHz as RFID-Reader. 914.85 and 915.10 MHz are the daily check's tone
frequencies (`TONE_DETECTOR_FREQS`), and 915.10 MHz is not a 0.5 MHz RFID channel centre.
They may be test tones mislabelled as a reader. Check whether a daily check or ssm-tx tone
ran then before acting on it.

## Open, not yet answered

- Where the reader is. It was strongest at jet-003 and jet-005, which are 913.75 MHz dwells
  about 12 dB over the floor.
- Whether the readers labelled earlier today (about 25 dB SNR) are the same reader at a
  better moment or a closer one.
- Whether weak readers should be recorded at all. If so, a dedicated cheap check is possible:
  like the tone detector, it would read only the PSD bins at the 50 channel centres
  (902.75 + 0.5n MHz) and look for dwells of 100 ms or more a few dB over the floor. That is
  cheaper than lowering `BURST_THRESHOLD_HIGH_DB` to about 8 to 12 dB, which would flood
  busy sensors with 1 to 5 ms candidates.
