# Fast retune measured on the B200mini (feat/fast-retune, Task 8)

## The question

2026-12-16 00:50 to 00:55 UTC. Branch `feat/fast-retune` at 0c30c75, run on nano-super
(Jetson Orin Nano Super, JetPack 6.2, Python 3.10) with a B200mini (serial 322750B) over USB,
26 Msps, gain 35, single frequency. How fast is a frequency-only `POST /config/apply` now that
it retunes the running stream instead of re-opening the SDR, and does everything downstream
follow the new frequency?

Plan targets: median round trip under 20 ms for a 26 MHz hop and under 200 ms for a
1535 MHz hop; every retune LO locked; no "Initializing USRP hardware" after start-up;
`tuning.full_reconfigures_total == 0`.

## The answer

The retune works and never re-opens the SDR (80 of 80 locked, 0 full reconfigures), and the
metadata follows it. The round-trip targets were MISSED: median 72.8 ms for the 26 MHz hop
and 204.7 ms for the 1535 MHz hop (32x faster than the 2.3 s re-open, but not 20 ms). The
radio part is small (about 5 ms stop-to-started, LO lock under 0.5 ms); the rest is waiting
for the receiver loop's current 39 ms read, a 10 ms drain timeout, and writing `.env` before
the response.

## Procedure

1. Start the branch from a worktree (`~/rfobs-retune-src`) with the nano-super venv, port 8888,
   915 MHz, `RFOBS_ZMS_ANNOTATIONS_ENABLED=false`, separate storage and DB
   (`~/rfobs-retune-run`). Controls for: nothing else holds the SDR; start-up re-open counted
   once.
2. From the workstation, 20 round trips each of 915 to 941 MHz and back, then 915 to
   2450 MHz and back, through `POST /config/apply` with both frequency fields, 0.3 s apart.
   Record the HTTP round trip, and `stall_ms` and `lo_lock_ms` from the response.
3. Read `/api/health` `tuning` and count "Initializing USRP hardware" and "UHD overflow" in the
   log.
4. Split the round trip: per-step log timestamps ("Retune ... requested", "Stopped continuous
   streaming", "Started continuous streaming", "Retuned ... in", "Config applied (retune)").
5. Repeat 10 round trips (26 MHz hop) from nano-super itself over loopback, as the network
   control, and time `AppSettings(_env_file=None)` (what `_persist_settings` builds) on the
   Jetson.
6. Retune to 941 MHz, then check `/api/identity`, the next averaged window, and a manual
   recording's metadata.

## Evidence

Step 2, from the workstation (ms):

```
26MHz    out  n=20 status=[200] applied=['radio'] locked=['True'] rtt med/max=72.77/85.39 stall med/max=16.99/24.1 lock med/max=0.15/0.43
26MHz    back n=20 status=[200] applied=['radio'] locked=['True'] rtt med/max=72.53/83.19 stall med/max=16.54/20.31 lock med/max=0.15/0.2
1535MHz  out  n=20 status=[200] applied=['radio'] locked=['True'] rtt med/max=204.71/254.05 stall med/max=148.69/196.99 lock med/max=0.21/0.49
1535MHz  back n=20 status=[200] applied=['radio'] locked=['True'] rtt med/max=204.43/249.24 stall med/max=148.95/198.12 lock med/max=0.22/0.47
tuning: {'center_freq_hz': 915000000, 'retunes_total': 80, 'full_reconfigures_total': 0, ...}
```

"Initializing USRP hardware": 1 (start-up only).

Step 4, per-step log for the first 26 MHz retunes:

```
00:52:35,834 Retune to 941000000 Hz requested (tune gen=1)
00:52:35,864 Stopped continuous streaming
00:52:35,869 Started continuous streaming at 941000000 Hz
00:52:35,870 Retuned to 941000000 Hz in 16.7 ms (lo_lock_ms=0.136)
00:52:35,889 Config applied (retune)
00:52:36,197 Retune to 915000000 Hz requested (tune gen=2)
00:52:36,236 Stopped continuous streaming
00:52:36,241 Started continuous streaming at 915000000 Hz
00:52:36,241 Retuned to 915000000 Hz in 16.6 ms (lo_lock_ms=0.166)
00:52:36,256 Config applied (retune)
```

Step 5, on nano-super: `AppSettings()` 8.4 ms median (10.7 max); loopback round trip
71.2 ms median (80.5 max), stall 16.9 ms. The network adds about 1.5 ms.

Where a 26 MHz round trip (about 72 ms) goes:

| Part | ms | Why |
|---|---|---|
| Waiting for the receiver loop | about 28 | The loop checks for a retune between reads; one read is 39.4 ms of IQ at 26 Msps |
| Stop and drain | about 11 | `_drain()` only ends on a `recv` timeout of 10 ms |
| Tune, LO lock, device time, start | about 5 | The radio itself; lock under 0.5 ms |
| `_persist_settings` after lock | 15 to 19 | Builds `AppSettings()` for the defaults (8.4 ms) and writes `.env` |
| HTTP, route and the rest | about 10 | |

The 1535 MHz hop adds the AD936x recalibration (stall 149 ms against 17 ms).

Step 6, after a retune to 941 MHz:

- `/api/identity`: `center_freq_hz` 941000000.0.
- Next averaged window: `sdr_center_freq_hz` 941000000.0, `freq_start_hz` 928000000.0.
- Manual recording `322750B-nano-super-retune-20261216T005436`: `.json` and
  `.detections.json` both `center_freq_hz` 941000000.
- UHD overflows over the whole run: 2, neither from a retune. One at start-up, one when the
  manual recording started (preceded by `RECV STALL ... trigger/record=71.6`, the existing
  recording-start stall, not this branch).

## Measured and REJECTED (do not retry)

- "Round trip is about the tune time (3.7 ms), so 20 ms is reachable as built": rejected. The
  tune is 5 ms of a 72 ms round trip; the loop wait alone is up to one 39 ms read.
- "The network is the gap": rejected. Loopback on the Jetson is 71.2 ms against 72.8 ms from
  the workstation.

## Measurement traps

- Grepping the log for `ovf=[1-9]` counts every TIMING line once the cumulative counter is 1
  (68 matches, one real overflow). Count "UHD overflow" lines instead.
- A run started from a long-lived background ssh died with SIGTERM when that ssh shell ended
  (2026-12-16 00:50:23, 27 h after start). Start it detached (`setsid nohup ... &`, stdin from
  /dev/null) from a short ssh call.

## Open, not yet answered

- How far the three overheads can be cut, and at what cost:
  - respond before writing `.env`: about 17 ms;
  - end the drain on the stream's end-of-burst instead of a 10 ms timeout: about 9 ms;
  - check for a retune between the packets of a read, not between whole reads: up to 39 ms
    (bigger change; the partial read has to be handled).
- The B205mini at HCRO and other sample rates (the read length scales with the chunk size).

## CORRECTION 2026-12-16: the round trip after Task 9

The "Open, not yet answered" overheads were cut (commits 18ec15f and 7953da4): a retune now
interrupts the current read (UHD reads of at most 2 ms, `RECV_SLICE_SEC`), the drain ends once
the stream is quiet after end-of-burst instead of on a 10 ms timeout, and `.env` is written
after the reply. The earlier answer's "targets MISSED" is superseded.

Same procedure as step 2, nano-super B200mini, 26 Msps, at 7953da4 (ms):

```
26MHz    out  n=20 status=[200] applied=['radio'] locked=['True'] rtt med/max=17.33/37.49 stall med/max=9.16/13.43 lock med/max=0.14/0.16
26MHz    back n=20 status=[200] applied=['radio'] locked=['True'] rtt med/max=16.65/19.72 stall med/max=8.72/11.04 lock med/max=0.15/0.21
1535MHz  out  n=20 status=[200] applied=['radio'] locked=['True'] rtt med/max=151.14/196.39 stall med/max=142.21/184.59 lock med/max=0.22/0.52
1535MHz  back n=20 status=[200] applied=['radio'] locked=['True'] rtt med/max=145.91/197.71 stall med/max=137.04/188.06 lock med/max=0.23/1.09
retunes_total 80, full_reconfigures_total 0
receive_loss before the loop: ovf=2 lost=9848064; after: ovf=2 lost=9848064 (both at start-up)
```

Both plan targets are met (under 20 ms and under 200 ms medians).

### Trap: UHD flags end-of-burst on the last two packets

The first version of the faster drain (18ec15f) stopped at the first packet with
`end_of_burst`. On hardware the receive-loss counter then grew on retunes with no "UHD
overflow" logged (overflow_events 1 to 9, 22.7M samples, gaps about the size of the stall).
A direct UHD probe (30 stop_cont cycles at 26 Msps) showed why: `end_of_burst` is set on a
full 2040-sample packet AND on a short packet that follows it contiguously, `more_fragments`
False on both:

```
(n, end_of_burst, more_fragments, tick)
(2040, False, False, 32674363), (2040, True, False, 32676403), (740, True, False, 32678443)
```

Stopping at the first flag left the short packet queued in 17 of 30 cycles; the next stream
read it first, so its old tick set `_next_tick` and the first new packet counted as a gap.
Do not end the drain on `end_of_burst`; after it, keep reading with a 2 ms timeout until a
read returns nothing (0 of 30 cycles left anything; drain about 2.3 ms).

### Still open

- The B205mini at HCRO and other sample rates were not measured.
- CPU cost of about 500 `recv` calls a second at 26 Msps (up from about 25): no overflow and no
  recv stall from it in this run, but not profiled.
