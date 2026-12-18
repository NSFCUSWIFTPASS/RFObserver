# NNE60 full-band 1 ms bursts are an out-of-band LTE/NR uplink in DRX

## The question

2026-12-17. HCRO fleet, sensor NNE60 (hcro-jet-001, B205mini serial 3227508,
RFObserver 0.19.0b0, 915 MHz centre, 26 MS/s, 35 dB gain).

The question was what the energy coming into NNE60 is. A 2 s IQ capture
(schedule `9ee8bf5f2c7e`, 20:03:08 UTC) showed two things:

- **Raised floor:** a steady floor about 26 dB above a quiet sensor: -29 dBFS
  against -55 dBFS on N830 (jet-005).
- **Bursts:** short full-band bursts 16 to 18 dB above that floor, peaking at
  26046 to 29611 of 32767 counts.

## The answer

The bursts are a nearby cellular UE (LTE, or NR: timing cannot tell them
apart) transmitting outside 902-928 MHz. Its timing matches connected-mode DRX
exactly:

- **Short cycle:** 1 ms reports on an 80 ms short DRX cycle.
- **Long cycle:** after a few short cycles, the 320 ms long DRX cycle.

NNE60 sees each 1 ms report as flat energy across its whole band. The raised
floor is a separate, older matter (see "Open").

Plot: `docs/debugging/assets/2026-12-17_nne60-oob-lte-drx.png`.

## Procedure

1. **Capture and level check.** 2 s fleet capture on jet-001 only. Total power
   in dBFS was compared with W230 (jet-003, 04:51 UTC) and N830 (jet-005,
   2026-12-16 21:13 UTC) captures at the same gain. This isolates the absolute
   input level from the per-bin dB values, which are relative.
2. **Spectrum and waterfall** (4096-point FFT, 157 us rows). The floor is flat
   across 26 MHz, with only the receiver's own anti-alias roll-off at the
   edges. The waterfall shows thin horizontal lines.
3. **Burst finder on total power** (10 us rows, threshold 3 dB over the
   median). This finds the lines as 10 bursts.
4. **Edge timing** (1 us smoothing, start = first sample 6 dB over the
   median). This gives the start and length of each burst. Measuring at 1 us
   is what shows the length is exactly 1 subframe and the gaps are exact
   multiples of 80 ms.
5. **Intra-burst content.** A 256-point spectrogram inside a burst, the
   strongest bin per row, and the envelope kurtosis. There is no carrier, chirp
   or hop: the strongest frequency is random from row to row, and the
   kurtosis is 3.2, which is noise-like. So the burst is broadband energy, not
   an in-band signal.
6. **Spec check** against the primary 3GPP Rel-9 text (sources below).

## Evidence

| # | start (ms) | gap (ms) | length (us) |
|---|---|---|---|
| 1 | 2.2867 | | 1000 |
| 2 | 65.2872 | 63.0005 | 1000 |
| 3 | 145.2874 | 80.0002 | 1000 |
| 4 | 225.2875 | 80.0000 | 1183 |
| 5 | 305.2872 | 79.9997 | 999 |
| 6 | 625.2867 | 319.9995 | 1000 |
| 7 | 945.2864 | 319.9997 | 1000 |
| 8 | 1265.2862 | 319.9998 | 999 |
| 9 | 1585.2857 | 319.9995 | 999 |
| 10 | 1905.2565 | 319.9708 | 1028 |

- **Period:** the long-cycle period fitted on bursts 5-9 is 319.9997 ms on the
  sensor clock. That is about 1 ppm from 320 ms and within the two clocks'
  tolerances.
- **Grid:** every burst from 2 on lies within 0.05 ms of 65.287 + n x 80 ms.

Spec text (verbatim values):

- **TS 36.331 v9.18.0, DRX-Config:**
  - `shortDRX-Cycle` includes `sf80`.
  - `longDRX-CycleStartOffset` includes `sf320 INTEGER(0..319)`.
  - `drxShortCycleTimer INTEGER (1..16)`.
- **TS 36.321 v9.6.0, 5.7:**
  - After the inactivity timer, the UE uses the short cycle, starting
    `drxShortCycleTimer`.
  - "if drxShortCycleTimer expires in this subframe: use the Long DRX cycle".
  - Outside Active Time, "SRS shall not be reported", and CQI/PMI/RI on PUCCH
    likewise.
- **TS 36.213 v9.3.0, periodicities:**
  - Table 7.2.2-1A (FDD CQI/PMI) has Np 2, 5, 10, 20, 40, 80, 160, 32, 64 and
    128 ms.
  - Table 8.2-1 (FDD SRS) has TSRS up to 320 ms.
  - Table 10.1-5 (SR) has 1 to 80 ms.
- **TS 36.331, PCCH-Config:** `defaultPagingCycle` is rf32, rf64, rf128 or
  rf256. Idle paging is downlink only, so it does not explain uplink bursts.

Sources:

- 3GPP TS 36.213 V9.3.0 (ARIB STD-T63 appendix PDF)
- ETSI TS 136 331 V9.18.0
- ETSI TS 136 321 V9.6.0

Text was extracted with `pdftotext -layout`.

## Measured and REJECTED (do not retry)

- **Idle-mode paging (rf32 = 320 ms) as the cause.** Rejected: an idle UE only
  receives at its paging occasion, so it would show no uplink burst.
- **Something on the sensor's own sample clock** (a USB or DMA artefact).
  Rejected: the burst clock drifts against the sample clock (about 1 ppm on
  the long cycle, and burst 10 is 29 us early). The source has its own
  oscillator.
- **An in-band 902-928 MHz signal.** Rejected: there is no carrier, the
  strongest bin is random, and the energy is flat across all 26 MHz with the
  receiver's own roll-off. The energy enters as broadband desense or the UE's
  wideband emission, not as a channel in this band.

## Measurement traps

- **The averaged history hides the bursts.** The 1 s averaged windows (and
  the Dashboard waterfall) average a 1 ms burst into about +0.1 dB, so they
  show almost nothing. Use IQ.
- **Wrong grid phase.** My first check of the 80 ms grid used phase 5.3 ms
  (taken from a mistyped anchor) and found nothing. The true anchor is
  65.287 ms.
- **Naive times on the waterfall API.** `/api/averaged/waterfall` reads naive
  `since`/`until` as sensor-local time. Send `+00:00`.

## Open, not yet answered

- **The extra burst.** Burst 1 comes 63 ms before the grid, probably the tail
  of data activity or the inactivity timer. Not checked.
- **LTE or NR, and which band.** The UE's band and RAT are unknown. Timing
  alone cannot separate LTE from NR.
- **Other sensors.** Whether the other sensors also see these bursts is not
  checked.
- **How often it happens.** Not checked: this was a single 2 s capture.
- **NNE60's steady floor** (about -105 on the sensor scale, 25 dB above N830,
  flat for 30 days) is not explained. It may be front-end gain (an LNA in the
  antenna line) or broadband interference. This needs the sensors' front-end
  hardware details.
