# Bursts and attribution as OpenZMS annotations

Status: revised 2026-12-07 against the real endpoint (zms-dst e46638a) and implemented the
same day on `feat/zms-burst-annotations`. First drafted 2026-10-20. Supersedes the 2026-10-18 draft ("Bursts and
attribution in ZMS observations"), which embedded bursts in the SigMF metadata
(`rfobs:bursts`) and left the timing open.

## Goal

Every burst RFObs attributes to a chosen device type goes to OpenZMS once, as an annotation
on the averaged observation of the window it started in, with what is known about it: when
and where it was, how strong, and what the decoder made of it. The link is the observation's
id, not timestamps.

Revision 2026-12-07 (after implementation): only bursts decoded by one of the
`ZMS_ANNOTATION_DECODERS` decoders are sent, by default SilverSpring-Mesh and the RFID
readers. Other bursts (other decoders, not decoded, not attempted, timed out, attribution
off) are counted as `filtered` and not sent. The `attribution` object below keeps its full
shape, so widening the choice later needs no change for consumers.

## The endpoint (zms-dst e46638a, `docs/annotations.md`)

`POST {DST}/observations/{observation_id}/annotations`, `X-Api-Token` (the sensor's token;
the policy accepts a monitor role), `Content-Type: application/json`. Body: one native
annotation, or `{"annotations": [...]}`. One observation per request. The batch is one
transaction: any invalid item fails the whole request with 400 and nothing is stored; an
unknown observation is 404. 201 returns the created annotations with their ids.

Native fields: `type` (required), `name`, `description`, `value` (JSON), `min_freq`,
`max_freq`, `sample_start`, `sample_count`, `metrics` (optional time-series mapping targets,
not used here). Measured on the local stack: 20 annotations per request, 77 ms median,
347 ms max.

OpenZMS does not yet accept a sensor-set observation id (`X-Api-Observation-Id` is honoured
only with `X-Api-Observation-Path`, for direct writes), so bursts link by the id returned in
the observation's 201.

## Decisions

| Decision | Choice |
|---|---|
| Transport | Native annotations, one request per observation. Nothing burst-related in the SigMF metadata |
| Which bursts are sent | Decoded by a `ZMS_ANNOTATION_DECODERS` decoder (default `silverspring,rfid`) |
| When a burst is sent | Once, when its attribution outcome is known; still undecoded after the 10 s timeout, it is not sent |
| Batching | Per observation: send when 20 of its bursts are final, or 0.5 s after the first one became sendable |
| Attribution timeout | 10 s after detection; then sent as `failed` with reason `timeout` |
| Observation link | The `id` in DST's 201 for the window's observation; also stored on the `avg_windows` row |
| Burst to window | The window whose `[start, start + duration)` holds the burst's start, matched in memory |
| Observation time | The window's start (today it is the time the window closed) |
| Observations | Unchanged otherwise: submitted when their window closes, no hold |

## How it fits together

```
window closes ──> observation submitted ──> 201 {id} ──> sender: window accepted (start, dur, id)
burst detected ──> sender: burst pending ──> outcome (isolation / attribution) or 10 s ──> final
final burst + accepted window ──> per-observation queue ──> POST (20 bursts or 0.5 s)
```

The sender (`zms/annotations.py`) runs on the event loop. It keeps:

- **Windows:** the recent windows (start, duration, tuning, state: `pending` / `accepted`
  with id / `rejected`). A window is forgotten 60 s after it closes.
- **Bursts:** each detected burst from detection until it is sent, with its detection
  fields and its outcome once known.

A burst is matched to a window by start time when both are known. A burst whose window was
rejected, or that no window covers within 60 s, is dropped and counted. Annotations cannot
be updated after creation, which is why a burst waits until it is final.

## Annotation

| Field | Value |
|---|---|
| `type` | `"rfobs-burst"` |
| `name` | The decoded model (e.g. `"SilverSpring-Mesh"`, `"RFID-Reader"`, `"SSM"`) when decoded, else `"burst"` |
| `min_freq`, `max_freq` | Burst band edges in Hz, integers (`center -/+ bandwidth / 2`) |
| `sample_start`, `sample_count` | Omitted: the observation carries an averaged PSD, not IQ samples |
| `value` | The burst object below |

There is no time column on annotations, so the burst's times live in `value`.

### Burst object (`value`)

Every key is always present; values that do not apply are `null`.

```json
{
  "schema": "rfobs-burst/v1",
  "burst_id": "4b80876d-42dd-45e0-bf3e-e3ae038eb214",
  "start": "2026-10-15T16:06:56.787000+00:00",
  "stop": "2026-10-15T16:06:56.799800+00:00",
  "duration_ms": 12.8,
  "center_freq_hz": 904007813.0,
  "bandwidth_hz": 218750.0,
  "peak_freq_hz": 904010000.0,
  "peak_power_db": -80.2,
  "peak_snr_db": 21.4,
  "attribution": { ... }
}
```

| Key | Source |
|---|---|
| `burst_id` | `detections.burst_id`, the id the sensor's database and burst files use |
| `start`, `stop`, `duration_ms` | `detections` (UTC, ISO 8601 with offset) |
| `center_freq_hz`, `bandwidth_hz`, `peak_freq_hz`, `peak_power_db` | `detections` |
| `peak_snr_db` | New: peak power minus the detector's per-bin noise floor at the peak bin, computed for every burst at detection and stored as `detections.peak_snr_db` |

### Attribution object

```json
"attribution": {
  "enabled": true,
  "status": "decoded",
  "reason": null,
  "decoders": ["ssm", "rfid", "silverspring", "rtl433"],
  "attempted_at": "2026-10-15T16:06:56.906498+00:00",
  "model": "SilverSpring-Mesh",
  "protocol_id": 383,
  "frames": 1,
  "fields": {"id": 1234}
}
```

| Key | Meaning |
|---|---|
| `enabled` | Whether isolation and attribution were both on when the burst was detected |
| `status` | One of the values below |
| `reason` | Why a burst was `not_attempted` or `failed`; `null` otherwise |
| `decoders` | The attribution decoders enabled (`ATTRIBUTION_DECODERS`), `null` when disabled |
| `attempted_at` | When the decoders ran (`null` unless `decoded` or `not_decoded`) |
| `model`, `protocol_id`, `frames` | First decoded frame's model, rtl_433 protocol number (if any), number of frames (`decoded` only) |
| `fields` | Decoded content of the first frame, without bookkeeping keys (`time`, `model`, `count`, `num_rows`, `rows`, `codes`, `mod`, `freq*`, `rssi`, `snr`, `noise`, `protocol`, `mic`); `decoded` only |

`status`:

| Value | Meaning |
|---|---|
| `decoded` | A decoder recognised the burst |
| `not_decoded` | The decoders ran and nothing matched |
| `not_attempted` | Attribution was on but this burst was not tried; see `reason` |
| `failed` | A decoder errored (`reason: "error"`) or the 10 s timeout passed (`reason: "timeout"`) |
| `disabled` | Isolation or attribution was off: `enabled` is `false` and every other key except `status` is `null` |

`reason` for `not_attempted`, recorded per burst where the pipeline decides it:

| Value | Where |
|---|---|
| `below_snr` | Isolation gate: under `ISOLATION_SNR_DB` at the peak bin |
| `copy` | Isolation gate: a copy of a stronger burst (`ISOLATION_COPY_DB`) |
| `rate_limited` | Isolation gate: over `ISOLATION_MAX_PER_SEC` (or the long-burst cap) |
| `queue_full` | Isolation queue full, or dropped from the attribution queue for a stronger burst |
| `iq_expired` | Samples already overwritten in the IQ ring |
| `error` | Isolation raised an error for this burst |
| `no_decoder` | No enabled decoder applies to the burst |

A burst longer than `ISOLATION_MAX_BURST_SEC` is isolated truncated and decoded like any
other, so it takes its decoder's status.

Raw bit rows (rtl_433 `rows`) are not sent: they can be kilobytes per burst, and at HCRO
volumes (74,000 to 1.13 million detections per sensor per day, 21 to 28 November 2026) they
would dominate. They stay in the sensor's database.

## Sensor changes

1. **Peak SNR at detection.** The burst thread computes `peak_snr_db` for every completed
   burst with `peak_bin_snr` (today called only when isolation is on) and carries it on the
   fingerprint; `detections.peak_snr_db REAL` is added by the column migration.
2. **Per-burst outcome.** Isolation and attribution report `(burst_id, status, reason)` to an
   optional outcome sink: the gate's per-burst reasons, `queue_full` at submit and drain,
   `process_batch` states, attribution-queue evictions, and the worker's `failed` and
   `no_decoder` branches. Decoded and not-decoded results come from the attribution result
   itself. Thread-safe: the isolation thread hands outcomes to the loop.
3. **Observation id.** `ZmsClient.send_sigmf_archive` and `ZmsMonitor.submit_observation`
   return a `SubmitResult` (truthy when accepted) carrying the 201's `id`. The streaming
   processor gives the sender the window's start, duration, tuning and result, and writes the
   id to `avg_windows.observation_id` (new nullable column).
4. **Observation time.** The envelope's timestamp is the window's start.
5. **Sender** (`zms/annotations.py`): windows, pending bursts, per-observation batches, the
   10 s timeout, the queue cap, counters. Built from the settings below, started with the ZMS
   monitor, fed by the streaming processor (detections, outcomes, attribution results,
   observation results). `ZmsClient.post_annotations(observation_id, annotations)` makes the
   call.
6. **Status.** `/api/zms/status` gains an `annotations` block: `enabled`, `sent`, `batches`,
   `retries`, `timeouts`, `filtered`, `dropped_no_observation`, `dropped_no_window`,
   `dropped_batch_error`, `dropped_queue_full`, `pending`, `last_error`.

## Error handling

- **Observation rejected or failed:** its bursts are dropped and counted
  (`dropped_no_observation`). Observations are not retried today.
- **Batch rejected (400) or failed (timeout, 5xx):** retried once after 5 s, then dropped and
  counted (`dropped_batch_error`), with the status and the first error logged. A 404 is not
  retried.
- **Sensor restart:** the sender is in memory; pending bursts are lost, as unsent
  observations are today. Their data stays in the sensor's database.
- **Backlog:** at most 10,000 pending bursts; beyond that the oldest are dropped and counted
  (`dropped_queue_full`).
- **Replay:** no observations are submitted during a replay, so no annotations either.

## Settings

| Setting | Default | Meaning |
|---|---|---|
| `ZMS_ANNOTATIONS_ENABLED` | `false` | Send burst annotations (needs ZMS submission on) |
| `ZMS_ANNOTATION_BATCH` | `20` | Send an observation's bursts at this many |
| `ZMS_ANNOTATION_FLUSH_SEC` | `0.5` | ...or this long after the first became sendable |
| `ZMS_ATTRIBUTION_TIMEOUT_SEC` | `10` | Send a burst as `failed` / `timeout` after this long |
| `ZMS_ANNOTATION_QUEUE_MAX` | `10000` | Pending-burst cap |
| `ZMS_ANNOTATION_DECODERS` | `silverspring,rfid` | Send only bursts these decoders recognised (names as in `ATTRIBUTION_DECODERS`); on the Config page |

## Testing

- Burst object: every key present for each `status` and `reason`, including attribution off;
  `name` is the model when decoded; `min_freq`/`max_freq` integers from the band.
- Window matching: a burst crossing a boundary goes to the window holding its start; a burst
  waits for its window's result; a rejected window drops its bursts.
- Sender: batch at 20 and at 0.5 s; one request per observation; a burst waits for its
  outcome, then goes out after 10 s as `failed` / `timeout`; retry once then drop; queue cap
  drops oldest first; each burst sent exactly once.
- Outcomes: each isolation gate reason, `queue_full`, eviction, `failed`, `no_decoder`.
- Peak SNR: computed with isolation off, stored on the detection.
- Client: `post_annotations` request shape and status handling; `SubmitResult` id parsing.
- End to end against the local OpenZMS stack (`scripts/zms_local_setup.py`): a mock sensor's
  observations carry annotations whose `observation_id` is the observation's.

## Not in scope

- The interference flag and per-bin violations.
- Raw bit rows.
- Retrying failed observations, and sensor-set observation ids (OpenZMS supports neither for
  this path yet).
- Mapping annotations into OpenZMS time series (`metrics`); possible later with no change to
  the sender beyond adding the target. **Added 2026-12-15:** opt-in `ZMS_ANNOTATION_METRIC_ID`
  adds `metrics: [{"metric_id": ...}]` to every annotation; the `rfobs-burst` metric's schema is
  `BURST_METRIC_SCHEMA` in `zms/annotations.py` (OpenZMS's generic mapper, zms-dst e46638a).
  Tested on the local stack: values carry every schema field, a null optional field is left
  out, one burst failing the schema fails its whole batch (400), and each value's time is the
  observation's start, not the burst's.
