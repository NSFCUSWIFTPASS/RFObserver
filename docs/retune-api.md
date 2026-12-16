# Retune API

Move a running sensor to a new frequency without re-opening the radio. A
frequency-only change on a single-frequency sensor retunes the live stream and
returns once the synthesizer has locked. Recordings, pre-roll and isolation
cuts never span the retune, and a scheduled run that opens after it never
reads samples from the old tuning.

- JSON in and out, no authentication, no CORS: call it from a server or a
  script.
- Frequencies are integer Hz.
- Send both `frequency_start` and `frequency_end`, with the same value for a
  single frequency. A body with only `frequency_start` can leave an old
  `frequency_end` behind, which makes the sensor sweep and takes the slow
  path (a full reconfigure).

## One sensor: `POST /config/apply`

The sensor path is `/config/apply`, not under `/api`.

```bash
SENSOR=http://sensor:8888
curl -s -X POST "$SENSOR/config/apply" -H "Content-Type: application/json" \
  -d '{"frequency_start": 941000000, "frequency_end": 941000000}'
```

```json
{
  "status": "ok",
  "changed": ["frequency_start", "frequency_end"],
  "retune": {
    "applied": "radio",
    "requested_hz": 941000000,
    "center_freq_hz": 941000000,
    "lo_locked": true,
    "lo_lock_ms": 5.2,
    "stall_ms": 6.1,
    "valid_from_utc": "2026-12-14T18:30:00.123456789Z",
    "stream_position": 123456789,
    "error": null
  }
}
```

| Field | Meaning |
|---|---|
| `applied` | How the change took effect: `radio` (retuned the running radio), `settings` (Standby: saved, applied at the next activation), `reconfigure` (a full reconfigure superseded a pending retune) |
| `requested_hz` | The frequency asked for |
| `center_freq_hz` | The frequency the radio read back after tuning |
| `lo_locked` | The synthesizer reported lock (see [Caveat](#caveat)) |
| `lo_lock_ms` | Time from the tune command to lock, in milliseconds |
| `stall_ms` | Time the sample stream was stopped, in milliseconds |
| `valid_from_utc` | UTC time of the first sample at the new tuning |
| `stream_position` | Sample index of that first sample in the stream |
| `error` | Error text, or `null` |

Cases:

- In Standby the response has `"retune": {"applied": "settings"}` and no radio
  timings.
- A full reconfigure (a sweep, or other pipeline fields in the same body)
  answers 200 with no `retune` key. When a full reconfigure supersedes a
  pending retune, `applied` is `reconfigure`.

Errors:

| Status | Meaning |
|---|---|
| 400 | The frequency is out of range for the radio. Nothing changed. |
| 502 | The tune failed: the old frequency is restored, other edits in the body are saved, and settings and `.env` name the frequency the radio is at. Or the stream could not be stopped for it: settings keep the old frequency, but the receiver loop has stopped ("Receiver loop crashed" in the log), so restart the sensor. |
| 504 | The retune did not complete within 5 s. The settings are kept and the radio still retunes. If that tune then fails, the sensor points settings and `.env` back at the frequency the radio is at. |

## Several sensors: `POST /fleet/api/retune`

The fleet sends the same frequency to the chosen sensors at once and reports
each.

```bash
FLEET=http://fleet:8890
curl -s -X POST "$FLEET/fleet/api/retune" -H "Content-Type: application/json" \
  -d '{"sensors": ["a", "b"], "frequency_start": 941000000, "frequency_end": 941000000}'
```

```json
{
  "results": {
    "a": {
      "ok": true,
      "status": 200,
      "detail": null,
      "retune": {"applied": "radio", "requested_hz": 941000000, "lo_locked": true},
      "elapsed_ms": 18.4
    },
    "b": {
      "ok": false,
      "status": 502,
      "detail": "ConnectError: refused",
      "retune": null,
      "elapsed_ms": 3.1
    }
  },
  "warnings": []
}
```

- `sensors` (required): ids of known sensors. `frequency_start` (required):
  integer Hz, not a boolean. `frequency_end` defaults to `frequency_start`.
- Each sensor is sent `POST /config/apply` with
  `{"frequency_start": F, "frequency_end": E}`. The fleet waits up to 8 s per
  sensor, longer than the sensor's own 5 s retune wait.
- Per sensor: `ok`, `status` (the sensor's HTTP status, 502 when unreachable),
  `detail` (the sensor's error, or `null`), `retune` (the sensor's block,
  `null` on failure), `elapsed_ms` (the fleet's round trip to that sensor).
- A sensor that answers 200 with a JSON body but no `retune` block did a
  full reconfigure (it was sweeping, or other settings changed). The fleet
  adds the warning
  `"<id>: retuned with a full reconfigure (sweeping or other settings changed)"`.
- The status is 200 if any sensor succeeded, else 400 if any answered 4xx,
  else 502. A 502 can mean every sensor answered 504: their tunes are still in
  progress, so check `/api/health` `tuning` on each before retrying. A
  malformed request (no sensors, an unknown sensor, a bad frequency) is 400
  with `detail`. `results` follow the request order.

## Timing

Measured on a B200mini, returning at LO lock. `stall_ms` and the apply round
trip are:

- about 5 to 10 ms for hops under 100 MHz;
- about 55 to 110 ms past 100 MHz;
- up to about 150 ms for hops of 500 MHz or more;
- plus HTTP overhead.

Lower sample rates recalibrate more slowly (about 105 ms at 26 Msps against
55 ms at 56 Msps). A fleet call adds one more HTTP hop, and takes as long as
the slowest sensor.

## Caveat

`lo_locked` means the synthesizer locked, not that the signal has fully
settled. Settling after the retune is unmeasured. Use `valid_from_utc` and
`stream_position` to find the first sample at the new tuning, and treat the
first samples after it with care.
