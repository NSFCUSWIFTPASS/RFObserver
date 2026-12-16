# Fleet master on nano-super (feat/fleet-master, Task 6)

## The question

2026-12-16, 18:48 to 19:08 UTC. Branch `feat/fleet-master` at 28d79f1 on nano-super
(Jetson Orin Nano Super, JetPack 6.2, Python 3.10) with the B200mini (serial 322750B),
26 Msps, gain 35, 915 MHz. With `RFOBS_FLEET_ENABLED=true`:

- Does the sensor run the fleet as a supervised child?
- Does the fleet list the master's own sensor?
- Does the fleet load the sensor?
- Does "restart" come back under systemd?
- Does a killed sensor take its fleet child with it?

## The answer

Yes to all five. The fleet answered on its port and listed `nano-super-master` as `self`, with a
browser link on the LAN address. With the fleet's Live page open for 5 minutes the sensor
logged no new overflows and no new receive stalls, the same as 5 minutes without a browser.

`POST /api/restart` answered 202, and systemd brought the sensor back in about 12 s, with a
new fleet child. A SIGKILLed sensor's fleet child was gone within 2 s, and systemd restarted
both.

## Procedure

1. **Ports:** 8081 for the fleet and 8082 for the sensor, not 80. Binding 80 as an
   unprivileged user would need a system change on the box (ledger ruling). The move from
   80 to 8080 is covered by the unit and integration tests, not here.
2. **Run under a supervisor:** `systemd-run --user --unit rfobs-fleet-test -p
   Restart=on-failure -p RestartSec=3`, so `INVOCATION_ID` is set and the restart path is
   live. `PYTHONPATH` points at the branch worktree, and the venv is the box's.
3. **Self entry:** read `GET :8082/api/health` `fleet` and `GET :8081/fleet/api/sensors`.
4. **Load:**
   - The quiet window was 5 minutes with no browser, from 18:55:21.
   - The loaded window was 5 minutes with the fleet's `/live` page open in headless
     Chromium on the workstation, from 19:00:51. It showed the master's tile live:
     "Connected, 0.3 s behind".
   - Measured with the sensor's own counters (health `overflow_events`, and the TIMING line's
     `ovf`, `stalls` and `dropped`), plus "RECV STALL" and "UHD overflow" lines counted only
     from this run's start.
5. **Restart:** `POST :8082/api/restart`, then poll health until it answers with a new
   uptime, and read systemd's `NRestarts`.
6. **Crash:** `kill -9` on the unit's MainPID; check the fleet child's pid, then systemd's
   restart, then the count of fleet processes.

## Evidence

```
health fleet: {'enabled': True, 'port': 8081, 'state': 'running', 'pid': 111530,
               'restarts_total': 0, 'last_exit_code': None, ...}
fleet sensors: [('nano-super-master', 'self', '127.0.0.1', 8082, 'http://192.168.97.153:8082')]
```

| Window | overflow_events | lost | stalls (TIMING) | dropped chunks | RECV STALL / UHD overflow lines |
|---|---|---|---|---|---|
| start 18:55:21 | 2 | 7,060,171 | 2 | | (start-up) |
| quiet end 19:00:38 | 2 | 7,060,171 | 2 | 2 | 0 / 0 |
| live end 19:05:53 | 2 | 7,060,171 | 2 | 3 | 0 / 0 |

The fleet child wrote 74 log lines into the sensor's log in the loaded window.

```
POST /api/restart -> 202 {"restarting":true,"fleet_url":"http://192.168.97.153:8081/",
                          "sensor_url":"http://192.168.97.153:8082/"}
back after about 12 s: uptime 2.0, fleet running, pid 112044 (was 111819); NRestarts=1
kill -9 112004 (sensor): fleet child 112044 gone after 2 s; NRestarts=2;
  one fleet process afterwards; back: fleet running, pid 112172
```

## Measured and REJECTED (do not retry)

- **A transient user unit without lingering.** On nano-super `Linger=no`, so the user's
  systemd stops when the last login session closes. Each short ssh command is its own
  session, so the first test unit disappeared between commands, and the quiet-window read
  failed. Hold one ssh session open for the length of the test (`ssh ... 'sleep 3000'` in
  the background), or enable lingering, which is a system change.

## Measurement traps

- **The user journal keeps almost nothing** (2 lines) on nano-super. Send the unit's output to
  a file (`-p StandardOutput=append:...`) to count log lines.
- **I reused `~/rfobs-fleet-run` without looking first.** It already held an October fleet
  test: its `rf.db`, its `.env` and a 5M-line `log.txt`. Two consequences:
  - The first counts of "RECV STALL" (924) and "UHD overflow" (136,729) were from that old
    log. Count only from this run's start time.
  - This run appended to that log, added rows to that DB, and read that `.env`, which turned
    on isolation and attribution.

  Nothing was deleted. Use a fresh directory next time.
- **The quiet and loaded windows ran back to back in one process,** so the loaded window's one
  extra dropped chunk (2 to 3) cannot be told apart from chance in 5 minutes.

## Open, not yet answered

- **Port 80 on hardware:** binding it as the systemd service user (`CAP_NET_BIND_SERVICE`) was
  not tested; it is the same capability the sensor uses today.
- **The Config page "Restart now" flow in a real browser:** only the API was exercised here,
  not the page's wait, poll and navigate steps.
- **Longer runs:** the windows were 5 minutes each, with one browser.
