# Fleet master: the fleet UI on port 80 of one sensor, from a single deployment

Status: draft for approval, 2026-12-16. Branch `feat/fleet-master`.

## Intent

Today a multi-sensor site runs fleet mode as a second, hand-started process next to one
sensor: at HCRO, `rfobserver fleet` on hcro-jet-001 at port 8888, while that sensor serves
its own page on port 80. The user wants:

- **A single deployment.** One install, one systemd unit, one `.env`, one upgrade. No
  separate fleet process to start or remember.
- **The fleet at the master's plain address** (port 80).

Any sensor can be made the "master" with one switch. The master's own sensor page moves to
another port.

## Goals

- `RFOBS_FLEET_ENABLED=true` on a sensor makes `rfobserver run` start and supervise the
  fleet UI as a child process on `RFOBS_FLEET_PORT` (default 80).
- The master's own sensor page serves on `RFOBS_WEB_PORT`. When the fleet is enabled and both
  ports would be 80, the sensor page moves to 8080 automatically, and that is saved to `.env`.
- The fleet always lists the master's own sensor, without discovery or manual entry.
- The switch is on the Config page as well as in `.env`. Changing it needs a restart, which
  the page offers ("Restart now"), and the browser is sent to the new address afterwards.
- The fleet's state shows in the sensor's `/api/health`.
- The sensor page's nav bar gets a "Fleet" link on the master.

## Non-goals

- Coordinating several masters. Each master's fleet is independent, with its own sensor
  list.
- Serving the sensor UI under a path prefix (for example `/sensor/`) on port 80.
- Any change to fleet mode's features, mDNS discovery, or manual sensor entries.
- Removing standalone `rfobserver fleet`. It stays as it is.

## Anti-goals

- The fleet must never slow the sensor. Its live fan-out, proxies and page work run in their
  own process, never in the sensor's event loop or GIL. The HCRO sensors are load-sensitive
  (hcro-jet-005 logs thousands of overflows a day).
- A crashing or misconfigured fleet must never stop the sensor or its pipeline.
- No silent port clash: if the fleet port is taken, the sensor keeps running and health says
  why the fleet is down.

## Approaches considered

| | Approach | Trade-off |
|---|---|---|
| A (chosen) | `rfobserver run` starts `rfobserver fleet` as a supervised child process | One unit, one `.env`, one switch; the fleet is isolated in its own process |
| B | One process serves both apps (fleet on 80, sensor on 8080, one event loop) | Simplest packaging, but fleet traffic shares the sensor's event loop and GIL |
| C | Two systemd units, installed together (`install.sh --master`) | Isolated, but two services to install, enable, upgrade and troubleshoot |

The user chose A: it meets "single deployment" and keeps the fleet out of the sensor's
process.

## Design

### Settings (`config.py`, all `RFOBS_`-prefixed in `.env`)

| Setting | Default | Meaning |
|---|---|---|
| `FLEET_ENABLED` | `False` | This sensor is the master and runs the fleet UI |
| `FLEET_PORT` | `80` | Port the fleet serves on |
| `FLEET_STATE_DIR` | `fleet` | Fleet state (`fleet.json`, `prefs.json`), relative to the working directory (`/var/lib/rfobserver` under systemd) |
| `FLEET_MDNS` | `True` | The fleet looks for sensors on mDNS (standalone `--no-mdns` equivalent) |

Port rule, applied at start-up before anything binds: if `FLEET_ENABLED` and `WEB_PORT ==
FLEET_PORT`, set `WEB_PORT = 8080`, log it, and persist it to `.env`. If 8080 is also
`FLEET_PORT`, refuse to start the fleet, log why, and report it in health. The sensor runs
either way.

`WEB_PORT == 0` (headless sensor) with the fleet on is allowed: the fleet runs and lists the
master's own sensor as unreachable (it has no page). Builder's call whether to warn.

### The child process (`pipeline/fleet_child.py`, new)

A small supervisor owned by `pipeline/app.py::run`, started after the web server is up,
stopped in run's cleanup.

- **Command:** the same interpreter and entry point as the sensor:
  `sys.executable -m rfobserver fleet --host <WEB_HOST> --port <FLEET_PORT> --state-dir
  <FLEET_STATE_DIR> [--no-mdns] --self <WEB_PORT>` (see "The master's own sensor").
  The child inherits the environment, so `CAP_NET_BIND_SERVICE` from the unit lets it bind
  port 80 like the sensor does today.
- **Output:** each line of the child's stdout/stderr is logged by the sensor under a logger
  named `rfobserver.fleet_child`, so `journalctl -u rfobserver` shows both.
- **Restarts:** if the child exits, restart after 2 s, doubling to at most 60 s while it
  keeps exiting within 30 s of starting; reset the backoff after 5 minutes up. Never give up.
- **Stop:** on sensor shutdown, SIGTERM the child, wait up to 5 s, then SIGKILL. The child
  must not outlive the sensor: use a process group and `PR_SET_PDEATHSIG` (Linux) so a
  SIGKILLed sensor takes the child with it.
- **Health:** `/api/health` gains `fleet`:
  `{"enabled": bool, "port": int, "state": "running" | "restarting" | "stopped" |
  "refused", "pid": int | null, "restarts_total": int, "last_exit_code": int | null,
  "since_utc": str | null, "detail": str | null}`. `refused` is the configuration clash case
  (both ports would be equal). Any other failure to start, including another process already
  holding the fleet port, shows as `restarting` with `detail` set to the child's last output
  line (for example uvicorn's "address already in use"); no pre-bind check. (Design call.)
  `enabled: false` with every other key null when the fleet is off. A fleet that is down does
  not make the sensor's health `degraded`; builder's call whether to add a separate flag.

### The master's own sensor

`rfobserver fleet` gains `--self PORT`: the fleet registers the local sensor at
`127.0.0.1:PORT` under its hostname (`/api/identity`'s id), `source="self"`.

- A `self` entry is pinned: it is kept across restarts, cannot be removed from the Sensors
  page, and keeps its slot (and so its colour).
- An mDNS sighting of the same hostname updates nothing on a `self` entry (same rule as
  `manual` in `Registry.seen_on_mdns`), so the master never appears twice.
- If `fleet.json` already holds the master's hostname as `mdns` or `manual` (an existing
  HCRO state dir), the entry becomes `self` and keeps its slot.
- When the fleet starts without `--self` (the fleet switched off and the state dir reused by
  a standalone `rfobserver fleet`, or the hostname changed), any `self` entry is demoted to
  `manual`: kept with its slot, and removable again. (Design call.)
- The self address is `WEB_HOST` when it is a specific address, and `127.0.0.1` when it is a
  wildcard (`0.0.0.0` or `::`). (Design call.)
- Links the fleet shows for the master's sensor page use the master's LAN address and
  `WEB_PORT`, not `127.0.0.1`, so a browser elsewhere can follow them. Builder's call how:
  the request's Host header with the self port is the simplest.

### Config page and restart

- The Config page gets a "Fleet" group: an "Enabled" switch, "Fleet port", and a read-only
  line with the fleet's state from health.
- `FLEET_*` changes are persisted but take effect at the next start. They are not pipeline
  fields in `/config/apply`, so applying them never reconfigures or re-opens the SDR. After
  applying one, the page shows "Restart to apply" with a "Restart now" button.
- **Restart:** a new `POST /api/restart` (refused with 409 while replaying or recording,
  with the reason) stops the pipeline cleanly and exits with a dedicated code, so systemd's
  `Restart=on-failure` brings it back. The response carries the URLs the page should go to
  once it is back: the fleet URL when the fleet is on, and the sensor page's new URL when
  its port moved. The page polls the new address and navigates when it answers.
- The exit code goes in `pipeline/app.py` next to the watchdog's (90); builder's call which
  value, documented there.
- Restart works only under a supervisor that restarts the process. The endpoint answers 409
  ("not running under systemd; restart it by hand") when `INVOCATION_ID` is not in the
  environment (systemd sets it for every service), and the Config page shows that message
  instead of polling. (Design call.)

### Navigation

- On the master, the sensor nav bar shows a "Fleet" link to `http://<host>:<FLEET_PORT>/`
  (port omitted when 80), using the host the browser used.
- The fleet already links to each sensor's page; the self entry follows the rule above.

### mDNS

The sensor's mDNS advert already carries `WEB_PORT`, so other fleets find the master's
sensor page on its new port with no change. The fleet does not advertise itself. Builder's
call whether to add a separate service type for it; not required.

### Install and docs

- `deploy/install.sh`: no change needed for a normal sensor. A `--master` flag that writes
  `RFOBS_FLEET_ENABLED=true` and `RFOBS_WEB_PORT=8080` to the `.env` is a convenience, not
  required.
- `deploy/rfobserver.env.example` and the README: the new settings and the port rule.
- `tools/daily_check.py`: `--fleet` default and examples move from `:8888` to port 80, and
  the master's `--sensor` URL to `:8080`. That is on `fix/daily-check-tone-start`, not main
  (another tool depends on main's copy); keep the change on that branch.

## Testing

- **Unit:**
  - the port rule (both 80, both 8080, headless);
  - the supervisor's backoff, reset and stop with a fake child command;
  - the `self` registry entry: pinned, not removable, mDNS cannot overwrite it, an existing
    `mdns` entry is converted and keeps its slot;
  - health shape when the fleet is off, running, restarting or refused;
  - the restart endpoint's refusals and response.
- **Integration:** `rfobserver run` with the mock receiver, `FLEET_ENABLED=true`,
  `FLEET_PORT` and `WEB_PORT` on free high ports: the fleet answers, lists the master's own
  sensor, the sensor page answers on its port, killing the child brings it back, and stopping
  the sensor stops the child.
- **Hardware:** on nano-super (not HCRO), as a systemd-style run on port 80: the fleet on 80,
  the sensor on 8080, the B200mini pipeline unaffected (no change in overflow rate with a
  browser on the fleet's Live page).

## HCRO rollout (after merge, with the user's go-ahead)

hcro-jet-001 becomes the master. The fleet address changes from `10.1.42.31:8888` to
`10.1.42.31`, and that sensor's own page moves to `10.1.42.31:8080`. The hand-started fleet
on 8888 is stopped, and its state dir copied to `/var/lib/rfobserver/fleet` so sensor order
and colours are kept. HCRO sensors are read-only for this session; applying it is the
user's call.

## Left to the builder

- The exit code value for a requested restart.
- Whether a down fleet sets any health flag beyond `fleet.state`.
- How the self entry's outward link learns the master's address.
- Whether to warn on a headless master.
- The exact Config page layout (Apple-style, matching the existing groups).

## Open

- Several masters at one site are allowed but not coordinated; whether that needs a guard is
  not decided.
