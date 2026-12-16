# Fleet Master Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One switch (`RFOBS_FLEET_ENABLED`) makes a sensor run the fleet UI as a supervised child process on port 80, with its own page on another port, from the sensor's single deployment.

**Architecture:** `rfobserver run` starts `python -m rfobserver fleet ...` with `asyncio.create_subprocess_exec` after its web server is up. A small supervisor class restarts it with backoff, logs its output and reports its state in `/api/health`. The fleet learns about the master's own sensor from new CLI flags and pins it as a `self` registry entry. A `POST /api/restart` endpoint lets the Config page apply port changes.

**Tech Stack:** Python 3.10+, asyncio subprocesses, FastAPI, Jinja2 templates, plain JS, pytest and pytest-asyncio.

**Spec:** `docs/superpowers/specs/2026-12-16-fleet-master-design.md`

## Global Constraints

- **Python and checks:** Python 3.10 compatible. Before every commit, run:
  - `ruff check src/ tests/`
  - `ruff format --check src/ tests/`
  - `PYTHONPATH= .venv/bin/mypy src/rfobserver/`
  - `PYTHONPATH= .venv/bin/pytest tests/unit/ -x -q --deselect tests/unit/test_isolation_storage.py::test_storage_tick_under_the_cap_does_not_walk_again`
  - `PYTHONPATH= .venv/bin/pytest tests/integration/ -x -q`

  Run them in the foreground, one at a time: the host is low on memory.
- **Commits:** stage explicit paths only. No attribution lines. No emojis, and no em-dashes in code, UI or docs.
- **Settings:** UPPER_CASE, with these defaults: `FLEET_ENABLED = False`, `FLEET_PORT = 80`, `FLEET_STATE_DIR = "fleet"`, `FLEET_MDNS = True`. The sensor page falls back to port `8080`.
- **Health:** `/api/health` gains `fleet`, with exactly these keys: `enabled`, `port`, `state` (`"running" | "restarting" | "stopped" | "refused"`), `pid`, `restarts_total`, `last_exit_code`, `since_utc`, `detail`. With the fleet off: `{"enabled": false}` and every other key `null`. A down fleet never makes `status` `degraded`.
- **Child supervision:**
  - Backoff starts at 2 s, doubles while the child exits within 30 s of starting, is capped at 60 s, and resets after 5 minutes up. Never give up.
  - Stop sends SIGTERM, waits 5 s, then SIGKILL.
  - The child runs in its own session with `PR_SET_PDEATHSIG = SIGTERM` (Linux).
- **The fleet must not slow or stop the sensor.** It is never imported or served in the sensor's process; a fleet failure never raises into `run()`.
- **Restart:**
  - `POST /api/restart` answers 409 when `INVOCATION_ID` is not in the environment, while a replay is active, and while a recording is in progress.
  - Otherwise `run()` returns `RESTART_EXIT_CODE = 75` and the CLI exits with it.
- **Out of scope:** no HCRO hardware runs. Hardware checks use nano-super (`ocollaco@192.168.97.153`).

## Review Focus

1. **An upgraded HCRO fleet state dir that already holds the master's hostname as `mdns` or `manual`** must become `self`, keep its slot and colour, and never be listed twice. Tested in Task 2.
2. **Another process already listening on the fleet port** must leave the sensor running, with health `restarting` and `detail` set to the child's last output line. Tested in Task 3 (fake child that prints and exits 1) and Task 5 (real port taken).
3. **A SIGKILLed or crashed sensor** must not leave an orphan fleet still holding port 80, which would block the next start. Tested in Task 3 (`PR_SET_PDEATHSIG` set) and Task 5 (kill the parent, the port frees).
4. **The browser link to the master's own sensor** must use the host the browser used and the sensor's port, never `127.0.0.1`. Tested in Task 2.
5. **Pressing "Restart now" while recording, replaying or running outside systemd** must refuse with the reason and never exit. Tested in Task 4.

---

### Task 1: Settings and the port rule

**Files:**
- Modify: `src/rfobserver/config.py` (next to `WEB_PORT`, around line 184)
- Create: `src/rfobserver/pipeline/fleet_child.py` (the port rule only, in this task)
- Test: `tests/unit/test_fleet_child.py`

**Interfaces:**
- Produces:
  - `AppSettings.FLEET_ENABLED: bool = False`, `FLEET_PORT: int = Field(default=80, ge=1, le=65535)`, `FLEET_STATE_DIR: str = "fleet"` and `FLEET_MDNS: bool = True`.
  - `fleet_ports(web_port: int, fleet_port: int) -> tuple[int, str | None]` in `pipeline/fleet_child.py`. It returns `(web_port_to_use, refusal_reason)`.

- [ ] **Step 1: Write the failing tests**

```python
from rfobserver.pipeline.fleet_child import fleet_ports
from rfobserver.config import AppSettings

def test_fleet_settings_default_off():
    s = AppSettings(_env_file=None)
    assert (s.FLEET_ENABLED, s.FLEET_PORT, s.FLEET_STATE_DIR, s.FLEET_MDNS) == (False, 80, "fleet", True)

def test_sensor_moves_to_8080_when_both_on_80():
    assert fleet_ports(80, 80) == (8080, None)

def test_ports_already_apart_are_kept():
    assert fleet_ports(8080, 80) == (8080, None)
    assert fleet_ports(9000, 80) == (9000, None)

def test_fleet_on_8080_with_sensor_on_8080_is_refused():
    web, reason = fleet_ports(8080, 8080)
    assert web == 8080 and reason and "8080" in reason

def test_headless_sensor_keeps_port_zero():
    assert fleet_ports(0, 80) == (0, None)
```

- [ ] **Step 2: Run them.** `PYTHONPATH= .venv/bin/pytest tests/unit/test_fleet_child.py -q`. Expected: they fail with an ImportError, or because the attribute is missing.
- [ ] **Step 3: Implement the four settings and `fleet_ports`.** Put a comment above the settings explaining the master role and the port rule, in the style of the neighbouring `WEB_PORT` comment. `fleet_ports(80, 80)` must return `(8080, None)`, and `fleet_ports(p, p)` for any other port must return `(p, reason)`.
- [ ] **Step 4: Run the tests.** Expected: they pass.
- [ ] **Step 5: Commit** `config.py`, `pipeline/fleet_child.py` and the test: "config: fleet master settings and the port rule".

### Task 2: The `self` registry entry and fleet CLI flags

**Files:**
- Modify: `src/rfobserver/fleet/registry.py`:
  - the `Sensor.source` comment;
  - `add` and `seen_on_mdns`;
  - `remove`;
  - new `set_self`.
- Modify: `src/rfobserver/fleet/app.py`:
  - `create_fleet_app` gains a `self_sensor` parameter;
  - the sensor list and `sensorUrl` (around lines 150 and 178) use a browser link for `self`;
  - `DELETE /fleet/api/sensors/{id}` answers 409 for `self`.
- Modify: `src/rfobserver/cli.py`: `fleet` gains `--self ADDR:PORT` and `--self-id ID`.
- Test: `tests/unit/test_fleet.py` (extend it).

**Interfaces:**
- Produces:
  - `Registry.set_self(sensor_id: str, address: str, port: int) -> Sensor` pins the entry. An existing entry with that id keeps its slot and becomes `source="self"` with that address and port. Any other `self` entry is demoted to `manual`.
  - `Registry.clear_self() -> None` demotes every `self` entry to `manual`, keeping slots.
  - `create_fleet_app(state_dir, *, mdns=True, self_sensor: tuple[str, str, int] | None = None, transport=None, live_connect=None)`. `self_sensor` is `(id, address, port)`. At startup the app calls `set_self(...)` when it is given, and `clear_self()` otherwise.
  - CLI: `rfobserver fleet --self 127.0.0.1:8080 --self-id hcro-jet-001`. Both flags are needed together; the CLI exits with code 2 when only one is given.
- Ruling: the spec's `--self PORT`, with the hostname read from `/api/identity`, becomes `--self ADDR:PORT --self-id ID`. The parent already knows both, so the fleet starts without a network call, and `WEB_HOST` decides the address (spec "The master's own sensor").

- [ ] **Step 1: Write the failing tests** (in `tests/unit/test_fleet.py`, using the file's existing registry and app fixtures):
  - `test_set_self_pins_and_keeps_slot`: an `mdns` entry `jet1` in slot 0 and `jet2` in slot 1. After `set_self("jet1", "127.0.0.1", 8080)`: `source == "self"`, `slot == 0`, `port == 8080`, and `len(all()) == 2`.
  - `test_mdns_never_overwrites_self`: after `set_self`, `seen_on_mdns("jet1", ["10.1.42.31"], 8080)` leaves the address at `127.0.0.1`, and there is still one `jet1`.
  - `test_clear_self_demotes_to_manual`: `clear_self()` makes it `manual`, with the same slot, and it is removable.
  - `test_self_cannot_be_removed_via_api`: `DELETE /fleet/api/sensors/jet1` answers 409 while it is `self`.
  - `test_self_link_uses_browser_host`: an app with `self_sensor=("jet1", "127.0.0.1", 8080)` and a request with `Host: 10.1.42.31`. The sensor list's `base_url` for `jet1` is `http://10.1.42.31:8080`; for other sensors it is unchanged. The proxy still uses `127.0.0.1:8080`, which you can check with the fake transport's request log.
  - `test_cli_self_flags_must_pair`: `rfobserver fleet --self 127.0.0.1:8080` without `--self-id` exits with code 2. Call `cli.main` with patched argv and catch `SystemExit`.
- [ ] **Step 2: Run them.** Expected: they fail.
- [ ] **Step 3: Implement.**
  - The browser link is built in the app, never in `Sensor.base_url`. Add `_browser_url(sensor, request) -> str`: for `source == "self"`, use the request's `Host` header without its port, plus the sensor's port. For everything else, use `sensor.base_url`.
  - `remove` returns `False` for `self`; the route turns that into 409 with "This is the master's own sensor".
- [ ] **Step 4: Run the tests, then the whole `tests/unit/test_fleet*.py`.** Expected: they pass.
- [ ] **Step 5: Commit** the registry, app, CLI and test: "fleet: the master's own sensor is a pinned self entry".

### Task 3: The child supervisor

**Files:**
- Modify: `src/rfobserver/pipeline/fleet_child.py`
- Test: `tests/unit/test_fleet_child.py`

**Interfaces:**
- Consumes: `fleet_ports` (Task 1).
- Produces:
  - `class FleetChild` with `__init__(self, argv: list[str], *, clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], Awaitable[None]] = asyncio.sleep)`.
  - `async run(self) -> None`, which loops until cancelled.
  - `async stop(self, timeout_sec: float = 5.0) -> None`.
  - `status(self) -> dict[str, Any]`, with the health keys from the Global Constraints except `enabled` and `port`, which the caller adds.
  - `refused(reason: str) -> dict[str, Any]`, a staticmethod returning that shape with `state="refused"` and `detail=reason`.
  - `fleet_argv(settings, web_port: int) -> list[str]`, which builds `[sys.executable, "-m", "rfobserver", "fleet", "--host", settings.WEB_HOST, "--port", str(settings.FLEET_PORT), "--state-dir", settings.FLEET_STATE_DIR, "--self", f"{addr}:{web_port}", "--self-id", settings.HOSTNAME]`, plus `"--no-mdns"` when `not settings.FLEET_MDNS`. Here `addr` is `settings.WEB_HOST`, or `127.0.0.1` when that is `0.0.0.0` or `::`. The `--self` pair is left out when `web_port == 0`.
- Check that `python -m rfobserver` works (there is a `__main__`). If it does not, add `src/rfobserver/__main__.py` that calls `cli.main()`.

- [ ] **Step 1: Write the failing tests.** Use a real child that is a tiny Python script, `sys.executable -c "..."`. Inject `clock` and `sleep` for the backoff, so no test waits in real time.
  - `test_child_output_is_logged`: a child that prints `hello` and sleeps. After it starts, `caplog` has `hello` under the `rfobserver.fleet_child` logger, and `status()["state"] == "running"` with an int `pid`.
  - `test_exit_restarts_with_backoff`: a child that exits with code 3 at once, three times. The recorded sleeps are `[2, 4, 8]`, `restarts_total == 3` and `last_exit_code == 3`.
  - `test_backoff_caps_at_60_and_resets_after_5_min_up`: the sleeps cap at 60. After a run longer than 300 s on the fake clock, the next sleep is 2.
  - `test_failed_start_reports_last_line`: a child that prints `address already in use` and exits 1. Its status is `restarting` with `detail == "address already in use"`.
  - `test_stop_terminates_then_kills`: a child that ignores SIGTERM. `stop(timeout_sec=0.5)` returns, the process is gone, and the state is `stopped`.
  - `test_child_gets_pdeathsig`: on Linux, the child reads `/proc/self/status`, or calls `prctl(PR_GET_PDEATHSIG)` through ctypes, and prints the result. The logged value is 15.
  - `test_fleet_argv`: covers the wildcard and specific `WEB_HOST` cases, `--no-mdns`, and the headless case with no `--self`.
- [ ] **Step 2: Run them.** Expected: they fail.
- [ ] **Step 3: Implement.**
  - Spawn with `asyncio.create_subprocess_exec(..., stdout=PIPE, stderr=STDOUT, start_new_session=True, preexec_fn=_set_pdeathsig)`.
  - `_set_pdeathsig` calls `prctl(1, signal.SIGTERM)` through `ctypes.CDLL("libc.so.6", use_errno=True)`, and does nothing when that library is not available.
  - Keep the last non-empty output line for `detail`.
  - `since_utc` is the ISO time the current state began.
- [ ] **Step 4: Run the tests.** Expected: they pass, with no stray warnings.
- [ ] **Step 5: Commit**: "pipeline: supervise the fleet UI as a child process".

### Task 4: Wiring, health, nav link and restart

**Files:**
- Modify: `src/rfobserver/pipeline/app.py`:
  - `run()` applies the port rule before the web server starts, and persists a moved `WEB_PORT` with `web/routes/config.py::_persist_settings`;
  - it starts `FleetChild.run()` as a worker once the web task exists, and stops it first in cleanup;
  - `RESTART_EXIT_CODE = 75`;
  - `run()` returns `int`.
- Modify: `src/rfobserver/cli.py` `_run_pipeline` to `sys.exit(asyncio.run(run(settings)) or 0)`.
- Modify: `src/rfobserver/web/app.py` health adds `body["fleet"]` from `app.state.fleet_status`, a zero-argument callable or None.
- Modify: `src/rfobserver/web/routes/api.py` adds `POST /api/restart`.
- Modify: `src/rfobserver/web/templates/base.html` (nav) and the template context. A `fleet_port` global is set when the fleet is on, and the nav link is built in JS from `location.hostname`, so it follows the browser's host.
- Test: `tests/unit/test_fleet_master_wiring.py`

**Interfaces:**
- Consumes:
  - `fleet_ports`, `FleetChild`, `FleetChild.refused` and `fleet_argv` (Tasks 1 and 3);
  - `_persist_settings(settings)`.
- Produces:
  - `app.state.fleet_status: Callable[[], dict[str, Any]] | None`;
  - `app.state.request_restart: Callable[[], None]`, which sets a flag read by `run()` and then sets `stop`;
  - `POST /api/restart`, which on success answers 202 with `{"restarting": true, "fleet_url": str | null, "sensor_url": str}`. Both URLs are built from the request host: `fleet_url` uses `FLEET_PORT` and is null when the fleet is off, and `sensor_url` uses the `WEB_PORT` the restart will use.

- [ ] **Step 1: Write the failing tests.** Use the web app with a stub supervisor, as other `tests/unit/test_web_routes.py` tests do.
  - Health:
    - `test_health_fleet_off`: `fleet == {"enabled": False, ...}` with the other keys null.
    - `test_health_fleet_running`: `fleet_status` is stubbed to return `{"state": "running", ...}`. The body has `enabled: True` and the port, and `status` is not `degraded` because of it.
  - Restart:
    - `test_restart_refused_outside_systemd`: with no `INVOCATION_ID`, the answer is 409 and the detail names systemd.
    - `test_restart_refused_while_recording` and `test_restart_refused_while_replaying`: each answers 409 with the reason.
    - `test_restart_ok`: with `INVOCATION_ID` set, the answer is 202, `request_restart` was called, and the URLs use the request host and the right ports.
  - Port rule and nav:
    - `test_run_moves_sensor_port_and_persists`: a unit test of the helper that `run()` calls. Factor it as `_apply_fleet_ports(settings) -> str | None` in `pipeline/app.py`. With both ports at 80 it sets `WEB_PORT=8080` and writes it to `.env` (`monkeypatch.chdir(tmp_path)`).
    - `test_nav_has_fleet_link_only_on_master`: the Dashboard HTML contains `data-fleet-port="80"` when the fleet is enabled, and not when it is off.
- [ ] **Step 2: Run them.** Expected: they fail.
- [ ] **Step 3: Implement.**
  - With `FLEET_ENABLED` and a refusal, health gets `FleetChild.refused(reason)` and no child starts.
  - The fleet worker is wrapped so that an exception from it is logged and never ends the `asyncio.wait` loop in `run()`.
  - Cleanup stops the child before `_stop_workers`.
  - The restart flag makes `run()` return `RESTART_EXIT_CODE` after the normal cleanup.
  - The nav link is `<a class="nav-link" id="nav-fleet" data-fleet-port="{{ fleet_port }}">Fleet</a>`, with a three-line script that sets its `href` to `location.protocol + "//" + location.hostname + (port == 80 ? "" : ":" + port) + "/"`.
- [ ] **Step 4: Run the tests and the full unit suite.** Expected: they pass.
- [ ] **Step 5: Commit**: "pipeline: run the fleet as a child on the master; health, nav link and restart".

### Task 5: Config page group and the end-to-end test

**Files:**
- Modify: `src/rfobserver/web/routes/config.py`:
  - `field_map` gains `fleet_enabled` (`_to_bool`), `fleet_port` (`int`) and `fleet_mdns` (`_to_bool`);
  - none of them are in `pipeline_fields`;
  - the response gains `"restart_needed": true` when any `FLEET_*` changed.
- Modify: `src/rfobserver/web/templates/config.html`: a "Fleet" group (Apple style, matching the ZMS group) with:
  - an "Enabled" toggle and a "Fleet port" input;
  - a read-only state line from `/api/health` `fleet`;
  - a "Restart to apply" note with a "Restart now" button that appears after an apply returns `restart_needed`.

  The button calls `POST /api/restart`. On 202 the page polls `fleet_url` (or `sensor_url`) every second for up to 60 s and navigates there when it answers. On 409 it shows the detail.
- Modify: `deploy/rfobserver.env.example` and `README.md`: the four settings, the port rule, and how to make a master.
- Test: `tests/integration/test_fleet_master.py`; `tests/unit/test_web_routes.py` for the apply fields.

- [ ] **Step 1: Write the failing tests.**
  - Unit: `test_apply_fleet_settings_needs_restart_and_no_reconfigure`. The response has `restart_needed: true`, `processor.reconfigure` is not called, and `.env` holds `RFOBS_FLEET_ENABLED=true`.
  - Integration: start the real pipeline as a subprocess, `[sys.executable, "-m", "rfobserver", "run"]`, with `RFOBS_MOCK_RECEIVER=true`, `RFOBS_FLEET_ENABLED=true`, `RFOBS_FLEET_PORT=<free port A>`, `RFOBS_WEB_PORT=<free port B>`, `RFOBS_MDNS_ENABLED=false`, `RFOBS_FLEET_MDNS=false` and a tmp cwd. Then check:
    1. `GET :A/fleet/api/sensors` lists one sensor with `source == "self"` and the mock's hostname, and `GET :B/api/health` has `fleet.state == "running"`;
    2. after a SIGKILL to the child's pid from health, health returns to `running` with `restarts_total >= 1` within 15 s;
    3. after a SIGTERM to the sensor, both ports are free within 15 s;
    4. a second run with port A already held by a plain socket: the sensor answers on B, and health shows the fleet as `restarting` with "address already in use" (or the platform's equivalent) in `detail`;
    5. a third run, where the sensor process is SIGKILLed: port A frees within 5 s (pdeathsig).
- [ ] **Step 2: Run them.** Expected: they fail.
- [ ] **Step 3: Implement** the route fields, the page group and the docs.
- [ ] **Step 4: Run every check in the Global Constraints.** Expected: all pass.
- [ ] **Step 5: Commit**: "config: fleet master switch on the Config page; restart to apply; docs".

### Task 6: Hardware check on nano-super (controller)

**Files:**
- Create: `docs/debugging/2026-12-16_fleet-master-nano-super.md`

- [ ] **Step 1: Set up the run.** Run the branch on nano-super from a worktree:
  - B200mini, 26 Msps;
  - `RFOBS_FLEET_ENABLED=true`, `RFOBS_WEB_PORT=80` and `RFOBS_FLEET_PORT=80`, started with `sudo setcap`-free privileges: use `sudo -E` only if needed for port 80, or test on 8080/8081 and say so;
  - mDNS on.
- [ ] **Step 2: Check the ports.** The sensor moves to 8080 and saves it; the fleet answers on 80 and lists nano-super as `self`.
- [ ] **Step 3: Check that the fleet doesn't load the sensor.** Watch overflow events and RECV STALLs for 10 minutes with a browser on the fleet's Live page, against 10 minutes without it.
- [ ] **Step 4: Check the restart.** Under systemd-run (`systemd-run --user` or a transient unit), "Restart now" from the Config page comes back and the browser lands on the fleet.
- [ ] **Step 5: Write the results doc and commit it**: "docs: fleet master on nano-super". Stop the run by port (`fuser -k`).

### After merge (not in this plan's branch)

- **HCRO rollout:** make hcro-jet-001 the master and copy the hand-started fleet's state dir. This is the user's call.
- **`tools/daily_check.py`:** the `--fleet` default and examples move to port 80, and the master's `--sensor` moves to `:8080`. This goes on `fix/daily-check-tone-start`, not main.
