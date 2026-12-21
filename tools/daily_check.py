"""Daily status check: transmit the tone steps and two SSM epochs from an
ssm-tx radio, hold the sensors in high sensitivity while it does, then read
back what each sensor detected and score it.

1. Stage the run on the TX host: the tone sequence (its steps shifted by
   --tone-offset-db), its waveforms, and an ssm-tx config per SSM gain (one
   epoch, DEBUG so every hop is logged with its time).
2. Schedule on every sensor, through the fleet (--fleet, as at HCRO) or on each
   sensor directly (--sensor): a high-sensitivity-only run from --hs-pre before
   the tones for --hs-seconds, and (unless --capture-ms 0) a short IQ capture
   of the tones.
3. Transmit: the tone sequence starts at T0 with ssm-tx --utc-start; then one
   SSM epoch at each --ssm-gains level, back to back.
4. Check each sensor after the run ends:
   - tones: the Tone rows at each tone frequency, matched to the steps by time;
     levels against the planned step sizes;
   - SSM: the SSM rows during each epoch, matched to the hops ssm-tx logged
     (frequency and time); hops decoded per epoch and their level;
   - the run: its schedule status and the receiver overflows in its summary.

Needs only the Python standard library. ssm-tx runs over ssh on --tx-host
(key login), or locally without it.

A sensor the preflight finds a problem with (offline, an older RFObserver, a
high-sensitivity run already on, tuned away from the tones) is skipped: it is
not scheduled or scored, and the check fails, but the others are still scored.
It refuses to run only if no sensor can run it, or with --strict.

ssm-tx runs standalone (--no-zms), unless --grant-id names an OpenZMS grant the
caller holds: then it stays under the grant's power limit and stops if the grant
is revoked. --sim runs ssm-tx without the radio and schedules and checks no
sensors. The last line printed is DAILY_CHECK_RESULT and a JSON summary: each
sensor's score (with its tone and SSM levels), the sensors skipped and why, the
preflight (each sensor's
version, tuning, clock offset and problems; in sim too), and what was sent: each
tone step's and SSM epoch's TX gain and the EIRP ssm-tx takes it for.

usage (the lab: fleet and sensor on .177, ssm-tx on nano-super):
  python3 tools/daily_check.py --fleet http://192.168.97.177:8888 \\
      --tx-host ocollaco@192.168.97.153 --ssm-tx '~/GitHub/ssm-tx/.venv/bin/ssm-tx' \\
      --sequence tone_steps_sequence.json --tone-offset-db -14 --ssm-gains 45 30

  --sensor http://192.168.97.177 in place of --fleet talks to the sensor itself.

usage (on an SSM, under a grant ssm-daily-check holds):
  python3 daily_check.py --fleet http://<fleet> --ssm-tx /opt/ssm-tx/venv/bin/ssm-tx \\
      --sequence tone_steps_sequence.json --grant-id <grant id>
"""

from __future__ import annotations

import argparse
import json
import math
import re
import shlex
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# ssm-tx: EIRP (dBm) = TX gain (dB) - 81.8 (8 dBm at the 89.8 dB maximum).
EIRP_AT_ZERO_GAIN = -81.8
MAX_GAIN_DB = 89.8
# The SSM hop plan (ssm_config.yaml: 83 channels 300 kHz apart, 902.6 to
# 927.2 MHz at 915 MHz). Set for --center-freq in main.
SSM_CHANNELS = 83
SSM_SPACING_HZ = 300e3
SSM_BAND = (902.6e6, 927.2e6)
# The 900 MHz ISM band, where ssm-tx's own hop plan and auto-grants apply.
ISM_900 = (902e6, 928e6)
HOP_FREQ_TOL_HZ = 150e3
HOP_TIME_TOL_S = 1.5
# The tone waveform (tone_100kHz_-150kHz) is two tones, 150 kHz below and
# 100 kHz above the centre; set for --center-freq in main.
TONE_OFFSETS_HZ = (-150e3, 100e3)
TONE_FREQS = (914.85e6, 915.10e6)
# Starts the last line printed, the JSON summary a caller reads.
RESULT_PREFIX = "DAILY_CHECK_RESULT "


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


def iso(t: float) -> str:
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse_iso(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


# ---------------------------------------------------------------- sensors


def http(method: str, url: str, body: Any = None, timeout: float = 10.0) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"null")
        except ValueError:
            return e.code, None


def get(url: str, **params: Any) -> Any:
    q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    code, body = http("GET", url + ("?" + q if q else ""), timeout=30.0)
    if code != 200:
        raise RuntimeError(f"GET {url} -> {code}: {body}")
    return body


def tuning_problems(ident: dict[str, Any]) -> list[str]:
    """Why a sensor (its identity: tuning, active) cannot run the check."""
    center, rate = float(ident["center_freq_hz"]), float(ident["sample_rate_hz"])
    lo, hi = center - rate / 2, center + rate / 2
    problems = []
    if not ident.get("active"):
        problems.append("sensor is not active")
    missing = [f / 1e6 for f in TONE_FREQS if not lo < f < hi]
    if missing:
        problems.append(f"tones {missing} MHz outside {lo / 1e6:.2f}-{hi / 1e6:.2f}")
    if not (lo < SSM_BAND[0] and SSM_BAND[1] < hi):
        problems.append(
            f"SSM band {SSM_BAND[0] / 1e6:.2f}-{SSM_BAND[1] / 1e6:.2f} MHz not inside "
            f"{lo / 1e6:.2f}-{hi / 1e6:.2f} (hops unseen)"
        )
    return problems


# A sensor without high-sensitivity-only schedules would record the whole HS
# window as IQ. Probe with a body only such a sensor refuses for `capture`
# (an older one refuses it as past, so nothing is ever stored).
def _probe_body() -> dict[str, Any]:
    return {"start_ms": int((time.time() - 3600) * 1000), "duration_ms": 1000, "capture": "x"}


NO_HS_ONLY = "no high-sensitivity-only schedules (needs RFObserver after 0.16.0b0)"


class Direct:
    """Sensors reached one by one at their own URLs."""

    kind = "sensor"

    def __init__(self, urls: list[str]) -> None:
        self.urls = {}
        for u in urls:
            u = u.rstrip("/")
            self.urls[str(get(u + "/api/identity")["id"])] = u

    def preflight(self) -> list[dict[str, Any]]:
        out = []
        for sid, url in self.urls.items():
            ident = get(url + "/api/identity")
            problems = tuning_problems(ident)
            run = get(url + "/api/high-sensitivity").get("run")
            if run:
                problems.append(f"a high-sensitivity run is on: {run.get('id')}")
            code, body = http("POST", url + "/api/schedules", _probe_body())
            if not (code == 400 and "capture" in str(body)):
                problems.append(NO_HS_ONLY)
            t0 = time.time()
            now_ms = get(url + "/api/schedules")["now_ms"]
            t1 = time.time()
            out.append(_sensor_info(sid, ident, problems, now_ms / 1000 - (t0 + t1) / 2))
        return out

    def schedule(self, ids: list[str], body: dict[str, Any]) -> None:
        for sid in ids:
            code, resp = http("POST", self.urls[sid] + "/api/schedules", body)
            if code not in (200, 201):
                raise RuntimeError(f"{sid}: schedule {body['id']} refused ({code}): {resp}")
            for w in resp.get("warnings") or []:
                log(f"  {sid}: {w}")

    def last_run(self, sid: str, sched_id: str) -> dict[str, Any]:
        runs = get(f"{self.urls[sid]}/api/schedules/{sched_id}").get("runs") or []
        return runs[0] if runs else {}

    def hs_summary(self, sid: str, run_id: str) -> dict[str, Any]:
        url = f"{self.urls[sid]}/api/high-sensitivity/{urllib.parse.quote(run_id)}"
        return get(url).get("summary") or {}

    def detections(self, sid: str, **params: Any) -> list[dict[str, Any]]:
        return get(f"{self.urls[sid]}/api/detections.json", **params)["detections"]


class Fleet:
    """Sensors reached through a fleet (POST /fleet/api/schedules and the
    fleet's read-only pass-through to each sensor), as at HCRO."""

    kind = "fleet"

    def __init__(self, url: str, only: list[str] | None) -> None:
        self.url = url.rstrip("/")
        listed = {s["id"]: s for s in get(self.url + "/fleet/api/sensors")["sensors"]}
        unknown = [i for i in only or [] if i not in listed]
        if unknown:
            raise SystemExit(f"the fleet has no sensors {unknown}; it has {sorted(listed)}")
        self.sensors = {
            i: s for i, s in listed.items() if (i in only if only else s.get("enabled", True))
        }

    def preflight(self) -> list[dict[str, Any]]:
        ids = list(self.sensors)
        code, resp = http(
            "POST", self.url + "/fleet/api/schedules", {**_probe_body(), "sensors": ids}
        )
        probe = (resp or {}).get("results") or {}
        out = []
        for sid, s in self.sensors.items():
            if not s.get("online"):
                out.append(_sensor_info(sid, {}, [f"offline in the fleet: {s.get('error')}"], None))
                continue
            ident = {**s["tuning"], "active": s.get("active"), "version": s.get("version")}
            problems = tuning_problems(ident)
            hs = self._proxy(sid, "health").get("high_sensitivity") or {}
            if hs.get("active"):
                problems.append(f"a high-sensitivity run is on: {(hs.get('run') or {}).get('id')}")
            r = probe.get(sid) or {}
            if not (r.get("status") == 400 and "capture" in str(r.get("detail"))):
                problems.append(NO_HS_ONLY)
            out.append(_sensor_info(sid, ident, problems, None))
        return out

    def clock_offset(self) -> float:
        t0 = time.time()
        now_ms = get(self.url + "/fleet/api/schedules")["now_ms"]
        t1 = time.time()
        return now_ms / 1000 - (t0 + t1) / 2

    def schedule(self, ids: list[str], body: dict[str, Any]) -> None:
        code, resp = http("POST", self.url + "/fleet/api/schedules", {**body, "sensors": ids})
        results = (resp or {}).get("results") or {}
        bad = {i: r.get("detail") for i, r in results.items() if not r.get("ok")}
        if code not in (200, 201) or bad:
            raise RuntimeError(f"fleet: schedule {body['id']} refused ({code}): {bad or resp}")
        for w in resp.get("warnings") or []:
            log(f"  {w}")

    def last_run(self, sid: str, sched_id: str) -> dict[str, Any]:
        for e in get(self.url + "/fleet/api/schedules")["schedules"]:
            if e["id"] == sched_id:
                return ((e.get("sensors") or {}).get(sid) or {}).get("last_run") or {}
        return {}

    def hs_summary(self, sid: str, run_id: str) -> dict[str, Any]:
        data = get(f"{self.url}/fleet/api/high-sensitivity/{urllib.parse.quote(run_id)}")
        return (data["sensors"].get(sid) or {}).get("summary") or {}

    def detections(self, sid: str, **params: Any) -> list[dict[str, Any]]:
        return self._proxy(sid, "detections.json", **params)["detections"]

    def _proxy(self, sid: str, path: str, **params: Any) -> Any:
        return get(f"{self.url}/fleet/s/{urllib.parse.quote(sid)}/api/{path}", **params)


def _sensor_info(
    sid: str, ident: dict[str, Any], problems: list[str], clock: float | None
) -> dict[str, Any]:
    return {
        "id": sid,
        "version": ident.get("version"),
        "center_hz": ident.get("center_freq_hz"),
        "rate_hz": ident.get("sample_rate_hz"),
        "gain_db": ident.get("gain_db"),
        "clock_offset_s": None if clock is None else round(clock, 4),
        "problems": problems,
    }


# ---------------------------------------------------------------- TX host


class Tx:
    """Runs commands on the TX host (ssh) or here."""

    def __init__(
        self, host: str | None, ssm_tx: str, workdir: str, flags: str = "--no-zms"
    ) -> None:
        self.host = host
        self.ssm_tx = ssm_tx
        self.dir = workdir
        self.flags = flags  # ssm-tx's OpenZMS and sim flags, on every run

    def run(
        self, cmd: str, timeout: float, stdin: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        argv = ["ssh", "-o", "BatchMode=yes", self.host, cmd] if self.host else ["bash", "-c", cmd]
        return subprocess.run(argv, input=stdin, capture_output=True, timeout=timeout)

    def check(self, cmd: str, timeout: float = 60.0, stdin: bytes | None = None) -> str:
        r = self.run(cmd, timeout, stdin)
        if r.returncode != 0:
            raise RuntimeError(
                f"TX host: {cmd!r} failed ({r.returncode}): {r.stderr.decode()[-800:]}"
            )
        return r.stdout.decode()

    def put(self, data: bytes, name: str) -> None:
        self.check(f"cat > {shlex.quote(self.dir + '/' + name)}", stdin=data)

    def clock_offset(self) -> float:
        """TX host clock minus ours, from ping-pongs inside one session (so the
        ssh handshake is not counted); the one with the shortest round trip."""
        prog = "import sys, time\nfor _ in sys.stdin: print(time.time(), flush=True)\n"
        cmd = f"python3 -u -c {shlex.quote(prog)}"
        argv = ["ssh", "-o", "BatchMode=yes", self.host, cmd] if self.host else ["bash", "-c", cmd]
        proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert proc.stdin is not None and proc.stdout is not None
        best = (math.inf, 0.0)
        for _ in range(8):
            t0 = time.time()
            proc.stdin.write("\n")
            proc.stdin.flush()
            remote = float(proc.stdout.readline())
            t1 = time.time()
            best = min(best, (t1 - t0, remote - (t0 + t1) / 2))
        proc.stdin.close()
        proc.wait(timeout=10)
        return best[1]


def ssm_tx_flags(grant_id: str | None, sim: bool, zms_auto: bool = False) -> str:
    """Standalone (--no-zms), under a grant the caller holds and releases, or
    (zms_auto) ssm-tx's normal mode: each run requests its own grant and
    releases it at exit. --stop-on-revoke: exit if the grant is revoked,
    rather than request one."""
    if grant_id:
        flags = f"--grant-id {shlex.quote(grant_id)} --stop-on-revoke"
    elif zms_auto:
        flags = "--stop-on-revoke"
    else:
        flags = "--no-zms"
    return f"{flags} --sim" if sim else flags


def expand(path: str) -> str:
    """A remote path for the shell: ~ stays unquoted so it expands there."""
    if path.startswith("~/"):
        return "~/" + shlex.quote(path[2:])
    return shlex.quote(path)


def stage(
    tx: Tx, seq: dict[str, Any], waveforms: Path, gains: list[float], replan: bool = False
) -> None:
    """replan: hop over SSM_BAND rather than ssm-tx's own 900 MHz plan."""
    tx.check(f"mkdir -p {shlex.quote(tx.dir)}")
    files = sorted({s["file"] for s in seq["segments"] if "file" in s})
    for f in files:
        log(f"  copying {f} to the TX host")
        tx.put((waveforms / f).read_bytes(), f)
    tx.put(json.dumps(seq, indent=1).encode(), "tone_steps.json")
    py = str(Path(tx.ssm_tx).parent / "python")
    for g in gains:
        # One epoch, every hop logged (DEBUG) with its time, at this gain.
        script = (
            "import os, yaml, ssm_tx\n"
            "p = os.path.join(os.path.dirname(ssm_tx.__file__), 'ssm_config.yaml')\n"
            "c = yaml.safe_load(open(p))\n"
            f"c['rf']['tx_gain'] = {g!r}\n"
            "c['hopping']['epoch_limit'] = 1\n"
            "c['hopping']['continuous'] = True\n"
            + (
                f"c['rf']['freq_start'] = {SSM_BAND[0]!r}\nc['rf']['freq_stop'] = {SSM_BAND[1]!r}\n"
                if replan
                else ""
            )
            + "c['logging']['level'] = 'DEBUG'\n"
            "c['logging']['log_transmissions'] = True\n"
            f"c['logging']['log_file'] = 'epoch_g{g:g}.log'\n"
            f"yaml.safe_dump(c, open('epoch_g{g:g}.yaml', 'w'))\n"
        )
        tx.check(f"cd {shlex.quote(tx.dir)} && PYTHONPATH= {expand(py)} -", stdin=script.encode())


def ssm_log_times(text: str) -> list[tuple[float, str]]:
    """(UTC time, message) of each ssm-tx log line (asctime, run with TZ=UTC)."""
    out = []
    for line in text.splitlines():
        try:
            stamp, msg = line[:23], line.split(" - ", 2)[2]
            t = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=timezone.utc)
        except (ValueError, IndexError):
            continue
        out.append((t.timestamp(), msg))
    return out


def remote_limit(timeout: float) -> str:
    """Stop ssm-tx on the TX host (SIGTERM, exit 124) before the local ssh
    times out, so a run that stalls (an OpenZMS grant that keeps being denied
    and retried) does not outlive the check."""
    return f"timeout -s TERM {max(5, int(timeout) - 10)} "


def iso_s(t: float) -> str:
    """Whole-second UTC time as ssm-tx's --utc-start takes it."""
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def run_tones(
    tx: Tx, center: float, rate: float, t0: float, timeout: float, band: str | None = None
) -> dict[str, Any]:
    """band: "min,max,eirp" for the grant ssm-tx requests (--zms-auto). The tones
    have no fixed power, so without it the grant comes at 0 dBm and caps the
    steps above that."""
    start = iso_s(t0)
    grant = f"--band {shlex.quote(band)} " if band else ""
    cmd = (
        f"cd {shlex.quote(tx.dir)} && TZ=UTC PYTHONPATH= {remote_limit(timeout)}"
        f"{expand(tx.ssm_tx)} {tx.flags} {grant}"
        f"--iq-sequence tone_steps.json --center-freq {center:g} --sample-rate {rate:g} "
        f"--utc-start {start} > tones.log 2>&1; echo rc=$?; cat tones.log"
    )
    out = tx.run(cmd, timeout).stdout.decode(errors="replace")
    lines = ssm_log_times(out)
    # "Starting <file> (0.1s, 81.8 dB)" or "Starting blank 0.05s", not the
    # "Starting ZMS subscription..." of a run under a grant.
    segs = [t for t, m in lines if re.match(r"Starting (blank \d|\S+ \()", m)]
    done = [m for _, m in lines if m.startswith("Sequence complete")]
    rc = out.split("rc=", 1)[1].split()[0] if "rc=" in out else "?"
    return {
        "rc": rc,
        "first_segment_log": segs[0] if segs else None,
        "complete": done[:1],
        "tail": out[-600:],
    }


def run_epoch(
    tx: Tx, gain: float, timeout: float, band: str | None = None, start: float | None = None
) -> dict[str, Any]:
    """band: "min,max" for the grant ssm-tx requests (--zms-auto away from 900 MHz,
    where its own auto-grants do not apply); asked for at this epoch's EIRP.
    start: the first hop's UTC time (--utc-start; ssm-tx with timed hopping,
    PR #32). ssm-tx inits and gets its grant, then holds until then; if it is
    ready only after that, it sends nothing and exits 1."""
    power = gain + EIRP_AT_ZERO_GAIN
    grant = f"--band {shlex.quote(f'{band},{power:g}')} " if band else ""
    timed = f"--utc-start {iso_s(start)} " if start else ""
    cmd = (
        f"cd {shlex.quote(tx.dir)} && TZ=UTC PYTHONPATH= {remote_limit(timeout)}"
        f"{expand(tx.ssm_tx)} {tx.flags} {grant}"
        f"{timed}--config epoch_g{gain:g}.yaml --power {power:g} > epoch_g{gain:g}.out 2>&1; "
        f"echo rc=$?; cat epoch_g{gain:g}.log"
    )
    out = tx.run(cmd, timeout).stdout.decode(errors="replace")
    rc = out.split("rc=", 1)[1].split()[0] if "rc=" in out else "?"
    hops = []
    began = end = ready = None
    late = None
    for t, m in ssm_log_times(out):
        if m.startswith("Ready; waiting"):
            ready = t
        elif "already passed" in m:
            late = m
        elif m.startswith("Starting transmission"):
            began = t
        elif m.startswith("Epoch 1 completed"):
            end = t
        elif m.startswith("CH ") and "MHz" in m:
            # "CH 12 |  906.20 MHz | TX:  27.1ms | ..." logged as send() returns,
            # TX ms after the pulse was handed to the radio.
            parts = m.split("|")
            mhz = float(parts[1].split()[0])
            sent = float(parts[2].split()[1].rstrip("ms")) / 1000
            hops.append({"t_log": t, "t_air": t - sent, "freq_hz": mhz * 1e6})
    return {
        "gain_db": gain,
        "power_dbm": power,
        "rc": rc,
        "start": began,
        "end": end,
        "hops": hops,
        "planned_start": start,
        # ssm-tx logs "Ready; waiting" only when it honours --utc-start in
        # hopping mode (0.4.7 ignores the flag there and starts at once).
        "held": ready is not None,
        "late": late,
    }


# ---------------------------------------------------------------- checks


def tone_steps(seq: dict[str, Any], t0: float) -> list[dict[str, Any]]:
    """Each waveform segment's (start, end, power) from the sequence's start."""
    steps, t = [], t0
    for _ in range(int(seq.get("repeat", 1))):
        for s in seq["segments"]:
            dur = float(s.get("dur", s.get("blank", 0.0)))
            if "file" in s:
                steps.append({"start": t, "end": t + dur, "power_dbm": s.get("power_dbm")})
            t += dur
    return steps


def check_tones(
    rows: list[dict[str, Any]], steps: list[dict[str, Any]], min_steps: int, tol_db: float
) -> dict[str, Any]:
    out: dict[str, Any] = {"freqs": {}, "ok": True}
    for f in TONE_FREQS:
        per = [None] * len(steps)
        extra = 0
        for r in rows:
            a = json.loads(r["attribution"])["frames"][0]
            if abs(float(a["tone_hz"]) - f) > 1e3:
                continue
            ts = parse_iso(r["start_time"])
            te = ts + float(a["duration_ms"]) / 1000
            best, best_ov = None, 0.0
            for i, s in enumerate(steps):
                ov = min(te, s["end"]) - max(ts, s["start"])
                if ov > best_ov:
                    best, best_ov = i, ov
            if best is None or best_ov < 0.5 * min(
                te - ts, steps[best]["end"] - steps[best]["start"]
            ):
                extra += 1
                continue
            row = {
                "level_db": a["level_db"],
                "snr_db": a["snr_db"],
                "duration_ms": a["duration_ms"],
                "offset_ms": round((ts - steps[best]["start"]) * 1000, 1),
            }
            if per[best] is None or row["snr_db"] > per[best]["snr_db"]:
                per[best] = row
        found = [i for i, p in enumerate(per) if p is not None]
        linearity = []
        for i, j in zip(found, found[1:], strict=False):
            planned = steps[i]["power_dbm"] - steps[j]["power_dbm"]
            measured = per[i]["level_db"] - per[j]["level_db"]
            linearity.append(
                {
                    "steps": [i + 1, j + 1],
                    "planned_db": round(planned, 1),
                    "measured_db": round(measured, 1),
                    "error_db": round(measured - planned, 1),
                    "ok": abs(measured - planned) <= tol_db,
                }
            )
        ok = len(found) >= min_steps
        out["ok"] &= ok
        out["freqs"][f"{f / 1e6:.2f}"] = {
            "steps_found": len(found),
            "steps": len(steps),
            "ok": ok,
            "unmatched_rows": extra,
            "per_step": per,
            "linearity": linearity,
        }
    return out


def check_ssm(
    rows: list[dict[str, Any]], epochs: list[dict[str, Any]], min_hops: int
) -> dict[str, Any]:
    """Score each epoch; the sensor passes when any epoch decodes min_hops."""
    used: set[int] = set()
    out: dict[str, Any] = {"epochs": [], "ok": False}
    for ep in epochs:
        hit, offsets, levels, srcs = 0, [], [], {}
        for h in ep["hops"]:
            match = None
            for r in rows:
                if (
                    r["id"] in used
                    or abs(float(r["center_freq_hz"]) - h["freq_hz"]) > HOP_FREQ_TOL_HZ
                ):
                    continue
                dt = parse_iso(r["start_time"]) - h["t_air"]
                if abs(dt) <= HOP_TIME_TOL_S and (match is None or abs(dt) < abs(match[1])):
                    match = (r, dt)
            if match is None:
                continue
            r, dt = match
            used.add(r["id"])
            hit += 1
            offsets.append(dt)
            levels.append(float(r["peak_power_db"]))
            src = (json.loads(r["attribution"]).get("frames") or [{}])[0].get("src_id")
            srcs[str(src)] = srcs.get(str(src), 0) + 1
        n = len(ep["hops"])
        ok = n > 0 and hit >= min_hops
        out["ok"] |= ok
        out["epochs"].append(
            {
                "gain_db": ep["gain_db"],
                "tx_start": iso(ep["start"]) if ep["start"] else None,
                "tx_end": iso(ep["end"]) if ep["end"] else None,
                "hops_sent": n,
                "hops_decoded": hit,
                "ok": ok,
                "src_ids": srcs,
                "median_offset_ms": round(statistics.median(offsets) * 1000, 1)
                if offsets
                else None,
                "median_peak_db": round(statistics.median(levels), 1) if levels else None,
            }
        )
    lv = [e["median_peak_db"] for e in out["epochs"]]
    if len(lv) == 2 and None not in lv:
        out["level_step_db"] = {
            "planned": round(epochs[0]["gain_db"] - epochs[1]["gain_db"], 1),
            "measured": round(lv[0] - lv[1], 1),
        }
    out["ssm_rows_not_ours"] = len([r for r in rows if r["id"] not in used])
    return out


def check_sensor(
    api: Direct | Fleet,
    sid: str,
    sched_id: str,
    hs_start_ms: int,
    steps: list[dict[str, Any]],
    epochs: list[dict[str, Any]],
    args: argparse.Namespace,
    win: tuple[float, float],
) -> dict[str, Any]:
    run = api.last_run(sid, sched_id)
    # The run's id is <schedule id>-<run>-<start ms> (docs/high-sensitivity-api.md).
    hs_id = (run.get("info") or {}).get("hs_run") or f"{sched_id}-0-{hs_start_ms}"
    res: dict[str, Any] = {
        "sensor": sid,
        "schedule_run": {k: run.get(k) for k in ("status", "reason")},
        "hs_run": hs_id,
    }
    try:
        summary = api.hs_summary(sid, hs_id)
    except RuntimeError as exc:
        log(f"  {sid}: no summary for {hs_id}: {exc}")
        summary = {}
    res["overflow_events"] = summary.get("overflow_events")
    res["hs_detections"] = summary.get("detections")
    span = {"since": iso(win[0]), "until": iso(win[1])}
    tones = api.detections(sid, limit=2000, model="Tone", **span)
    res["tones"] = check_tones(tones, steps, args.min_tone_steps, args.linearity_tol_db)
    ssm = api.detections(sid, limit=5000, model="SSM", **span)
    res["ssm"] = check_ssm(ssm, epochs, args.min_ssm_hops)
    res["ok"] = bool(run.get("status") == "done" and res["tones"]["ok"] and res["ssm"]["ok"])
    return res


def print_result(r: dict[str, Any]) -> None:
    print(f"\n=== {r['sensor']}: {'PASS' if r['ok'] else 'FAIL'}")
    sr = r["schedule_run"]
    print(
        f"  HS run {r['hs_run']}: {sr['status']}"
        f"{' (' + sr['reason'] + ')' if sr.get('reason') else ''}, "
        f"{r['hs_detections']} detections, overflow events {r['overflow_events']}"
    )
    for f, t in r["tones"]["freqs"].items():
        print(
            f"  tone {f} MHz: {t['steps_found']}/{t['steps']} steps "
            f"({'ok' if t['ok'] else 'FAIL'}), "
            f"{t['unmatched_rows']} rows outside the steps"
        )
        for i, p in enumerate(t["per_step"]):
            if p:
                print(
                    f"    step {i + 1}: level {p['level_db']:7.1f} dB  SNR {p['snr_db']:5.1f} dB  "
                    f"{p['duration_ms']:6.1f} ms  start {p['offset_ms']:+6.1f} ms"
                )
            else:
                print(f"    step {i + 1}: not found")
        for li in t["linearity"]:
            flag = "" if li["ok"] else "  <-- off"
            print(
                f"    steps {li['steps'][0]}->{li['steps'][1]}: planned {li['planned_db']:5.1f}  "
                f"measured {li['measured_db']:5.1f} dB{flag}"
            )
    for e in r["ssm"]["epochs"]:
        print(
            f"  SSM epoch at {e['gain_db']:g} dB gain ({e['tx_start']} to {e['tx_end']}): "
            f"{e['hops_decoded']}/{e['hops_sent']} hops decoded ({'ok' if e['ok'] else 'low'}), "
            f"median level {e['median_peak_db']} dB, median offset {e['median_offset_ms']} ms, "
            f"src {e['src_ids']}"
        )
    print(f"  SSM: {'ok' if r['ssm']['ok'] else 'FAIL'} (passes when either epoch is ok)")
    if "level_step_db" in r["ssm"]:
        s = r["ssm"]["level_step_db"]
        print(f"  SSM level step: planned {s['planned']} dB, measured {s['measured']} dB")
    print(
        f"  SSM rows not matched to a hop (TX images, other SSMs): {r['ssm']['ssm_rows_not_ours']}"
    )


def print_summary(ok: bool, args: argparse.Namespace, **fields: Any) -> None:
    """The last line: RESULT_PREFIX and the JSON a caller reads. "thresholds"
    are the pass rules the sensors were scored with, so a caller can show
    them without keeping its own copy."""
    summary = {
        "ok": ok,
        "sim": args.sim,
        "grant_id": args.grant_id,
        "zms_auto": args.zms_auto,
        "thresholds": {
            "min_tone_steps": args.min_tone_steps,
            "min_ssm_hops": args.min_ssm_hops,
            "linearity_tol_db": args.linearity_tol_db,
        },
        **fields,
    }
    print(RESULT_PREFIX + json.dumps(summary, default=str), flush=True)


def sent_summary(steps: list[dict[str, Any]], ssm_gains: list[float]) -> dict[str, Any]:
    """What was sent, in the result line: each tone step's and SSM epoch's TX
    gain, and the EIRP ssm-tx takes it for (gain - 81.8; not measured). The
    tone steps are set in dBm, the SSM epochs in gain."""
    tone_dbm = [s["power_dbm"] for s in steps]
    return {
        "tone_gains_db": [round(p - EIRP_AT_ZERO_GAIN, 2) for p in tone_dbm],
        "tone_powers_dbm": tone_dbm,
        "ssm_gains_db": list(ssm_gains),
        "ssm_powers_dbm": [round(g + EIRP_AT_ZERO_GAIN, 2) for g in ssm_gains],
    }


def sensor_summary(r: dict[str, Any]) -> dict[str, Any]:
    """One sensor in the result line. After its score, what a caller needs to
    show it and follow it day to day: the tone steps sent, each step's level
    (None if not heard) and the steps whose size was off, each epoch's median
    SSM level, the high-sensitivity run's status and its overflow events."""
    tones = r["tones"]["freqs"]
    epochs = r["ssm"]["epochs"]
    return {
        "sensor": r["sensor"],
        "ok": r["ok"],
        "tone_steps": {f: t["steps_found"] for f, t in tones.items()},
        "ssm_hops": [[e["hops_decoded"], e["hops_sent"]] for e in epochs],
        "tone_steps_sent": max((t["steps"] for t in tones.values()), default=0),
        "tone_levels_db": {
            f: [None if p is None else p["level_db"] for p in t["per_step"]]
            for f, t in tones.items()
        },
        "tone_steps_off": {
            f: sum(1 for li in t["linearity"] if not li["ok"]) for f, t in tones.items()
        },
        "ssm_levels_db": [e["median_peak_db"] for e in epochs],
        "hs_status": r["schedule_run"].get("status"),
        "overflow_events": r["overflow_events"],
    }


# ---------------------------------------------------------------- main


def main() -> int:
    p = argparse.ArgumentParser(
        description=__doc__.split("\n\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter
    )
    where = p.add_mutually_exclusive_group(required=True)
    where.add_argument("--fleet", help="fleet base URL (as at HCRO): schedule and read through it")
    where.add_argument(
        "--sensor",
        action="append",
        help="a sensor's base URL, without a fleet (repeat for several)",
    )
    p.add_argument(
        "--sensors",
        nargs="+",
        metavar="ID",
        help="with --fleet: these sensor ids (default: every enabled sensor)",
    )
    p.add_argument("--tx-host", help="ssh target running ssm-tx (default: this host)")
    p.add_argument(
        "--ssm-tx", default="~/GitHub/ssm-tx/.venv/bin/ssm-tx", help="ssm-tx command on the TX host"
    )
    p.add_argument(
        "--workdir", default="~/daily-check", help="run folder on the TX host (a subfolder per run)"
    )
    p.add_argument(
        "--grant-id",
        help="OpenZMS grant the caller holds: ssm-tx runs under it (else see --zms-auto)",
    )
    p.add_argument(
        "--zms-auto",
        action="store_true",
        help="ssm-tx requests its own OpenZMS grant for each run (its normal mode)",
    )
    p.add_argument(
        "--grant-band",
        metavar="MIN,MAX",
        help="with --zms-auto: the band (Hz) the grants ask for (default at 900 MHz: "
        "902.4e6,927.4e6 for the tones, ssm-tx's own auto-grants for the SSM epochs; "
        "required elsewhere)",
    )
    p.add_argument(
        "--sim",
        action="store_true",
        help="ssm-tx without the radio (ssm-tx --sim); schedule and check no sensors",
    )
    p.add_argument("--sequence", required=True, type=Path, help="tone step sequence JSON")
    p.add_argument(
        "--waveforms",
        type=Path,
        help="folder with the sequence's waveform files (default: beside it)",
    )
    p.add_argument(
        "--center-freq",
        type=float,
        default=915e6,
        help="centre (Hz) of the tones and the SSM hops; the sensors must be tuned to it",
    )
    p.add_argument(
        "--ssm-start",
        type=float,
        help="first SSM channel (Hz; default 902.6e6 at 915 MHz, else centred on "
        "--center-freq); ssm-tx's hop plan is rewritten when it is not 902.6e6",
    )
    p.add_argument(
        "--tone-offset-db", type=float, default=0.0, help="shift every tone step by this (dB)"
    )
    p.add_argument(
        "--ssm-gains",
        type=float,
        nargs=2,
        default=[89.8, 74.8],
        metavar="DB",
        help="TX gain of the two SSM epochs (dB; EIRP = gain - 81.8)",
    )
    p.add_argument(
        "--lead",
        type=float,
        default=30.0,
        help="seconds from now to the tones (radio init, schedules)",
    )
    p.add_argument(
        "--hs-pre",
        type=float,
        default=3.0,
        help="high sensitivity starts this long before the tones (s)",
    )
    p.add_argument(
        "--hs-seconds",
        type=float,
        default=90.0,
        help="length of the high-sensitivity run (s, at most 300)",
    )
    p.add_argument(
        "--capture-ms", type=int, default=2000, help="IQ capture of the tones (ms; 0: none)"
    )
    p.add_argument(
        "--epoch-capture-ms",
        type=int,
        default=0,
        help="IQ capture of the start of each SSM epoch (ms; 0: none). Starts each "
        "epoch at a set time with --utc-start, which needs ssm-tx with timed "
        "hopping (PR #32; 0.4.7 ignores it)",
    )
    p.add_argument(
        "--epoch-lead",
        type=float,
        default=40.0,
        help="with --epoch-capture-ms: seconds from launching ssm-tx to the "
        "epoch's first hop (scheduling, radio init and the grant)",
    )
    p.add_argument(
        "--min-tone-steps", type=int, default=3, help="steps each tone must show to pass"
    )
    p.add_argument(
        "--min-ssm-hops",
        type=int,
        default=5,
        help="hops an SSM epoch must decode; the sensor passes when either epoch does",
    )
    p.add_argument(
        "--linearity-tol-db", type=float, default=2.0, help="step size error to flag (dB)"
    )
    p.add_argument(
        "--strict",
        action="store_true",
        help="refuse to run if any sensor has a problem (default: skip those sensors)",
    )
    p.add_argument("--report", type=Path, help="write the full result as JSON here")
    p.add_argument(
        "--dry-run", action="store_true", help="check and plan only; transmit and schedule nothing"
    )
    args = p.parse_args()

    global SSM_BAND, TONE_FREQS
    TONE_FREQS = tuple(args.center_freq + o for o in TONE_OFFSETS_HZ)
    span = (SSM_CHANNELS - 1) * SSM_SPACING_HZ
    if args.ssm_start is None:
        at_915 = abs(args.center_freq - 915e6) < 1e3
        args.ssm_start = 902.6e6 if at_915 else round(args.center_freq - span / 2, -5)
    SSM_BAND = (args.ssm_start, args.ssm_start + span)
    replan = abs(args.ssm_start - 902.6e6) > 1.0
    in_900 = ISM_900[0] <= args.center_freq <= ISM_900[1]
    if args.zms_auto and not args.grant_id and not args.grant_band and not in_900:
        p.error("--zms-auto away from 900 MHz needs --grant-band MIN,MAX")
    tone_band = args.grant_band or "902.4e6,927.4e6"
    # ssm-tx's auto-grants cover only 900 MHz: with --grant-band (required
    # elsewhere) the epochs ask for that band too.
    epoch_band = args.grant_band if (args.zms_auto and not args.grant_id) else None

    seq = json.loads(args.sequence.read_text())
    waveforms = args.waveforms or args.sequence.parent
    rate = float(seq["sample_rate"])
    for i, s in enumerate(seq["segments"]):
        if "power_dbm" in s:
            power = round(float(s["power_dbm"]) + args.tone_offset_db, 2)
            g = power - EIRP_AT_ZERO_GAIN
            if g > MAX_GAIN_DB:
                sys.exit(f"tone step {power} dBm needs {g:.1f} dB gain, above {MAX_GAIN_DB}")
            if g < 0:
                # Below the radio's range: keep its time as a blank.
                print(f"tone step {power} dBm needs {g:.1f} dB gain: sent as a blank")
                seq["segments"][i] = {"blank": s["dur"]}
            else:
                s["power_dbm"] = power
    for g in args.ssm_gains:
        if not 0 <= g <= MAX_GAIN_DB:
            sys.exit(f"--ssm-gains {g} is outside 0-{MAX_GAIN_DB} dB")
    if args.epoch_capture_ms:
        # Each timed epoch waits --epoch-lead, then hops for about 20 s.
        seq_s = sum(float(s.get("dur", s.get("blank", 0.0))) for s in seq["segments"])
        need = math.ceil(args.hs_pre + seq_s + 2 * (args.epoch_lead + 22) + 5)
        if args.hs_seconds < need:
            print(f"--epoch-capture-ms: high sensitivity raised to {need} s to cover both epochs")
            args.hs_seconds = float(need)
    if not 0 < args.hs_seconds <= 300:
        sys.exit("--hs-seconds must be 1 to 300")
    seq["waveform_dir"] = "."
    seq.pop("_comment", None)
    for s in seq["segments"]:
        s.pop("_gain_db", None)

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    tx = Tx(
        args.tx_host,
        args.ssm_tx,
        f"{args.workdir.rstrip('/')}/{stamp}",
        ssm_tx_flags(args.grant_id, args.sim, args.zms_auto),
    )
    if tx.dir.startswith("~/"):
        tx.dir = tx.check("echo $HOME").strip() + tx.dir[1:]

    log("preflight")
    api: Direct | Fleet = Fleet(args.fleet, args.sensors) if args.fleet else Direct(args.sensor)
    sensors = api.preflight()
    for s in sensors:
        clock = s["clock_offset_s"]
        tuning = (
            f"{s['center_hz'] / 1e6:g} MHz, {s['rate_hz'] / 1e6:g} MS/s, gain {s['gain_db']}"
            if s["center_hz"]
            else "no tuning"
        )
        log(
            f"  {s['id']} {s['version']}: {tuning}"
            + ("" if clock is None else f", clock {clock * 1000:+.0f} ms")
        )
        for pr in s["problems"]:
            log(f"  {s['id']}: {pr}")
    if isinstance(api, Fleet):
        log(f"  fleet {args.fleet}: clock {api.clock_offset() * 1000:+.0f} ms")
    tx_skew = tx.clock_offset()
    log(f"  TX host {args.tx_host or 'local'}: clock {tx_skew * 1000:+.0f} ms")
    # A sensor with a problem is skipped: not scheduled or scored
    skipped = [{"sensor": s["id"], "problems": s["problems"]} for s in sensors if s["problems"]]
    ids = [s["id"] for s in sensors if not s["problems"]]
    if skipped and (args.strict or not ids):
        why = "--strict" if ids else "no sensor can run it"
        log(f"refusing to run ({why}): fix the sensor problems above")
        print_summary(
            False,
            args,
            refused=[f"{s['id']}: {pr}" for s in sensors for pr in s["problems"]],
            preflight=sensors,
        )
        return 2
    for s in skipped:
        log(f"skipping {s['sensor']}: not scheduled or scored")

    t0 = math.ceil(time.time() + args.lead)
    steps = tone_steps(seq, t0)
    hs_start = t0 - args.hs_pre
    hs_id = f"daily-{stamp}-hs"
    log(
        f"plan: tones at {iso(t0)} ({len(steps)} steps, "
        f"{steps[0]['power_dbm']} to {steps[-1]['power_dbm']} dBm), "
        f"then SSM epochs at {args.ssm_gains[0]:g} and {args.ssm_gains[1]:g} dB gain; "
        f"high sensitivity {iso(hs_start)} for {args.hs_seconds:g} s"
        + (
            f"; each epoch timed {args.epoch_lead:g} s after its launch, "
            f"{args.epoch_capture_ms} ms IQ capture of its start"
            if args.epoch_capture_ms
            else ""
        )
    )
    if args.dry_run:
        print_summary(True, args, dry_run=True, t0=iso(t0), skipped=skipped)
        return 0

    log("staging the TX host")
    stage(tx, seq, waveforms, args.ssm_gains, replan=replan)
    hs_start_ms = int(hs_start * 1000)
    if args.sim:
        log("sim: scheduling nothing on the sensors")
    else:
        api.schedule(
            ids,
            {
                "id": hs_id,
                "start_ms": hs_start_ms,
                "duration_ms": int(args.hs_seconds * 1000),
                "high_sensitivity": True,
                "capture": False,
                "label": f"Daily check {stamp}",
            },
        )
        if args.capture_ms:
            api.schedule(
                ids,
                {
                    "id": f"daily-{stamp}-iq",
                    "start_ms": int(t0 * 1000) - 250,
                    "duration_ms": args.capture_ms,
                    "label": f"Daily check tones {stamp}",
                },
            )
        log(f"scheduled {hs_id} on {', '.join(ids)} ({api.kind})")

    log("tones: ssm-tx waits for its --utc-start")
    band = None
    if args.zms_auto and not args.grant_id:
        top = max(s["power_dbm"] for s in steps if s["power_dbm"] is not None)
        band = f"{tone_band},{top:g}"
    tones = run_tones(tx, args.center_freq, rate, t0, timeout=args.lead + 60, band=band)
    log(
        f"  tones done (rc {tones['rc']}): "
        f"{tones['complete'][0] if tones['complete'] else tones['tail']}"
    )
    if tones["first_segment_log"]:
        # The radio starts after --utc-start (about 0.5 s at HCRO), longer
        # than a 100 ms step: match the steps from when the first one began.
        began = tones["first_segment_log"] - tx_skew
        log(f"  first tone step began {(began - t0) * 1000:+.0f} ms from the planned start")
        steps = tone_steps(seq, began)
    if tones["rc"] != "0" and not args.sim:
        # Usually an OpenZMS grant that was denied: the epochs would ask for
        # the same band and be denied too.
        log("ssm-tx did not send the tones: not starting the SSM epochs")
        print_summary(False, args, t0=iso(t0), tx_ok=False, tones_rc=tones["rc"], preflight=sensors)
        return 1
    epochs = []
    for k, g in enumerate(args.ssm_gains, 1):
        log(f"SSM epoch at {g:g} dB gain ({g + EIRP_AT_ZERO_GAIN:g} dBm)")
        start = None
        if args.epoch_capture_ms:
            start = math.ceil(time.time() + args.epoch_lead)
            if not args.sim:
                api.schedule(
                    ids,
                    {
                        "id": f"daily-{stamp}-iq-epoch{k}",
                        "start_ms": int(start * 1000) - 250,
                        "duration_ms": args.epoch_capture_ms,
                        "label": f"Daily check SSM epoch {k} ({g:g} dB) {stamp}",
                    },
                )
            log(
                f"  first hop at {iso(start)}"
                + ("" if args.sim else f"; capture scheduled ({args.epoch_capture_ms} ms)")
            )
        ep = run_epoch(tx, g, timeout=args.epoch_lead + 90, band=epoch_band, start=start)
        log(f"  rc {ep['rc']}, {len(ep['hops'])} hops logged")
        if start:
            if ep["late"]:
                log(f"  WARNING: ssm-tx was ready too late: {ep['late']} (raise --epoch-lead)")
            elif not ep["held"]:
                log("  WARNING: ssm-tx did not hold for --utc-start (no timed hopping)")
            elif ep["start"]:
                log(f"  transmission started {(ep['start'] - start) * 1000:+.0f} ms from the plan")
        epochs.append(ep)
    tx_ok = tones["rc"] == "0" and all(ep["rc"] == "0" for ep in epochs)

    results = []
    if not args.sim:
        hs_end = hs_start + args.hs_seconds
        last = max((ep["end"] or 0) for ep in epochs)
        if last > hs_end:
            log(
                f"WARNING: the last epoch ended {last - hs_end:.1f} s after high sensitivity "
                "did (raise --hs-seconds)"
            )
        wait = hs_end + 5 - time.time()
        if wait > 0:
            log(f"waiting {wait:.0f} s for the high-sensitivity run to end and its summary")
            time.sleep(wait)

        win = (hs_start - 1, max(hs_end, last) + 2)
        results = [check_sensor(api, i, hs_id, hs_start_ms, steps, epochs, args, win) for i in ids]
        for r in results:
            print_result(r)
    report = {
        "stamp": stamp,
        "t0": iso(t0),
        "via": args.fleet or "sensors",
        "tx_host": args.tx_host,
        "tx_clock_offset_s": round(tx_skew, 4),
        "grant_id": args.grant_id,
        "zms_auto": args.zms_auto,
        "sim": args.sim,
        "tone_offset_db": args.tone_offset_db,
        "sensors": sensors,
        "skipped": skipped,
        "tones_tx": tones,
        "epochs_tx": [
            {k: v for k, v in e.items() if k != "hops"} | {"hops": len(e["hops"])} for e in epochs
        ],
        "results": results,
    }
    if args.report:
        args.report.write_text(json.dumps(report, indent=1, default=str))
        log(f"report: {args.report}")
    # sim: the sensors heard nothing, so pass on ssm-tx alone. Otherwise a
    # skipped sensor fails the check too.
    ok = tx_ok if args.sim else (all(r["ok"] for r in results) and not skipped)
    print(
        f"\nDaily check: {'PASS' if ok else 'FAIL'}{' (sim: ssm-tx only)' if args.sim else ''}"
        + (f" (skipped: {', '.join(s['sensor'] for s in skipped)})" if skipped else "")
    )
    print_summary(
        ok,
        args,
        t0=iso(t0),
        tx_ok=tx_ok,
        tones_rc=tones["rc"],
        epochs_rc=[ep["rc"] for ep in epochs],
        **sent_summary(steps, args.ssm_gains),
        sensors=[sensor_summary(r) for r in results],
        skipped=skipped,
        preflight=sensors,
        report=args.report,
    )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
