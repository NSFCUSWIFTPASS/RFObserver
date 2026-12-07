"""Create what a local OpenZMS dev stack needs before an RFObserver sensor can
submit to it: a ZMC location, radio, rx radio port and monitor (element token),
a DST metric (element token), and a DST disk volume and volume policy (admin
token). Tokens are read from the deploy compose file. Prints the RFOBS_ZMS_*
settings to use. Not idempotent: run once per fresh stack.

    PYTHONPATH= .venv/bin/python scripts/zms_local_setup.py [path/to/docker-compose.yml]

Endpoints are the local dev stack's defaults (identity 3200, ZMC 3210, DST 3220).
See docs/debugging/2026-11-05_zms-observations-local-openzms.md for why each
object is needed.
"""

import json
import re
import sys
from pathlib import Path

import httpx

COMPOSE = Path(
    sys.argv[1] if len(sys.argv) > 1 else "~/GitHub/zms/deploy/docker-compose.yml"
).expanduser()
txt = COMPOSE.read_text()


def tok(key: str) -> str:
    m = re.search(rf'{key}:\s*"?([^"\n]+)"?', txt)
    if m is None:
        sys.exit(f"{key} not found in {COMPOSE}")
    return m.group(1).strip()


ELEM, ADMIN = tok("BOOTSTRAP_USER_ELEMENT_TOKEN"), tok("BOOTSTRAP_TOKEN")
IDN, ZMC, DST = "http://localhost:3200/v1", "http://localhost:3210/v1", "http://localhost:3220/v1"


def call(method, url, token, body=None):
    r = httpx.request(method, url, json=body, headers={"X-Api-Token": token}, timeout=20)
    if r.status_code >= 300:
        sys.exit(f"{method} {url} -> {r.status_code} {r.text[:300]}")
    return r.json()


me = call("GET", f"{IDN}/tokens/this", ELEM)
eid = next(
    rb["role_binding"]["element_id"]
    for rb in me["role_bindings"]
    if rb["role_binding"].get("element_id")
)
loc = call(
    "POST",
    f"{ZMC}/locations",
    ELEM,
    {"element_id": eid, "name": "rfobs-local", "srid": 4326, "x": -105.2705, "y": 40.0150},
)
radio = call(
    "POST",
    f"{ZMC}/radios",
    ELEM,
    {"element_id": eid, "name": "rfobs-local-radio", "location_id": loc["id"], "enabled": True},
)
port = call(
    "POST",
    f"{ZMC}/radios/{radio['id']}/ports",
    ELEM,
    {
        "radio_id": radio["id"],
        "name": "rx0",
        "rx": True,
        "tx": False,
        "min_freq": 902000000,
        "max_freq": 928000000,
        "enabled": True,
    },
)
mon = call(
    "POST",
    f"{ZMC}/monitors",
    ELEM,
    {
        "radio_port_id": port["id"],
        "name": "rfobs-local",
        "types": "inline,sweep",
        "formats": "sigmf-archive",
        "enabled": True,
    },
)
schema = {
    "type": "object",
    "properties": {k: {"type": "number"} for k in ("max", "mean", "median", "kurtosis")},
}
metric = call(
    "POST",
    f"{DST}/metrics",
    ELEM,
    {"name": "rfobs-window-stats", "element_id": eid, "unit": "dB", "schema": schema},
)
vol = call(
    "POST",
    f"{DST}/volumes",
    ADMIN,
    {"name": "local-disk", "type": "disk", "prefix": "/data/observations"},
)
pol = call(
    "POST",
    f"{DST}/volumes/policies",
    ADMIN,
    {"volume_id": vol["id"], "monitor_id": mon["id"], "observation_kind": "psd"},
)
print(
    json.dumps(
        {
            "element_id": eid,
            "monitor_id": mon["id"],
            "metric_id": metric["id"],
            "volume_id": vol["id"],
            "policy_id": pol["id"],
        },
        indent=1,
    )
)
print(
    f"RFOBS_ZMS_ZMC_HTTP={ZMC}\nRFOBS_ZMS_DST_HTTP={DST}\nRFOBS_ZMS_IDENTITY_HTTP={IDN}\nRFOBS_ZMS_TOKEN={ELEM}\nRFOBS_ZMS_MONITOR_ID={mon['id']}\nRFOBS_ZMS_METRIC_ID={metric['id']}"
)
