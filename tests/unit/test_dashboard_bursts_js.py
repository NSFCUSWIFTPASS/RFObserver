"""The Dashboard's Bursts chart helpers in shared-charts.js: stacking the
per-model counts of /api/detections/counts and the model colours."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

STATIC = Path(__file__).resolve().parents[2] / "src" / "rfobserver" / "web" / "static"

pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")


def _js(expr: str) -> Any:
    src = json.dumps(str(STATIC / "shared-charts.js"))
    script = (
        "const vm = require('vm'); const fs = require('fs');"
        "const ctx = {}; vm.createContext(ctx);"
        f"vm.runInContext(fs.readFileSync({src}, 'utf8'), ctx);"
        f"process.stdout.write(JSON.stringify(vm.runInContext({json.dumps(expr)}, ctx)));"
    )
    out = subprocess.run(["node", "-e", script], capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def test_stacks_models_in_order_with_unattributed_on_top():
    counts = {
        "bucket_sec": 60,
        "buckets": [{"t": 0, "models": {"A": 2, "B": 1}, "unattributed": 3}],
        "models": ["A", "B"],
    }
    r = _js(f"burstStacks({json.dumps(counts)})")
    segs = [(s["model"], s["y0"], s["y1"]) for s in r["buckets"][0]["segs"]]
    assert segs == [("A", 0, 2), ("B", 2, 3), ("", 3, 6)]
    assert r["buckets"][0]["total"] == 6
    assert r["max"] == 6
    assert r["models"] == ["A", "B"]


def test_null_counts_give_empty_stack():
    r = _js("burstStacks(null)")
    assert r["buckets"] == [] and r["max"] == 0


def test_colour_is_stable_and_fixed_for_known():
    assert _js('burstColour("RFID-Reader")') == "#3987e5"
    assert _js('burstColour("")') == "#6b6f7a"
    assert _js('burstColour("foo")') == _js('burstColour("foo")')


def test_counts_refetch_waits_on_live_polls():
    # A full load always fetches; a live tail poll only once the counts are
    # COUNTS_POLL_MS old (or there are none yet).
    assert _js("countsDue(false, 1000, 1500)") is True
    assert _js("countsDue(true, 1000, 1000 + COUNTS_POLL_MS - 1)") is False
    assert _js("countsDue(true, 1000, 1000 + COUNTS_POLL_MS)") is True
    assert _js("countsDue(true, null, 5)") is True


def test_cellular_ue_has_its_own_colour():
    assert _js('burstColour("Cellular-UE")') == "#8a63d2"


def test_decode_label_names_the_source():
    assert _js('decodeLabel({source: "cell-drx"}, true)') == "Cellular UE (LTE/NR DRX timing)"
    assert _js('decodeLabel({source: "tone_detector"}, true)') == "Tone detector"
    assert _js("decodeLabel({}, true)") == "Decoded by rtl_433"
    assert _js("decodeLabel(null, true)") == "Decoded by rtl_433"
    assert _js("decodeLabel({}, false)") == "rtl_433 ran, nothing decoded"


def test_detections_pages_load_the_shared_helpers():
    templates = STATIC.parent / "templates"
    for name in ("fleet_detections.html", "detections.html"):
        html = (templates / name).read_text()
        shared = html.find('src="/static/shared-charts.js"')
        assert shared != -1, name
        assert shared < html.find('src="/static/fleet-detections.js"'), name
