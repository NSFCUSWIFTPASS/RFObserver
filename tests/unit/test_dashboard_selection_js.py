"""The Dashboard keeps the selected time across refreshes that change the row
grid (raw rows to buckets, a new bucket size): rowAtTime in shared-charts.js."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

STATIC = Path(__file__).resolve().parents[2] / "src" / "rfobserver" / "web" / "static"

pytestmark = pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")


def _row_at_time(stats: list[dict[str, float]], t: float) -> int:
    src = json.dumps(str(STATIC / "shared-charts.js"))
    script = (
        "const vm = require('vm'); const fs = require('fs');"
        "const ctx = {}; vm.createContext(ctx);"
        f"vm.runInContext(fs.readFileSync({src}, 'utf8'), ctx);"
        f"process.stdout.write(String(ctx.rowAtTime({json.dumps(stats)}, {t})));"
    )
    out = subprocess.run(["node", "-e", script], capture_output=True, text=True, check=True)
    return int(out.stdout)


BUCKETS = [{"start_epoch": 100.0 + 1.5 * i, "duration_sec": 1.5} for i in range(10)]


def test_exact_start_is_found():
    assert _row_at_time(BUCKETS, 103.0) == 2


def test_a_raw_row_time_maps_to_the_bucket_covering_it():
    # 104.2 was a raw row's start; the new grid has buckets of 1.5 s from 100.
    assert _row_at_time(BUCKETS, 104.2) == 2


def test_a_time_in_a_gap_takes_the_row_before_it():
    gappy = [
        {"start_epoch": 100.0, "duration_sec": 1.0},
        {"start_epoch": 110.0, "duration_sec": 1.0},
    ]
    assert _row_at_time(gappy, 105.0) == 0


def test_a_time_before_the_range_takes_the_first_row():
    assert _row_at_time(BUCKETS, 50.0) == 0


def test_a_time_after_the_range_takes_the_last_row():
    assert _row_at_time(BUCKETS, 500.0) == 9


def test_no_rows():
    assert _row_at_time([], 100.0) == -1
