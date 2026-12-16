"""Burst annotations: the annotation shape and the sender's matching, batching,
timeouts, retries and caps (zms/annotations.py)."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

import pytest

from rfobserver.config import AppSettings
from rfobserver.models import BurstFingerprint
from rfobserver.pipeline.attribution import AttributionItem, AttributionResult
from rfobserver.zms.annotations import (
    BURST_METRIC_SCHEMA,
    AnnotationSender,
    attribution_object,
    burst_annotation,
)
from rfobserver.zms.client import SubmitResult

T0 = datetime(2026, 12, 7, 12, 0, 0, tzinfo=timezone.utc)
CENTER = 915e6
DECODERS = ["rfid", "silverspring", "ssm"]
KEYS = {
    "enabled",
    "status",
    "reason",
    "decoders",
    "attempted_at",
    "model",
    "protocol_id",
    "frames",
    "fields",
}


def _burst(i: int, offset_sec: float = 0.1) -> BurstFingerprint:
    start = T0 + timedelta(seconds=offset_sec)
    return BurstFingerprint(
        burst_id=f"b{i}",
        start_time=start,
        stop_time=start + timedelta(milliseconds=12.8),
        center_freq_hz=904_007_813.0,
        peak_freq_hz=904_010_000.0,
        bandwidth_hz=218_750.0,
        peak_power_db=-80.2,
        peak_snr_db=21.4,
        duration_ms=12.8,
    )


def _result(burst_id: str, outcome: str, model: str | None = None) -> AttributionResult:
    item = AttributionItem(burst_id, b"", 1_600_000, [], -80.0)
    if outcome == "decoded":
        frames = [{"model": model, "id": 1234, "rssi": -3.0, "freq1": 904.0, "rows": [1]}]
        att = json.dumps({"decoded": True, "at": "2026-12-07T12:00:01+00:00", "frames": frames})
    else:
        att = json.dumps({"attempted": True, "decoded": False, "at": "2026-12-07T12:00:01+00:00"})
    return AttributionResult(item, model, 383 if model else None, att, outcome)


class _Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t


class _Post:
    def __init__(self, *results: SubmitResult) -> None:
        self.calls: list[tuple[str, list[dict]]] = []
        self._results = list(results)

    async def __call__(self, oid: str, anns: list[dict]) -> SubmitResult:
        self.calls.append((oid, anns))
        return self._results.pop(0) if self._results else SubmitResult(True, 201)


def _sender(post=None, **kw):
    settings = AppSettings(_env_file=None, **kw)
    clock = _Clock()
    post = post or _Post()
    return AnnotationSender(settings, post, clock=clock, retry_delay_sec=0.0), post, clock


async def _settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


def _accepted(oid: str = "obs-1") -> SubmitResult:
    return SubmitResult(True, 201, oid)


# -- the annotation --


def test_a_decoded_burst_is_named_after_its_model_with_every_key_present():
    att = attribution_object(
        enabled=True,
        decoders=DECODERS,
        status="decoded",
        result=_result("b1", "decoded", "SilverSpring-Mesh"),
    )
    ann = burst_annotation(_burst(1), att)
    assert ann["type"] == "rfobs-burst" and ann["name"] == "SilverSpring-Mesh"
    assert ann["min_freq"] == 903_898_438 and ann["max_freq"] == 904_117_188
    assert isinstance(ann["min_freq"], int) and isinstance(ann["max_freq"], int)
    assert "sample_start" not in ann and "sample_count" not in ann
    v = ann["value"]
    assert v["schema"] == "rfobs-burst/v1" and v["burst_id"] == "b1"
    assert v["start"] == "2026-12-07T12:00:00.100000+00:00"
    assert v["peak_snr_db"] == 21.4
    a = v["attribution"]
    assert set(a) == KEYS
    assert a["model"] == "SilverSpring-Mesh" and a["protocol_id"] == 383 and a["frames"] == 1
    assert a["fields"] == {"id": 1234}  # bookkeeping keys left out
    assert a["attempted_at"] == "2026-12-07T12:00:01+00:00" and a["reason"] is None


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        ("not_decoded", None),
        ("not_attempted", "below_snr"),
        ("not_attempted", "copy"),
        ("not_attempted", "rate_limited"),
        ("not_attempted", "queue_full"),
        ("not_attempted", "iq_expired"),
        ("not_attempted", "error"),
        ("not_attempted", "no_decoder"),
        ("failed", "error"),
        ("failed", "timeout"),
    ],
)
def test_every_status_and_reason_carries_every_key(status, reason):
    result = _result("b1", "not_decoded") if status == "not_decoded" else None
    a = attribution_object(
        enabled=True, decoders=DECODERS, status=status, reason=reason, result=result
    )
    assert set(a) == KEYS
    assert a["status"] == status and a["reason"] == reason and a["decoders"] == DECODERS
    assert a["model"] is None and a["frames"] is None and a["fields"] is None
    assert (a["attempted_at"] is not None) == (status == "not_decoded")
    assert burst_annotation(_burst(1), a)["name"] == "burst"


def test_attribution_off_is_disabled_with_everything_else_null():
    a = attribution_object(enabled=False, decoders=DECODERS, status="decoded")
    assert set(a) == KEYS
    assert a == {k: None for k in KEYS} | {"enabled": False, "status": "disabled"}


# -- the sender --


def _decoded(s, i, offset=0.1, model="SilverSpring-Mesh"):
    """A burst the decoders recognised as ``model``."""
    s.burst_detected(_burst(i, offset), CENTER, attribution_enabled=True, decoders=DECODERS)
    s.attribution_result(_result(f"b{i}", "decoded", model))


def _sent_ids(post):
    return sorted(a["value"]["burst_id"] for _, anns in post.calls for a in anns)


async def _flush(s, clock):
    clock.t += 0.5
    s.tick()
    await _settle()


async def test_a_burst_waits_for_its_outcome_then_goes_on_its_window_observation():
    s, post, clock = _sender()
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    s.burst_detected(_burst(1), CENTER, attribution_enabled=True, decoders=DECODERS)
    clock.t += 1.0
    s.tick()
    await _settle()
    assert post.calls == []  # not final yet
    s.attribution_result(_result("b1", "decoded", "SilverSpring-Mesh"))
    await _flush(s, clock)
    assert [(oid, len(a)) for oid, a in post.calls] == [("obs-1", 1)]
    assert post.calls[0][1][0]["name"] == "SilverSpring-Mesh"
    assert s.status()["sent"] == 1 and s.status()["pending"] == 0


async def test_only_silverspring_and_rfid_decodes_are_sent_by_default():
    s, post, clock = _sender()
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    _decoded(s, 1, model="SilverSpring-Mesh")
    _decoded(s, 2, model="RFID-Reader")
    _decoded(s, 3, model="SSM")
    s.burst_detected(_burst(4), CENTER, attribution_enabled=True, decoders=DECODERS)
    s.attribution_result(_result("b4", "not_decoded"))
    s.burst_detected(_burst(5), CENTER, attribution_enabled=True, decoders=DECODERS)
    s.burst_outcome("b5", "not_attempted", "below_snr")
    s.burst_detected(_burst(6), CENTER, attribution_enabled=False, decoders=None)
    await _flush(s, clock)
    assert _sent_ids(post) == ["b1", "b2"]
    assert s.status()["filtered"] == 4 and s.status()["pending"] == 0


async def test_the_decoder_choice_is_read_for_every_burst():
    s, post, clock = _sender()
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    s._s.ZMS_ANNOTATION_DECODERS = "ssm"
    _decoded(s, 1, model="SilverSpring-Mesh")
    _decoded(s, 2, model="SSM")
    await _flush(s, clock)
    assert _sent_ids(post) == ["b2"]


async def test_batches_go_at_the_batch_size_without_waiting_for_the_flush():
    s, post, clock = _sender(ZMS_ANNOTATION_BATCH=20)
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    for i in range(45):
        _decoded(s, i)
    await _settle()
    assert [len(a) for _, a in post.calls] == [20, 20]
    await _flush(s, clock)
    assert [len(a) for _, a in post.calls] == [20, 20, 5]
    assert _sent_ids(post) == sorted(f"b{i}" for i in range(45))  # each exactly once
    assert s.status()["batches"] == 3


async def test_one_request_per_observation():
    s, post, clock = _sender()
    w1 = s.window_closed(T0, 1.0, CENTER)
    w2 = s.window_closed(T0 + timedelta(seconds=1), 1.0, CENTER)
    s.window_result(w1, _accepted("obs-1"))
    s.window_result(w2, _accepted("obs-2"))
    _decoded(s, 1, 0.2)
    _decoded(s, 2, 1.2)
    _decoded(s, 3, 0.9)
    await _flush(s, clock)
    got = {oid: sorted(a["value"]["burst_id"] for a in anns) for oid, anns in post.calls}
    assert got == {"obs-1": ["b1", "b3"], "obs-2": ["b2"]}


async def test_a_burst_crossing_a_boundary_goes_to_the_window_holding_its_start():
    s, post, clock = _sender()
    b = _burst(1, 0.95)
    b.stop_time = T0 + timedelta(seconds=1.3)
    s.burst_detected(b, CENTER, attribution_enabled=True, decoders=DECODERS)  # before any window
    s.attribution_result(_result("b1", "decoded", "RFID-Reader"))
    w1 = s.window_closed(T0, 1.0, CENTER)
    w2 = s.window_closed(T0 + timedelta(seconds=1), 1.0, CENTER)
    s.window_result(w2, _accepted("obs-2"))
    s.window_result(w1, _accepted("obs-1"))
    await _flush(s, clock)
    assert [oid for oid, _ in post.calls] == ["obs-1"]


async def test_a_rejected_window_drops_its_bursts():
    s, post, clock = _sender()
    w = s.window_closed(T0, 1.0, CENTER)
    _decoded(s, 1)
    s.window_result(w, SubmitResult(False, 400))
    await _flush(s, clock)
    assert post.calls == [] and s.status()["dropped_no_observation"] == 1


async def test_a_burst_still_undecoded_at_the_timeout_is_not_sent():
    s, post, clock = _sender(ZMS_ATTRIBUTION_TIMEOUT_SEC=10)
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    s.burst_detected(_burst(1), CENTER, attribution_enabled=True, decoders=DECODERS)
    clock.t += 9.9
    s.tick()
    assert s.status()["timeouts"] == 0 and s.status()["pending"] == 1
    clock.t += 0.2
    s.tick()
    st = s.status()
    assert st["timeouts"] == 1 and st["filtered"] == 1 and st["pending"] == 0
    # A late result does not bring it back.
    s.attribution_result(_result("b1", "decoded", "SilverSpring-Mesh"))
    await _flush(s, clock)
    assert post.calls == []


async def test_a_result_that_arrives_before_its_burst_is_kept():
    s, post, clock = _sender()
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    s.attribution_result(_result("b1", "decoded", "RFID-Reader"))
    s.burst_detected(_burst(1), CENTER, attribution_enabled=True, decoders=DECODERS)
    await _flush(s, clock)
    assert post.calls[0][1][0]["name"] == "RFID-Reader"


async def test_the_first_outcome_stands():
    s, post, clock = _sender()
    s.burst_detected(_burst(1), CENTER, attribution_enabled=True, decoders=DECODERS)
    s.burst_outcome("b1", "not_attempted", "queue_full")
    s.attribution_result(_result("b1", "decoded", "SilverSpring-Mesh"))
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    await _flush(s, clock)
    assert post.calls == [] and s.status()["filtered"] == 1


async def test_a_failed_batch_is_retried_once_then_dropped():
    post = _Post(SubmitResult(False, 500, error="boom"), SubmitResult(True, 201))
    s, post, clock = _sender(post)
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    _decoded(s, 1)
    await _flush(s, clock)
    assert len(post.calls) == 2 and s.status()["sent"] == 1 and s.status()["retries"] == 1

    post2 = _Post(SubmitResult(False, 400, error="bad"), SubmitResult(False, 400, error="bad"))
    s, post2, clock = _sender(post2)
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    _decoded(s, 1)
    await _flush(s, clock)
    assert len(post2.calls) == 2
    st = s.status()
    assert st["sent"] == 0 and st["dropped_batch_error"] == 1 and st["last_error"] == "400: bad"


async def test_a_404_is_not_retried():
    s, post, clock = _sender(_Post(SubmitResult(False, 404, error="no such observation")))
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    _decoded(s, 1)
    await _flush(s, clock)
    assert len(post.calls) == 1 and s.status()["dropped_batch_error"] == 1


async def test_the_queue_cap_drops_the_oldest_first():
    s, post, clock = _sender(ZMS_ANNOTATION_QUEUE_MAX=3)
    for i in range(5):
        _decoded(s, i)
    assert s.status()["pending"] == 3 and s.status()["dropped_queue_full"] == 2
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    await _flush(s, clock)
    assert _sent_ids(post) == ["b2", "b3", "b4"]


async def test_a_burst_no_window_covers_is_dropped_after_a_minute():
    s, post, clock = _sender()
    _decoded(s, 1)
    clock.t += 61.0
    s.tick()
    assert s.status()["dropped_no_window"] == 1 and s.status()["pending"] == 0


async def test_a_window_at_another_tuning_does_not_take_the_burst():
    s, post, clock = _sender()
    w = s.window_closed(T0, 1.0, 2437e6)
    s.window_result(w, _accepted())
    _decoded(s, 1)
    await _flush(s, clock)
    assert post.calls == [] and s.status()["pending"] == 1


# -- time-series metric target --


def test_an_annotation_has_no_metric_target_by_default():
    att = attribution_object(enabled=False, decoders=None, status="disabled")
    assert "metrics" not in burst_annotation(_burst(1), att)


def test_a_metric_id_adds_one_metric_target():
    att = attribution_object(enabled=False, decoders=None, status="disabled")
    ann = burst_annotation(_burst(1), att, metric_id="m-1")
    assert ann["metrics"] == [{"metric_id": "m-1"}]


async def test_the_sender_targets_the_configured_metric_read_at_each_flush():
    s, post, clock = _sender(ZMS_ANNOTATION_METRIC_ID="m-1")
    w = s.window_closed(T0, 1.0, CENTER)
    s.window_result(w, _accepted())
    _decoded(s, 1)
    await _flush(s, clock)
    s._s.ZMS_ANNOTATION_METRIC_ID = None
    _decoded(s, 2)
    await _flush(s, clock)
    first, second = (anns[0] for _, anns in post.calls)
    assert first["metrics"] == [{"metric_id": "m-1"}]
    assert "metrics" not in second


def test_every_metric_property_is_in_a_decoded_bursts_value():
    """The metric's required fields are always there, and every property can
    be found where OpenZMS's generic mapper looks (value, depth first)."""
    att = attribution_object(
        enabled=True,
        decoders=DECODERS,
        status="decoded",
        result=_result("b1", "decoded", "SilverSpring-Mesh"),
    )
    value = burst_annotation(_burst(1), att)["value"]
    found = {**value, **value["attribution"]}
    for prop in BURST_METRIC_SCHEMA["properties"]:
        assert found.get(prop) is not None, prop
    assert set(BURST_METRIC_SCHEMA["required"]) <= set(value)
