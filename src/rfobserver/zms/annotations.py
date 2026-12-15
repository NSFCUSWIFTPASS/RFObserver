"""Burst annotations on OpenZMS observations.

Every burst detected while annotations are on that one of the
``ZMS_ANNOTATION_DECODERS`` decoders recognised goes to OpenZMS once, as a
native annotation on the observation of the averaged window it started in.
A burst waits for its attribution outcome (or the attribution timeout); the
rest are counted as filtered and not sent.
Bursts are batched per observation: one POST when ``ZMS_ANNOTATION_BATCH`` of
an observation's bursts are ready, or ``ZMS_ANNOTATION_FLUSH_SEC`` after the
first one became ready. With ``ZMS_ANNOTATION_METRIC_ID`` set, each annotation
also targets that OpenZMS metric, so OpenZMS stores it as a time-series Value.
Everything here runs on the event loop.
Design: docs/superpowers/specs/2026-10-20-zms-burst-annotations-design.md
"""

from __future__ import annotations

import asyncio
import collections
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from rfobserver.pipeline.attribution import model_decoder, parse_decoders

if TYPE_CHECKING:
    from rfobserver.models import BurstFingerprint
    from rfobserver.pipeline.attribution import AttributionResult
    from rfobserver.zms.client import SubmitResult

logger = logging.getLogger(__name__)

ANNOTATION_TYPE = "rfobs-burst"
VALUE_SCHEMA = "rfobs-burst/v1"

# Schema of the OpenZMS metric bursts are mapped into (ZMS_ANNOTATION_METRIC_ID).
# OpenZMS's generic mapper fills each property from the first key of that name
# in the annotation's value, depth first, so "model" comes from
# value.attribution.model. Only fields every sent burst carries are required:
# one burst failing the schema fails its whole batch.
BURST_METRIC_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": ["center_freq_hz", "bandwidth_hz", "peak_power_db", "duration_ms"],
    "properties": {
        "center_freq_hz": {"type": "number"},
        "peak_freq_hz": {"type": "number"},
        "bandwidth_hz": {"type": "number"},
        "peak_power_db": {"type": "number"},
        "peak_snr_db": {"type": "number"},
        "duration_ms": {"type": "number"},
        "model": {"type": "string"},
        "burst_id": {"type": "string"},
    },
}

# A window is forgotten this long after it closes; a burst no window has
# covered this long after its detection is dropped.
WINDOW_TTL_SEC = 60.0
# A rejected or failed batch is retried once after this long.
RETRY_DELAY_SEC = 5.0
# How often timeouts, expiries and due batches are checked.
TICK_SEC = 0.1
# Batch POSTs in flight at once.
MAX_IN_FLIGHT = 4

# rtl_433 bookkeeping keys left out of an annotation's decoded ``fields``.
_BOOKKEEPING = frozenset(
    {
        "time",
        "model",
        "count",
        "num_rows",
        "rows",
        "codes",
        "mod",
        "rssi",
        "snr",
        "noise",
        "protocol",
        "mic",
    }
)

Post = Callable[[str, list[dict[str, Any]]], Awaitable["SubmitResult"]]


def _utc(t: datetime) -> datetime:
    return t if t.tzinfo is not None else t.replace(tzinfo=timezone.utc)


def decoded_fields(frame: dict[str, Any]) -> dict[str, Any]:
    """A decoded frame without rtl_433's bookkeeping keys."""
    return {k: v for k, v in frame.items() if k not in _BOOKKEEPING and not k.startswith("freq")}


def attribution_object(
    *,
    enabled: bool,
    decoders: list[str] | None,
    status: str,
    reason: str | None = None,
    result: AttributionResult | None = None,
) -> dict[str, Any]:
    """The annotation's ``attribution`` object; every key is always present."""
    obj: dict[str, Any] = {
        "enabled": enabled,
        "status": status,
        "reason": None,
        "decoders": None,
        "attempted_at": None,
        "model": None,
        "protocol_id": None,
        "frames": None,
        "fields": None,
    }
    if not enabled:
        obj["status"] = "disabled"
        return obj
    obj["reason"] = reason
    obj["decoders"] = decoders
    if result is not None and status in ("decoded", "not_decoded"):
        try:
            parsed = json.loads(result.attribution) if result.attribution else {}
        except ValueError:
            parsed = {}
        obj["attempted_at"] = parsed.get("at")
        if status == "decoded":
            frames = parsed.get("frames") or []
            obj["model"] = result.model
            obj["protocol_id"] = result.protocol_id
            obj["frames"] = len(frames)
            obj["fields"] = decoded_fields(frames[0]) if frames else {}
    return obj


def burst_annotation(
    burst: BurstFingerprint, attribution: dict[str, Any], *, metric_id: str | None = None
) -> dict[str, Any]:
    """One burst as a native OpenZMS annotation; with ``metric_id``, OpenZMS
    also maps it to a time-series Value of that metric."""
    half = burst.bandwidth_hz / 2.0
    name = attribution.get("model") if attribution.get("status") == "decoded" else None
    ann: dict[str, Any] = {
        "type": ANNOTATION_TYPE,
        "name": name or "burst",
        "min_freq": int(round(burst.center_freq_hz - half)),
        "max_freq": int(round(burst.center_freq_hz + half)),
        "value": {
            "schema": VALUE_SCHEMA,
            "burst_id": burst.burst_id,
            "start": _utc(burst.start_time).isoformat(),
            "stop": _utc(burst.stop_time).isoformat(),
            "duration_ms": burst.duration_ms,
            "center_freq_hz": burst.center_freq_hz,
            "bandwidth_hz": burst.bandwidth_hz,
            "peak_freq_hz": burst.peak_freq_hz,
            "peak_power_db": burst.peak_power_db,
            "peak_snr_db": burst.peak_snr_db,
            "attribution": attribution,
        },
    }
    if metric_id:
        ann["metrics"] = [{"metric_id": metric_id}]
    return ann


@dataclass(eq=False)
class Window:
    """An averaged window whose observation was (or is being) submitted."""

    start: datetime
    end: datetime
    center_hz: float
    closed_at: float
    state: str = "pending"  # pending | accepted | rejected
    observation_id: str | None = None
    # Final bursts waiting for this window's result.
    waiting: list[_Burst] = field(default_factory=list)


@dataclass(eq=False)
class _Burst:
    burst: BurstFingerprint
    center_hz: float
    detected_at: float
    enabled: bool
    decoders: list[str] | None
    attribution: dict[str, Any] | None = None  # set once final
    window: Window | None = None
    gone: bool = False  # sent or dropped

    @property
    def final(self) -> bool:
        return self.attribution is not None


@dataclass
class _Ready:
    since: float
    bursts: list[_Burst] = field(default_factory=list)


class AnnotationSender:
    """Matches bursts to their window's observation and posts them in batches.

    ``settings`` is read on every use, so the Config page's changes apply
    without a restart. ``post`` creates annotations on one observation.
    """

    def __init__(
        self,
        settings: Any,
        post: Post,
        *,
        clock: Callable[[], float] = time.monotonic,
        retry_delay_sec: float = RETRY_DELAY_SEC,
    ) -> None:
        self._s = settings
        self._post = post
        self._clock = clock
        self._retry_delay = retry_delay_sec
        # Every burst not yet sent or dropped, oldest first.
        self._bursts: collections.OrderedDict[str, _Burst] = collections.OrderedDict()
        # Not final yet, in detection order (for the attribution timeout).
        self._awaiting: collections.deque[_Burst] = collections.deque()
        # No window covers them yet, in detection order.
        self._unmatched: collections.deque[_Burst] = collections.deque()
        # Outcomes that arrived before their burst did (the isolation thread
        # can report before the loop drains the burst), oldest first.
        self._early: collections.OrderedDict[str, tuple[float, str, str | None, Any]] = (
            collections.OrderedDict()
        )
        self._windows: collections.deque[Window] = collections.deque()
        self._ready: dict[str, _Ready] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._sem = asyncio.Semaphore(MAX_IN_FLIGHT)
        self._last_error: str | None = None
        self.counts: dict[str, int] = collections.defaultdict(int)

    # -- inputs (event loop) --

    def window_closed(self, start: datetime, duration_sec: float, center_hz: float) -> Window:
        """A window closed and its observation is being submitted."""
        start = _utc(start)
        w = Window(start, start + timedelta(seconds=duration_sec), center_hz, self._clock())
        self._windows.append(w)
        still: collections.deque[_Burst] = collections.deque()
        for b in self._unmatched:
            if b.gone:
                continue
            if self._covers(w, b):
                b.window = w
                self._advance(b)
            else:
                still.append(b)
        self._unmatched = still
        return w

    def window_result(self, window: Window, result: SubmitResult | None) -> None:
        """The window's observation was accepted (with its id) or not."""
        if result and result.id:
            window.state = "accepted"
            window.observation_id = result.id
        else:
            window.state = "rejected"
        waiting, window.waiting = window.waiting, []
        for b in waiting:
            self._advance(b)

    def burst_detected(
        self,
        burst: BurstFingerprint,
        center_hz: float,
        *,
        attribution_enabled: bool,
        decoders: list[str] | None,
    ) -> None:
        if burst.burst_id in self._bursts:
            return
        cap = max(1, int(self._s.ZMS_ANNOTATION_QUEUE_MAX))
        while len(self._bursts) >= cap:
            _, old = self._bursts.popitem(last=False)
            old.gone = True
            self.counts["dropped_queue_full"] += 1
        b = _Burst(
            burst,
            float(center_hz),
            self._clock(),
            attribution_enabled,
            sorted(decoders) if attribution_enabled and decoders is not None else None,
        )
        self._bursts[burst.burst_id] = b
        if not attribution_enabled:
            b.attribution = attribution_object(enabled=False, decoders=None, status="disabled")
        else:
            early = self._early.pop(burst.burst_id, None)
            if early is not None:
                _, status, reason, result = early
                self._finish(b, status, reason, result)
            else:
                self._awaiting.append(b)
        for w in reversed(self._windows):
            if self._covers(w, b):
                b.window = w
                break
        if b.window is None:
            self._unmatched.append(b)
        self._advance(b)

    def burst_outcome(self, burst_id: str, status: str, reason: str | None) -> None:
        """Isolation or attribution decided a burst will not be decoded."""
        self._outcome(burst_id, status, reason, None)

    def attribution_result(self, r: AttributionResult) -> None:
        """The decoders ran on a burst (decoded / not_decoded / failed)."""
        reason = "error" if r.outcome == "failed" else None
        self._outcome(r.item.burst_id, r.outcome, reason, r)

    # -- state --

    def _outcome(self, burst_id: str, status: str, reason: str | None, result: Any) -> None:
        b = self._bursts.get(burst_id)
        if b is None:
            if burst_id not in self._early:
                self._early[burst_id] = (self._clock(), status, reason, result)
                cap = max(1, int(self._s.ZMS_ANNOTATION_QUEUE_MAX))
                while len(self._early) > cap:
                    self._early.popitem(last=False)
            return
        if b.final:
            return  # the first outcome stands
        self._finish(b, status, reason, result)
        self._advance(b)

    def _finish(self, b: _Burst, status: str, reason: str | None, result: Any) -> None:
        b.attribution = attribution_object(
            enabled=True, decoders=b.decoders, status=status, reason=reason, result=result
        )

    @staticmethod
    def _covers(w: Window, b: _Burst) -> bool:
        if b.center_hz and w.center_hz and abs(b.center_hz - w.center_hz) >= 1.0:
            return False
        return w.start <= _utc(b.burst.start_time) < w.end

    def _wanted(self, b: _Burst) -> bool:
        """Only bursts a ZMS_ANNOTATION_DECODERS decoder recognised are sent."""
        a = b.attribution or {}
        if a.get("status") != "decoded":
            return False
        return model_decoder(a.get("model")) in parse_decoders(self._s.ZMS_ANNOTATION_DECODERS)

    def _advance(self, b: _Burst) -> None:
        """Move a final burst on as far as its window allows."""
        if b.gone or not b.final:
            return
        if not self._wanted(b):
            self._drop(b, "filtered")
            return
        if b.window is None:
            return
        w = b.window
        if w.state == "pending":
            w.waiting.append(b)
        elif w.state == "rejected" or w.observation_id is None:
            self._drop(b, "dropped_no_observation")
        else:
            ready = self._ready.get(w.observation_id)
            if ready is None:
                ready = self._ready[w.observation_id] = _Ready(self._clock())
            ready.bursts.append(b)
            if len(ready.bursts) >= self._batch():
                self._flush(w.observation_id)

    def _drop(self, b: _Burst, counter: str) -> None:
        b.gone = True
        self._bursts.pop(b.burst.burst_id, None)
        self.counts[counter] += 1

    def _batch(self) -> int:
        return max(1, int(self._s.ZMS_ANNOTATION_BATCH))

    # -- periodic work --

    def tick(self) -> None:
        """Time out attribution, expire windows and unmatched bursts, and
        send the batches that are due."""
        now = self._clock()
        timeout = float(self._s.ZMS_ATTRIBUTION_TIMEOUT_SEC)
        while self._awaiting and (
            self._awaiting[0].gone
            or self._awaiting[0].final
            or now - self._awaiting[0].detected_at >= timeout
        ):
            b = self._awaiting.popleft()
            if b.gone or b.final:
                continue
            self.counts["timeouts"] += 1
            self._finish(b, "failed", "timeout", None)
            self._advance(b)
        while self._unmatched and (
            self._unmatched[0].gone or now - self._unmatched[0].detected_at >= WINDOW_TTL_SEC
        ):
            b = self._unmatched.popleft()
            if not b.gone:
                self._drop(b, "dropped_no_window")
        while self._windows and now - self._windows[0].closed_at >= WINDOW_TTL_SEC:
            w = self._windows.popleft()
            for b in w.waiting:
                if not b.gone:
                    self._drop(b, "dropped_no_observation")
            w.waiting = []
        while self._early and now - next(iter(self._early.values()))[0] >= WINDOW_TTL_SEC:
            self._early.popitem(last=False)
        flush_sec = float(self._s.ZMS_ANNOTATION_FLUSH_SEC)
        for oid in [o for o, r in self._ready.items() if now - r.since >= flush_sec]:
            self._flush(oid)

    def _flush(self, observation_id: str) -> None:
        ready = self._ready.pop(observation_id, None)
        if ready is None:
            return
        live = [b for b in ready.bursts if not b.gone]
        n = self._batch()
        metric_id = self._s.ZMS_ANNOTATION_METRIC_ID
        for i in range(0, len(live), n):
            chunk = live[i : i + n]
            for b in chunk:
                b.gone = True
                self._bursts.pop(b.burst.burst_id, None)
            anns = [
                burst_annotation(b.burst, b.attribution or {}, metric_id=metric_id) for b in chunk
            ]
            task = asyncio.create_task(self._send(observation_id, anns))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _send(self, observation_id: str, anns: list[dict[str, Any]]) -> None:
        for attempt in (0, 1):
            async with self._sem:
                try:
                    r = await self._post(observation_id, anns)
                    ok, status, error = bool(r), r.status, r.error
                except Exception as exc:
                    ok, status, error = False, None, str(exc) or type(exc).__name__
            if ok:
                self.counts["sent"] += len(anns)
                self.counts["batches"] += 1
                return
            self._last_error = f"{status if status is not None else 'no response'}: {error}"
            if status == 404 or attempt == 1:
                logger.warning(
                    "ZMS annotations: dropped %d for observation %s (%s)",
                    len(anns),
                    observation_id,
                    self._last_error,
                )
                break
            self.counts["retries"] += 1
            await asyncio.sleep(self._retry_delay)
        self.counts["dropped_batch_error"] += len(anns)

    async def run(self) -> None:
        """Tick until cancelled; in-flight POSTs are cancelled with it."""
        try:
            while True:
                await asyncio.sleep(TICK_SEC)
                try:
                    self.tick()
                except Exception:
                    logger.exception("ZMS annotation tick failed")
        finally:
            for t in list(self._tasks):
                t.cancel()

    def status(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            k: self.counts.get(k, 0)
            for k in (
                "sent",
                "batches",
                "retries",
                "timeouts",
                "filtered",
                "dropped_no_observation",
                "dropped_no_window",
                "dropped_batch_error",
                "dropped_queue_full",
            )
        }
        out["pending"] = len(self._bursts)
        out["last_error"] = self._last_error
        return out
