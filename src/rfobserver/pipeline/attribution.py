"""rtl_433 per-burst attribution: discovery, decode of a channelized .cs16 blob,
a bounded drop-strongest queue, and the async worker that drains + merges. The
decode step is synchronous (subprocess); the worker calls it off the event loop.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import subprocess
import tempfile
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from rfobserver.processing.rfid import classify_rfid_reader
from rfobserver.processing.ssm import decode_ssm
from rfobserver.processing.tone import classify_tone

if TYPE_CHECKING:
    from pathlib import Path

logger = logging.getLogger(__name__)

_KNOWN_BUILD = os.path.expanduser("~/rtl_433_build/build/src/rtl_433")

# Decoders that can be switched on and off one at a time (ATTRIBUTION_DECODERS):
# our SSM decoder, the UHF RFID reader and tone classifiers, rtl_433's SilverSpring-Mesh
# protocol (-R 383), the ssnmesh-like flex decoder (-X), and rtl_433's default
# set run on narrow bursts.
ALL_DECODERS = ("ssm", "rfid", "tone", "silverspring", "ssnmesh", "rtl433")


def parse_decoders(value: str) -> frozenset[str]:
    """The enabled decoders in a comma-separated list; unknown names are ignored."""
    names = (part.strip().lower() for part in value.split(","))
    return frozenset(n for n in names if n in ALL_DECODERS)


def enabled_decoders(settings: Any) -> frozenset[str]:
    """The decoders attribution runs: ATTRIBUTION_DECODERS, less the tone check
    while the tone detector is on (it finds and labels tones itself, and the
    per-burst check almost never matches)."""
    names = parse_decoders(settings.ATTRIBUTION_DECODERS)
    if getattr(settings, "TONE_DETECTOR_ENABLED", False):
        names -= {"tone"}
    return names


def _pass_decoder(extra: list[str]) -> str:
    """Which decoder an rtl_433 pass (its argument list) belongs to."""
    if "-X" in extra:
        return "ssnmesh"
    if "-R" in extra:
        return "silverspring"
    return "rtl433"


def _model_decoder(model: str | None) -> str:
    """Which decoder a decoded model name belongs to."""
    return {
        "SSM": "ssm",
        "RFID-Reader": "rfid",
        "Tone": "tone",
        "SilverSpring-Mesh": "silverspring",
        "ssnmesh-like": "ssnmesh",
    }.get(model or "", "rtl433")


def _enabled_frames(frames: Iterable[dict], enabled: frozenset[str]) -> list[dict]:
    return [f for f in frames if _model_decoder(f.get("model")) in enabled]


def find_rtl433(override: str | None = None) -> str | None:
    """Locate rtl_433: explicit override, $RTL433, the known build path, PATH."""
    for cand in (override, os.environ.get("RTL433"), _KNOWN_BUILD, shutil.which("rtl_433")):
        if cand and os.path.exists(cand):
            return cand
    return None


def decode_cs16(
    rtl_path: str,
    cs16_bytes: bytes,
    target_rate_hz: int,
    passes: list[list[str]],
    timeout_sec: float = 5.0,
) -> list[dict]:
    """Run rtl_433 over the .cs16 blob, one pass at a time, returning the first
    pass that decodes anything. Empty list if nothing decodes."""
    with tempfile.NamedTemporaryFile(suffix=".cs16", delete=True) as tf:
        tf.write(cs16_bytes)
        tf.flush()
        for extra in passes:
            cmd = [rtl_path, "-s", f"{target_rate_hz}", "-F", "json", *extra, "-r", tf.name]
            try:
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_sec)
            except subprocess.TimeoutExpired:
                logger.warning("rtl_433 timed out after %.0fs", timeout_sec)
                continue
            frames = [
                json.loads(line)
                for line in proc.stdout.splitlines()
                if line.strip().startswith("{")
            ]
            if frames:
                return frames
    return []


@dataclass
class AttributionItem:
    burst_id: str
    cs16: bytes
    target_rate_hz: int
    passes: list[list[str]]
    power_db: float
    # Burst context carried through to a sink (e.g. freq_hz, start_time_ms,
    # stop_time_ms, freq_low_hz, freq_high_hz, snr_db). Decoding uses only
    # freq_hz (the RFID classifier's carrier frequency and channel).
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass
class AttributionResult:
    item: AttributionItem
    model: str | None
    protocol_id: int | None
    attribution: str  # JSON: decoded frames, or the attempted-not-decoded marker
    outcome: str  # "decoded" | "not_decoded" | "failed"


Sink = Callable[[AttributionResult], Awaitable[None]]

# Per-burst outcome report: (burst_id, status, reason). Statuses and reasons are
# the annotation spec's (docs/superpowers/specs/2026-10-20-zms-burst-annotations-design.md):
# "not_attempted" with below_snr / copy / rate_limited / queue_full / iq_expired
# / error / no_decoder, or "failed" with error. Decoded and not-decoded bursts
# come from the AttributionResult itself. Must be safe to call from any thread.
BurstOutcome = Callable[[str, str, "str | None"], None]


class DbSink:
    """Merge a result onto its detections row. The row is normally inserted
    within the same drain as the burst was detected; if it is not there yet,
    retry once after ``retry_delay_sec``. The retry runs as its own task so it
    never holds up the decodes queued behind it; ``aclose`` (called when the
    worker stops) waits for pending retries, bounded, then cancels the rest."""

    def __init__(self, database: Any, retry_delay_sec: float = 2.0) -> None:
        self._db = database
        self._delay = retry_delay_sec
        # Strong references: the loop keeps only weak ones to tasks.
        self.pending: set[asyncio.Task[None]] = set()

    async def __call__(self, r: AttributionResult) -> None:
        kw = {
            "burst_id": r.item.burst_id,
            "model": r.model,
            "protocol_id": r.protocol_id,
            "attribution": r.attribution,
        }
        if await self._db.update_detection_attribution(**kw) == 0:
            task = asyncio.create_task(self._retry(kw))
            self.pending.add(task)
            task.add_done_callback(self.pending.discard)

    async def _retry(self, kw: dict[str, Any]) -> None:
        await asyncio.sleep(self._delay)
        try:
            if await self._db.update_detection_attribution(**kw) == 0:
                logger.debug("attribution: no detection row for burst %s", kw["burst_id"])
        except Exception:
            logger.exception("attribution: retry failed for burst %s", kw["burst_id"])

    async def aclose(self) -> None:
        """Let pending retries finish (a replay stops right after its last
        decode, before the rows those retries wait for would be updated), but
        for no longer than one retry delay plus a second; cancel the rest."""
        tasks = list(self.pending)
        if not tasks:
            return
        _, late = await asyncio.wait(tasks, timeout=self._delay + 1.0)
        for t in late:
            t.cancel()
        await asyncio.gather(*late, return_exceptions=True)
        self.pending.clear()


def db_sink(database: Any, retry_delay_sec: float = 2.0) -> DbSink:
    """The live sink: results onto the detections row (see DbSink)."""
    return DbSink(database, retry_delay_sec)


class ReplayFileSink:
    """Replay results never touch the DB: one JSON line per result."""

    def __init__(self, path: Path) -> None:
        self.path = path

    async def __call__(self, r: AttributionResult) -> None:
        row = {
            "burst_id": r.item.burst_id,
            **r.item.meta,
            "model": r.model,
            "protocol_id": r.protocol_id,
            "outcome": r.outcome,
            "attribution": json.loads(r.attribution) if r.attribution else None,
        }

        def append() -> None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.path, "a") as fh:
                fh.write(json.dumps(row) + "\n")

        await asyncio.to_thread(append)


class StrongestQueue:
    """Bounded queue that keeps the strongest items. On overflow the weakest
    (lowest power_db) is evicted; get() returns the strongest first. The live
    producer never blocks - put_nowait always returns immediately."""

    def __init__(self, maxsize: int, on_evict: Callable[[str], None] | None = None) -> None:
        self._maxsize = maxsize
        self._items: list[AttributionItem] = []
        self._not_empty = asyncio.Event()
        self.dropped = 0
        # Called with the burst_id of every item dropped or evicted.
        self._on_evict = on_evict

    def _evicted(self, item: AttributionItem) -> None:
        self.dropped += 1
        if self._on_evict is not None:
            self._on_evict(item.burst_id)

    def qsize(self) -> int:
        return len(self._items)

    def put_nowait(self, item: AttributionItem) -> bool:
        if len(self._items) < self._maxsize:
            self._items.append(item)
            self._not_empty.set()
            return True
        weakest_idx = min(range(len(self._items)), key=lambda i: self._items[i].power_db)
        if item.power_db <= self._items[weakest_idx].power_db:
            self._evicted(item)
            return False
        self._evicted(self._items.pop(weakest_idx))
        self._items.append(item)
        self._not_empty.set()
        return True

    async def get(self) -> AttributionItem:
        while not self._items:
            self._not_empty.clear()
            await self._not_empty.wait()
        idx = max(range(len(self._items)), key=lambda i: self._items[i].power_db)
        item = self._items.pop(idx)
        if not self._items:
            self._not_empty.clear()
        return item


class AttributionWorker:
    """Drains the queue, decodes each burst off the event loop, and merges the
    result onto its detections row (three-state: decoded / attempted-not-decoded).

    ``decoders`` returns the enabled decoders; it is read for every burst, so a
    change on the Config page applies to the next one. A burst that no enabled
    decoder applies to is counted as skipped and its row is left alone. Without
    rtl_433 (``rtl_path`` None) only the SSM decoder runs."""

    def __init__(
        self,
        database: Any,
        rtl_path: str | None,
        queue: StrongestQueue | None = None,
        sinks: list[Sink] | None = None,
        on_outcome: Callable[[str], None] | None = None,
        decoders: Callable[[], frozenset[str]] | None = None,
        on_burst_outcome: BurstOutcome | None = None,
    ) -> None:
        self._db = database
        self._on_burst_outcome = on_burst_outcome
        self._rtl = rtl_path
        self._decoders = decoders or (lambda: frozenset(ALL_DECODERS))
        self.queue = queue if queue is not None else StrongestQueue(maxsize=64)
        self._sinks = sinks if sinks is not None else [db_sink(database)]
        self._on_outcome = on_outcome
        self._stop = False

    def stop(self) -> None:
        self._stop = True

    def _count(self, outcome: str) -> None:
        if self._on_outcome is not None:
            self._on_outcome(outcome)

    def _report(self, burst_id: str, status: str, reason: str) -> None:
        if self._on_burst_outcome is not None:
            self._on_burst_outcome(burst_id, status, reason)

    async def run(self) -> None:
        try:
            await self._drain()
        finally:
            # Runs on cancel too (the normal way the worker stops): a sink's
            # background work (the DB sink's pending retries) goes with it.
            for sink in self._sinks:
                aclose = getattr(sink, "aclose", None)
                if aclose is not None:
                    try:
                        await aclose()
                    except Exception:
                        logger.exception("attribution sink close failed")

    async def _drain(self) -> None:
        while not self._stop:
            item = await self.queue.get()
            now_iso = datetime.now(timezone.utc).isoformat()
            enabled = self._decoders()
            attempted = False
            # Our surrogate smart meters (SSM) send PSK, which rtl_433 cannot
            # demodulate: try their decoder first; a match is final.
            if "ssm" in enabled:
                attempted = True
                try:
                    ssm = await asyncio.to_thread(decode_ssm, item.cs16, item.target_rate_hz)
                except Exception:
                    logger.exception("ssm decode failed for burst %s", item.burst_id)
                    ssm = None
                if ssm is not None:
                    await self._emit(
                        AttributionResult(
                            item,
                            "SSM",
                            None,
                            json.dumps({"decoded": True, "at": now_iso, "frames": [ssm]}),
                            "decoded",
                        )
                    )
                    continue
            # A UHF RFID reader (a carrier with PIE dips) is not something
            # rtl_433 decodes: recognize it next; a match is final.
            if "rfid" in enabled:
                attempted = True
                try:
                    rfid = await asyncio.to_thread(
                        classify_rfid_reader,
                        item.cs16,
                        item.target_rate_hz,
                        item.meta.get("freq_hz"),
                    )
                except Exception:
                    logger.exception("rfid classify failed for burst %s", item.burst_id)
                    rfid = None
                if rfid is not None:
                    await self._emit(
                        AttributionResult(
                            item,
                            rfid["model"],
                            None,
                            json.dumps({"decoded": True, "at": now_iso, "frames": [rfid]}),
                            "decoded",
                        )
                    )
                    continue
            # An unmodulated carrier (a test tone, a stuck transmitter): after the
            # reader, which is a carrier too; a match is final.
            if "tone" in enabled:
                attempted = True
                try:
                    tone = await asyncio.to_thread(
                        classify_tone,
                        item.cs16,
                        item.target_rate_hz,
                        item.meta.get("freq_hz"),
                    )
                except Exception:
                    logger.exception("tone classify failed for burst %s", item.burst_id)
                    tone = None
                if tone is not None:
                    await self._emit(
                        AttributionResult(
                            item,
                            tone["model"],
                            None,
                            json.dumps({"decoded": True, "at": now_iso, "frames": [tone]}),
                            "decoded",
                        )
                    )
                    continue
            rtl = self._rtl
            passes = (
                [p for p in item.passes if _pass_decoder(p) in enabled] if rtl is not None else []
            )
            frames: list[dict] = []
            if rtl is not None and passes:
                attempted = True
                try:
                    frames = await asyncio.to_thread(
                        decode_cs16, rtl, item.cs16, item.target_rate_hz, passes
                    )
                except Exception:
                    logger.exception("rtl_433 decode failed for burst %s", item.burst_id)
                    self._count("failed")
                    self._report(item.burst_id, "failed", "error")
                    continue
                # rtl_433's default set can also decode a model switched off here.
                frames = _enabled_frames(frames, enabled)
            if not attempted:
                self._count("skipped")
                self._report(item.burst_id, "not_attempted", "no_decoder")
                continue
            if frames:
                model = frames[0].get("model")
                result = AttributionResult(
                    item,
                    model,
                    _protocol_id_for(model),
                    json.dumps({"decoded": True, "at": now_iso, "frames": frames}),
                    "decoded",
                )
            else:
                result = AttributionResult(
                    item,
                    None,
                    None,
                    json.dumps({"attempted": True, "decoded": False, "at": now_iso}),
                    "not_decoded",
                )
            await self._emit(result)

    async def _emit(self, result: AttributionResult) -> None:
        self._count(result.outcome)
        for sink in self._sinks:
            try:
                await sink(result)
            except Exception:
                logger.exception("attribution sink failed for burst %s", result.item.burst_id)


def _protocol_id_for(model: str | None) -> int | None:
    """Map a decoded model string to its rtl_433 protocol id where known."""
    if model == "SilverSpring-Mesh":
        return 383
    return None
