"""The fleet's sensor list: found on mDNS or added by address, kept in fleet.json.

A sensor's ``id`` is its hostname, from its ``/api/identity``; a sensor found
both ways is one entry. Each sensor keeps the colour slot it was given when
first added, so its colour never changes when others come or go.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
import threading
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

# The categorical palette, dark-surface steps (the charts draw on a dark
# canvas in both themes). Fixed order; validated on #1a1a2e with the dataviz
# palette checker: worst adjacent colour-blind delta E 8.4, normal 19.3,
# all >= 3:1 contrast. A seventh sensor and later reuse the palette from the
# start, told apart by the legend and labels.
PALETTE = ("#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#008300")

DEFAULT_PORT = 80


@dataclass
class Sensor:
    id: str
    address: str
    port: int = DEFAULT_PORT
    label: str = ""
    slot: int = 0
    enabled: bool = True
    # How it got here: "mdns", "manual" or "self". A manual entry is kept even
    # when mDNS also sees it, so removing it from mDNS does not drop it. "self"
    # is the fleet master's own sensor: pinned to the address the master gave
    # it, never moved by mDNS or a manual add, and never removed.
    source: str = "manual"
    # Other addresses mDNS advertised for it (tried if the main one fails).
    alt_addresses: list[str] = field(default_factory=list)

    @property
    def colour(self) -> str:
        return PALETTE[self.slot % len(PALETTE)]

    @property
    def base_url(self) -> str:
        host = f"[{self.address}]" if ":" in self.address else self.address
        return f"http://{host}" if self.port == 80 else f"http://{host}:{self.port}"

    def public(self) -> dict[str, Any]:
        d = asdict(self)
        d["colour"] = self.colour
        d["base_url"] = self.base_url
        d["label"] = self.label or self.id
        return d


def parse_address(text: str) -> tuple[str, int]:
    """``host``, ``host:port`` or ``http://host:port`` -> (host, port)."""
    t = text.strip()
    for prefix in ("http://", "https://"):
        if t.startswith(prefix):
            t = t[len(prefix) :]
    t = t.rstrip("/")
    if not t or "/" in t:
        raise ValueError(f"not an address: {text!r}")
    if t.startswith("["):  # [v6]:port
        host, _, rest = t[1:].partition("]")
        port = int(rest[1:]) if rest.startswith(":") else DEFAULT_PORT
    elif t.count(":") == 1:
        host, _, p = t.partition(":")
        port = int(p)
    else:
        host, port = t, DEFAULT_PORT
    if not host or not 0 < port < 65536:
        raise ValueError(f"not an address: {text!r}")
    return host, port


class Registry:
    """The sensor list, saved to ``path`` on every change."""

    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = threading.Lock()
        self._sensors: dict[str, Sensor] = {}
        self._load()

    def _load(self) -> None:
        try:
            raw = json.loads(self._path.read_text())
        except FileNotFoundError:
            return
        except (OSError, ValueError):
            logger.exception("Could not read %s; starting with no sensors", self._path)
            return
        for item in raw.get("sensors", []):
            try:
                s = Sensor(**item)
            except TypeError:
                logger.warning("Skipping a bad sensor entry in %s: %r", self._path, item)
                continue
            self._sensors[s.id] = s

    def _save_locked(self) -> None:
        data = {"sensors": [asdict(s) for s in self._sensors.values()]}
        self._path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self._path.parent, prefix=".fleet-", suffix=".json")
        try:
            with os.fdopen(fd, "w") as f:
                json.dump(data, f, indent=2)
            os.replace(tmp, self._path)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise

    def _next_slot_locked(self) -> int:
        used = {s.slot for s in self._sensors.values()}
        slot = 0
        while slot in used:
            slot += 1
        return slot

    def all(self) -> list[Sensor]:
        """Every sensor, in colour-slot order (the order they were added)."""
        with self._lock:
            return sorted(self._sensors.values(), key=lambda s: s.slot)

    def get(self, sensor_id: str) -> Sensor | None:
        with self._lock:
            return self._sensors.get(sensor_id)

    def add(self, sensor_id: str, address: str, port: int, *, source: str) -> Sensor:
        """Add a sensor, or update the address of the one with this id."""
        with self._lock:
            s = self._sensors.get(sensor_id)
            if s is None:
                s = Sensor(sensor_id, address, port, slot=self._next_slot_locked(), source=source)
                self._sensors[sensor_id] = s
                logger.info("Fleet: added %s at %s:%d (%s)", sensor_id, address, port, source)
            elif s.source != "self":
                s.address, s.port = address, port
                if source == "manual":
                    s.source = "manual"
            self._save_locked()
            return s

    def use_address(self, sensor_id: str, address: str) -> Sensor | None:
        """Make one of a sensor's known addresses its main one, keeping the
        others (including the old main) as alternatives."""
        with self._lock:
            s = self._sensors.get(sensor_id)
            if s is None or s.address == address:
                return s
            known = [s.address, *s.alt_addresses]
            s.address = address
            s.alt_addresses = [a for a in known if a != address]
            self._save_locked()
            logger.info("Fleet: %s now at %s", sensor_id, address)
            return s

    def seen_on_mdns(self, sensor_id: str, addresses: list[str], port: int) -> Sensor:
        """Record an mDNS sighting; ``addresses`` best first (the caller ranks
        them). An mDNS sensor takes the best one; a manual sensor keeps the
        address it was added with."""
        with self._lock:
            s = self._sensors.get(sensor_id)
            if s is None:
                s = Sensor(
                    sensor_id,
                    addresses[0],
                    port,
                    slot=self._next_slot_locked(),
                    source="mdns",
                )
                self._sensors[sensor_id] = s
                logger.info("Fleet: found %s on mDNS at %s:%d", sensor_id, addresses[0], port)
            elif s.source == "self":
                return s  # pinned; its LAN addresses are never tried instead
            elif s.source == "mdns":
                s.address, s.port = addresses[0], port
            s.alt_addresses = [a for a in addresses if a != s.address]
            self._save_locked()
            return s

    def update(
        self, sensor_id: str, *, label: str | None = None, enabled: bool | None = None
    ) -> Sensor | None:
        with self._lock:
            s = self._sensors.get(sensor_id)
            if s is None:
                return None
            if label is not None:
                s.label = label.strip()
            if enabled is not None:
                s.enabled = enabled
            self._save_locked()
            return s

    def set_self(self, sensor_id: str, address: str, port: int) -> Sensor:
        """Pin the master's own sensor. An entry with this id (from an older
        state dir, found on mDNS or added by hand) keeps its slot and colour;
        any other ``self`` entry becomes ``manual``, except one at the same
        address and port (the master's hostname changed): that one is the
        same sensor, so it is dropped and a new id takes over its slot."""
        with self._lock:
            inherited_slot: int | None = None
            for other in list(self._sensors.values()):
                if other.source != "self" or other.id == sensor_id:
                    continue
                if (other.address, other.port) == (address, port):
                    del self._sensors[other.id]
                    inherited_slot = other.slot
                    logger.info(
                        "Fleet: %s (at %s:%d) is this master's own sensor under its old"
                        " name; replaced by %s",
                        other.id,
                        other.address,
                        other.port,
                        sensor_id,
                    )
                    continue
                other.source = "manual"
                logger.info(
                    "Fleet: %s (at %s:%d) is no longer this master's own sensor; demoted to manual",
                    other.id,
                    other.address,
                    other.port,
                )
            s = self._sensors.get(sensor_id)
            if s is None:
                slot = inherited_slot if inherited_slot is not None else self._next_slot_locked()
                s = Sensor(sensor_id, address, port, slot=slot)
                self._sensors[sensor_id] = s
            s.address, s.port, s.source, s.alt_addresses = address, port, "self", []
            self._save_locked()
            logger.info("Fleet: %s is this master's own sensor, at %s:%d", sensor_id, address, port)
            return s

    def clear_self(self) -> None:
        """Make every ``self`` entry ``manual`` (keeping its slot), for a fleet
        started without its own sensor."""
        with self._lock:
            pinned = [s for s in self._sensors.values() if s.source == "self"]
            if not pinned:
                return
            for s in pinned:
                s.source = "manual"
            self._save_locked()

    def remove(self, sensor_id: str) -> bool:
        """Drop a sensor. False when there is none, or when it is ``self``
        (``get`` tells the two apart)."""
        with self._lock:
            s = self._sensors.get(sensor_id)
            if s is None or s.source == "self":
                return False
            del self._sensors[sensor_id]
            self._save_locked()
            return True
