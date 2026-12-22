"""A receiver that fails ends the pipeline run, so the supervisor restarts it."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

from tests.unit.test_recording_gaps import _proc

if TYPE_CHECKING:
    from pathlib import Path


async def test_run_raises_when_reading_the_radio_fails(tmp_path: Path) -> None:
    proc = _proc(tmp_path)

    def unplugged(*args: Any, **kwargs: Any) -> int:
        raise RuntimeError("usb error")

    proc._receiver.recv_chunk = unplugged  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="reading the radio failed") as failure:
        await asyncio.wait_for(proc.run(), timeout=20.0)
    assert str(failure.value.__cause__) == "usb error"
