"""A damaged or hostile file must be answered with a ``ValueError``, never an ``IndexError``,
a NumPy error, a hang or an out-of-memory. Every corpus file is cut at many lengths, has each
header byte overwritten, and gets seeded random bit flips."""

from __future__ import annotations

import random
import zlib

import pytest

from lastra import LastraReader

from ._corpus import file_bytes, load_scenarios, scenario_names

MAX_ROWS = 100_000
SCENARIOS = {s["name"]: s for s in load_scenarios()}


def _read_everything(r: LastraReader) -> None:
    for c in r.series_columns:
        {"LONG": r.read_series_long, "DOUBLE": r.read_series_double}.get(
            c.data_type.name, r.read_series_binary
        )(c.name)
    for c in r.event_columns:
        {"LONG": r.read_event_long, "DOUBLE": r.read_event_double}.get(
            c.data_type.name, r.read_event_binary
        )(c.name)


def _attempt(name: str, what: str, data: bytes) -> None:
    try:
        _read_everything(LastraReader.from_bytes(data, max_rows=MAX_ROWS))
    except ValueError:
        pass  # a clean refusal
    except BaseException as exc:  # noqa: BLE001 - anything else is the bug being hunted
        pytest.fail(f"{name} ({what}): expected ValueError, got {type(exc).__name__}: {exc}")


@pytest.mark.parametrize("name", scenario_names())
def test_every_truncation_is_rejected_cleanly(name: str) -> None:
    data = file_bytes(SCENARIOS[name])
    for length in range(min(len(data), 400)):
        _attempt(name, f"cut at {length}", data[:length])
    for cut in range(1, min(80, len(data)) + 1):
        _attempt(name, f"cut {cut} from the end", data[: len(data) - cut])


@pytest.mark.parametrize("name", scenario_names())
def test_every_overwritten_header_byte_is_handled_cleanly(name: str) -> None:
    data = file_bytes(SCENARIOS[name])
    for i in range(min(22, len(data))):
        for value in (0x00, 0xFF) if len(data) > 100_000 else (0x00, 0x01, 0x7F, 0x80, 0xFF):
            copy = bytearray(data)
            copy[i] = value
            _attempt(name, f"header byte {i} = {value}", bytes(copy))


@pytest.mark.parametrize("name", scenario_names())
def test_random_bit_flips_are_handled_cleanly(name: str) -> None:
    sc = SCENARIOS[name]
    if sc["variant"] == "OLD_WRITER_EVENT_FOOTER":
        pytest.skip("event frames of the old footer have no checksum; truncation and header tests cover it")
    data = file_bytes(sc)
    rnd = random.Random(zlib.crc32(name.encode()))
    tries = 30 if len(data) > 100_000 else 200
    for k in range(tries):
        copy = bytearray(data)
        for _ in range(1 + rnd.randrange(3)):
            copy[rnd.randrange(len(copy))] ^= 1 << rnd.randrange(8)
        _attempt(name, f"random flips, try {k}", bytes(copy))
