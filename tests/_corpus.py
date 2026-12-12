"""Helpers for the shared test corpus (``fixtures/corpus``).

The corpus is written by lastra-java and copied here unchanged. ``manifest.json`` says
what each file holds; this module rebuilds the column data from the manifest's generator
descriptions and hashes values the same way the Java side does, so the files can be checked
without trusting the reader that is being tested.
"""

from __future__ import annotations

import hashlib
import json
import struct
from pathlib import Path
from typing import Any

import numpy as np

from lastra import Codec, DataType, LastraWriter

CORPUS = Path(__file__).parent / "fixtures" / "corpus"


def load_scenarios() -> list[dict[str, Any]]:
    manifest = json.loads((CORPUS / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["format"] == "lastra-corpus" and manifest["manifestVersion"] == 1
    return manifest["scenarios"]


def scenario_names() -> list[str]:
    return [s["name"] for s in load_scenarios()]


def scenario(name: str) -> dict[str, Any]:
    for s in load_scenarios():
        if s["name"] == name:
            return s
    raise KeyError(name)


def file_bytes(sc: dict[str, Any]) -> bytes:
    return (CORPUS / sc["file"]).read_bytes()


# ---------------------------------------------------------------------------
# Generators (the kinds LastraCorpus.G knows)
# ---------------------------------------------------------------------------


def gen_longs(gen: dict[str, Any], start: int, n: int) -> np.ndarray:
    p = [int(x) for x in gen["p"]]
    idx = np.arange(start, start + n, dtype=np.int64)
    kind = gen["kind"]
    if kind == "seq":
        return p[0] + p[1] * idx
    if kind == "scramble":
        return p[0] + ((idx * p[2]) % p[3]) * p[1]
    if kind == "longs":
        return np.array(p[start : start + n], dtype=np.int64)
    raise ValueError(f"{kind} is not a LONG generator")


def gen_doubles(gen: dict[str, Any], start: int, n: int) -> np.ndarray:
    p = [int(x) for x in gen["p"]]
    kind = gen["kind"]
    if kind == "decimal":
        idx = np.arange(start, start + n, dtype=np.int64)
        return (p[0] + (idx * p[1]) % p[2]) / p[3]
    if kind == "doubleBits":
        return np.array(p[start : start + n], dtype=np.int64).view(np.float64)
    raise ValueError(f"{kind} is not a DOUBLE generator")


def gen_binary(gen: dict[str, Any], start: int, n: int) -> list[bytes | None]:
    p = [int(x) for x in gen["p"]]
    prefix = gen.get("prefix", "")
    out: list[bytes | None] = []
    for i in range(start, start + n):
        if p[0] > 0 and i % p[0] == p[1]:
            out.append(None)
        elif p[2] > 0 and i % p[2] == p[3]:
            out.append(b"")
        else:
            out.append(f"{prefix}{i}".encode())
    return out


def column_values(col: dict[str, Any], start: int, n: int) -> Any:
    if col["type"] == "LONG":
        return gen_longs(col["gen"], start, n)
    if col["type"] == "DOUBLE":
        return gen_doubles(col["gen"], start, n)
    return gen_binary(col["gen"], start, n)


# ---------------------------------------------------------------------------
# Canonical hash of decoded values
# ---------------------------------------------------------------------------


def hash_values(data_type: str, values: Any) -> str:
    h = hashlib.sha256()
    if data_type == "LONG":
        h.update(np.asarray(values, dtype="<i8").tobytes())
    elif data_type == "DOUBLE":
        h.update(np.asarray(values, dtype="<f8").tobytes())
    else:
        for v in values:
            h.update(struct.pack("<i", -1 if v is None else len(v)))
            if v is not None:
                h.update(v)
    return h.hexdigest()


# ---------------------------------------------------------------------------
# Rebuilding a scenario with this library's writer
# ---------------------------------------------------------------------------


def build_with_writer(sc: dict[str, Any]) -> bytes:
    w = LastraWriter(row_group_size=sc["rowGroupSize"])
    for c in sc["series"]:
        w.add_series_column(
            c["name"], DataType[c["type"]], Codec[c["codec"]], c["metadata"] or None
        )
    for c in sc["eventsDeclared"]:
        w.add_event_column(
            c["name"], DataType[c["type"]], Codec[c["codec"]], c["metadata"] or None
        )
    rows = int(sc["seriesRows"])
    if sc["series"]:
        done = 0
        for k in range(sc["chunks"]):
            n = rows - done if k == sc["chunks"] - 1 else rows // sc["chunks"]
            w.write_series(n, *[column_values(c, done, n) for c in sc["series"]])
            done += n
    if sc["writeEvents"] and sc["eventsDeclared"]:
        n = int(sc["eventsRows"])
        w.write_events(n, *[column_values(c, 0, n) for c in sc["eventsDeclared"]])
    return w.to_bytes()
