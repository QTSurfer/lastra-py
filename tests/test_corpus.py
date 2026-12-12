"""The shared corpus (written by lastra-java) read against its manifest.

Every file is decoded with this library's reader and compared with what the manifest says it
holds; the scenarios a second writer must reproduce byte for byte are rebuilt with this
library's writer and compared with the committed bytes.
"""

from __future__ import annotations

import hashlib

import pytest

from lastra import LastraReader

from ._conformance import assert_conforms
from ._corpus import (
    build_with_writer,
    column_values,
    file_bytes,
    hash_values,
    load_scenarios,
    scenario_names,
)

SCENARIOS = load_scenarios()


def _by_name(name):
    return next(s for s in SCENARIOS if s["name"] == name)


def test_the_manifest_lists_the_scenarios_the_readme_promises() -> None:
    names = {s["name"] for s in SCENARIOS}
    for expected in (
        "flat-series", "row-groups", "events-row-groups", "zero-rows", "events-declared-no-rows",
        "unsorted-timestamps", "no-long-column", "metadata", "nanosecond-timestamps",
        "extreme-values", "legacy-flat-trailer4", "legacy-row-groups-trailer4",
        "old-writer-events-row-groups", "old-writer-zero-rows", "reserved-bits-set",
    ):
        assert expected in names


@pytest.mark.parametrize("name", scenario_names())
def test_file_matches_the_size_and_hash_in_the_manifest(name: str) -> None:
    sc = _by_name(name)
    data = file_bytes(sc)
    if sc["sha256"] is not None:
        assert len(data) == sc["bytes"]
        assert hashlib.sha256(data).hexdigest() == sc["sha256"]


@pytest.mark.parametrize("name", scenario_names())
def test_generators_reproduce_the_hashes_in_the_manifest(name: str) -> None:
    sc = _by_name(name)
    for c in sc["series"]:
        values = column_values(c, 0, int(sc["seriesRows"]))
        assert hash_values(c["type"], values) == c["sha256"], c["name"]
    for c in sc["events"]:
        values = column_values(c, 0, int(sc["eventsRows"]))
        assert hash_values(c["type"], values) == c["sha256"], c["name"]


@pytest.mark.parametrize("name", scenario_names())
def test_reader_decodes_the_file_as_the_manifest_says(name: str) -> None:
    sc = _by_name(name)
    r = LastraReader.from_bytes(file_bytes(sc))

    assert r.flags == sc["flags"]
    assert r.has_checksums
    assert r.series_row_count == int(sc["seriesRows"])
    assert r.events_row_count == int(sc["eventsRows"])

    for label, actual, expected in (
        ("series", r.series_columns, sc["series"]),
        ("events", r.event_columns, sc["events"]),
    ):
        assert len(actual) == len(expected), f"{label} column count"
        for a, e in zip(actual, expected):
            assert a.name == e["name"]
            assert a.data_type.name == e["type"], a.name
            assert a.codec.name == e["codec"], a.name
            assert list(a.metadata.items()) == list(e["metadata"].items()), a.name

    for c in sc["series"]:
        reader = {"LONG": r.read_series_long, "DOUBLE": r.read_series_double}.get(
            c["type"], r.read_series_binary
        )
        assert hash_values(c["type"], reader(c["name"])) == c["sha256"], f"series {c['name']}"
    for c in sc["events"]:
        reader = {"LONG": r.read_event_long, "DOUBLE": r.read_event_double}.get(
            c["type"], r.read_event_binary
        )
        assert hash_values(c["type"], reader(c["name"])) == c["sha256"], f"event {c['name']}"

    groups = sc["rowGroups"]
    if groups:
        assert r.row_group_count == len(groups)
        stats = r.row_group_stats
        assert [(s.row_count, s.ts_min, s.ts_max) for s in stats] == [
            (int(g["rows"]), int(g["tsMin"]), int(g["tsMax"])) for g in groups
        ]
    else:
        assert r.row_group_stats == []
        assert r.row_group_count == 1


@pytest.mark.parametrize(
    "name", [s["name"] for s in SCENARIOS if s["derivedFrom"] is None]
)
def test_files_the_java_writer_made_follow_the_document(name: str) -> None:
    sc = _by_name(name)
    data = file_bytes(sc)
    r = LastraReader.from_bytes(data)

    def group_values(g: int, c: int):
        return [int(v) for v in r.read_row_group_long(g, sc["series"][c]["name"])]

    assert_conforms(data, group_values)


@pytest.mark.parametrize(
    "name", [s["name"] for s in SCENARIOS if s["byteExact"]]
)
def test_this_writer_reproduces_the_bytes_of_the_java_writer(name: str) -> None:
    sc = _by_name(name)
    assert build_with_writer(sc) == file_bytes(sc)


@pytest.mark.parametrize(
    "name", [s["name"] for s in SCENARIOS if not s["byteExact"] and s["derivedFrom"] is None]
)
def test_codecs_without_a_byte_exact_form_still_round_trip_through_this_writer(name: str) -> None:
    sc = _by_name(name)
    rebuilt = build_with_writer(sc)
    r = LastraReader.from_bytes(rebuilt)
    for c in sc["series"]:
        reader = {"LONG": r.read_series_long, "DOUBLE": r.read_series_double}.get(
            c["type"], r.read_series_binary
        )
        assert hash_values(c["type"], reader(c["name"])) == c["sha256"], c["name"]


def test_the_old_writer_footer_reads_with_no_event_checksum_to_verify() -> None:
    sc = _by_name("old-writer-events-row-groups")
    assert sc["eventChecksumsVerifiable"] is False
    r = LastraReader.from_bytes(file_bytes(sc))
    assert r.events_row_count == 7
    assert len(r.read_event_long("ts")) == 7
