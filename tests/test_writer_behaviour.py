"""What the writer promises beyond a plain round trip: the cases that used to produce files the
readers could not open, and the calls it now refuses up front. Mirrors lastra-java's
``LastraWriterBehaviourTest``."""

from __future__ import annotations

import random
import struct

import numpy as np
import pytest

from lastra import Codec, DataType, LastraReader, LastraWriter
from lastra.format import FLAG_HAS_CHECKSUMS, FLAG_HAS_FOOTER, FLAG_HAS_ROW_GROUPS

from ._conformance import assert_conforms


def ts(n: int, start: int = 0) -> np.ndarray:
    return start + 1000 * np.arange(n, dtype=np.int64)


def px(n: int) -> np.ndarray:
    return (6_500_000 + (np.arange(n) * 37) % 1000) / 100.0


def text(n: int, prefix: str) -> list[bytes]:
    return [f"{prefix}{i}".encode() for i in range(n)]


def group_values(reader: LastraReader, names: list[str]):
    return lambda g, c: [int(v) for v in reader.read_row_group_long(g, names[c])]


# --- Regressions: files the 0.8.1 to 0.8.6 Java writer produced wrongly -------------------------


def test_several_row_groups_with_events_read_back_with_every_checksum_verified() -> None:
    w = LastraWriter(row_group_size=1000)
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_series_column("px", DataType.DOUBLE, Codec.ALP)
    w.add_event_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_event_column("what", DataType.BINARY, Codec.VARLEN)
    w.write_series(2500, ts(2500, 1_700_000_000_000), px(2500))
    w.write_events(3, ts(3, 1_700_000_000_500), text(3, "e"))
    data = w.to_bytes()
    r = LastraReader.from_bytes(data)
    assert_conforms(data, group_values(r, ["ts", "px"]))
    assert r.row_group_count == 3
    assert list(r.read_event_long("ts")) == list(ts(3, 1_700_000_000_500))
    assert r.read_event_binary("what")[2] == b"e2"
    assert list(r.read_series_long("ts")) == list(ts(2500, 1_700_000_000_000))


def test_event_columns_without_events_leave_the_header_counts_at_zero() -> None:
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_event_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_event_column("type", DataType.BINARY, Codec.VARLEN)
    w.write_series(10, ts(10))
    data = w.to_bytes()
    flags, _series_rows, _series_cols, event_rows, event_cols = struct.unpack_from(
        "<HIIIH", data, 6
    )
    assert flags & 1 == 0
    assert (event_rows, event_cols) == (0, 0)
    assert_conforms(data)
    r = LastraReader.from_bytes(data)
    assert r.event_columns == [] and r.events_row_count == 0


def test_a_series_with_columns_and_no_rows_is_a_readable_file() -> None:
    w = LastraWriter()
    specs = [
        ("ts", DataType.LONG, Codec.DELTA_VARINT), ("px", DataType.DOUBLE, Codec.ALP),
        ("g", DataType.DOUBLE, Codec.GORILLA), ("p", DataType.DOUBLE, Codec.PONGO),
        ("raw", DataType.DOUBLE, Codec.RAW), ("rl", DataType.LONG, Codec.RAW),
        ("s", DataType.BINARY, Codec.VARLEN), ("z", DataType.BINARY, Codec.VARLEN_ZSTD),
        ("gz", DataType.BINARY, Codec.VARLEN_GZIP),
    ]
    for name, t, c in specs:
        w.add_series_column(name, t, c)
    data = w.to_bytes()
    assert_conforms(data)
    r = LastraReader.from_bytes(data)
    assert r.series_row_count == 0 and len(r.series_columns) == 9
    assert len(r.read_series_long("ts")) == 0
    assert len(r.read_series_double("px")) == 0
    assert r.read_series_binary("z") == []
    assert r.row_group_count == 1


def test_a_writer_with_nothing_written_still_makes_a_file() -> None:
    r = LastraReader.from_bytes(LastraWriter().to_bytes())
    assert r.series_columns == [] and r.series_row_count == 0


# --- Statistics ---------------------------------------------------------------------------------


def test_group_statistics_are_the_real_minimum_and_maximum_whatever_the_order() -> None:
    w = LastraWriter(row_group_size=4)
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.write_series(8, np.array([50, 10, 90, 30, 70, 20, 80, 40], dtype=np.int64))
    r = LastraReader.from_bytes(w.to_bytes())
    assert (r.row_group_stats[0].ts_min, r.row_group_stats[0].ts_max) == (10, 90)
    assert (r.row_group_stats[1].ts_min, r.row_group_stats[1].ts_max) == (20, 80)


def test_without_a_long_column_the_statistics_say_unknown() -> None:
    w = LastraWriter(row_group_size=3)
    w.add_series_column("px", DataType.DOUBLE, Codec.ALP)
    w.write_series(7, px(7))
    r = LastraReader.from_bytes(w.to_bytes())
    assert r.row_group_count == 3
    for s in r.row_group_stats:
        assert (s.ts_min, s.ts_max) == (-(1 << 63), (1 << 63) - 1)


# --- Several writes ------------------------------------------------------------------------------


def test_several_write_series_calls_append_rows() -> None:
    w = LastraWriter(row_group_size=100)
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.write_series(150, ts(150))
    w.write_series(120, ts(120, 1_000_000))
    r = LastraReader.from_bytes(w.to_bytes())
    assert r.series_row_count == 270 and r.row_group_count == 4
    got = r.read_series_long("ts")
    assert list(got[:150]) == list(ts(150)) and list(got[150:]) == list(ts(120, 1_000_000))


def test_a_second_write_events_replaces_the_first() -> None:
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_event_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_event_column("type", DataType.BINARY, Codec.VARLEN)
    w.write_series(5, ts(5))
    w.write_events(4, ts(4, 100), text(4, "first-"))
    w.write_events(2, ts(2, 900), text(2, "second-"))
    data = w.to_bytes()
    assert_conforms(data)
    r = LastraReader.from_bytes(data)
    assert r.events_row_count == 2
    assert list(r.read_event_long("ts")) == [900, 1900]
    assert r.read_event_binary("type")[1] == b"second-1"


def test_to_bytes_can_be_called_again_with_the_same_result() -> None:
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    assert w.to_bytes() == w.to_bytes()
    w.write_series(3, ts(3))
    assert w.to_bytes() == w.to_bytes()


# --- Metadata -----------------------------------------------------------------------------------


def test_metadata_keeps_the_callers_order_and_survives_colons_and_unicode_in_values() -> None:
    meta = {
        "zeta": "last alphabetically; first written",
        "clock": "2026-12-12T10:00:00+01:00",
        "name": "ñandú ✓ 日本語",
        "empty": "",
        "alpha": "a b  c",
    }
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT, meta)
    w.write_series(1, ts(1))
    data = w.to_bytes()
    assert_conforms(data)
    back = LastraReader.from_bytes(data).series_columns[0].metadata
    assert list(back.items()) == list(meta.items())


def test_an_empty_metadata_map_writes_no_metadata_block() -> None:
    a = LastraWriter()
    a.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT, {})
    a.write_series(1, ts(1))
    b = LastraWriter()
    b.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    b.write_series(1, ts(1))
    assert a.to_bytes() == b.to_bytes()


@pytest.mark.parametrize(
    "key,value",
    [
        ("k,x", "v"), ("k:x", "v"), ('k"x', "v"), ("k\\x", "v"), ("", "v"), ("k\nx", "v"),
        ("k", "a,b"), ("k", 'a"b'), ("k", "a\\b"), ("k", "line\nbreak"), ("k", "tab\there"),
        ("k", "\ud800"), ("\udfff", "v"),
    ],
)
def test_metadata_outside_the_allowed_subset_is_refused_when_the_column_is_declared(
    key: str, value: str
) -> None:
    w = LastraWriter()
    with pytest.raises(ValueError, match="'c'"):
        w.add_series_column("c", DataType.LONG, Codec.RAW, {key: value})


def test_metadata_larger_than_the_length_field_is_refused() -> None:
    meta = {f"key{i}": "0123456789012345678901234567890123456789" for i in range(2000)}
    with pytest.raises(ValueError, match="65535"):
        LastraWriter().add_series_column("c", DataType.LONG, Codec.RAW, meta)


def test_the_map_passed_in_is_copied_so_later_changes_do_not_reach_the_file() -> None:
    meta = {"unit": "ms"}
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT, meta)
    meta["bad,key"] = "x"
    w.write_series(1, ts(1))
    assert LastraReader.from_bytes(w.to_bytes()).series_columns[0].metadata == {"unit": "ms"}


def test_the_reader_skips_metadata_it_cannot_parse_instead_of_failing() -> None:
    from lastra._descriptor import _parse_metadata

    assert _parse_metadata(b'{"a":"1","broken","b":"2"}') == {"a": "1", "b": "2"}
    assert _parse_metadata(b"[1,2]") == {}
    assert _parse_metadata(b"") == {}
    assert _parse_metadata(b'{"t":"2026-12-12T10:00:00"}') == {"t": "2026-12-12T10:00:00"}
    assert _parse_metadata(b'{"k":"\xff\xfe"}')["k"]  # invalid UTF-8 is replaced, not raised


# --- Refused calls -------------------------------------------------------------------------------


def test_name_limit_is_255_bytes_not_characters() -> None:
    w = LastraWriter()
    w.add_series_column("a" * 255, DataType.LONG, Codec.RAW)
    with pytest.raises(ValueError, match="255"):
        w.add_series_column("a" * 256, DataType.LONG, Codec.RAW)
    with pytest.raises(ValueError, match="256"):
        w.add_event_column("ñ" * 128, DataType.LONG, Codec.RAW)  # 128 two-byte characters
    w.add_event_column("ñ" * 127, DataType.LONG, Codec.RAW)
    with pytest.raises(ValueError):
        w.add_series_column(None, DataType.LONG, Codec.RAW)  # type: ignore[arg-type]


def test_a_codec_that_does_not_fit_the_type_is_refused() -> None:
    w = LastraWriter()
    with pytest.raises(ValueError, match="ALP"):
        w.add_series_column("c", DataType.LONG, Codec.ALP)
    with pytest.raises(ValueError):
        w.add_series_column("c", DataType.DOUBLE, Codec.DELTA_VARINT)
    with pytest.raises(ValueError):
        w.add_series_column("c", DataType.BINARY, Codec.RAW)
    with pytest.raises(ValueError):
        w.add_event_column("c", DataType.DOUBLE, Codec.VARLEN)


def test_a_row_group_size_below_one_is_refused() -> None:
    with pytest.raises(ValueError):
        LastraWriter(row_group_size=0)
    w = LastraWriter()
    with pytest.raises(ValueError):
        w.set_row_group_size(-5)
    w.set_row_group_size(1)


def test_arrays_that_do_not_match_the_columns_are_refused() -> None:
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_series_column("px", DataType.DOUBLE, Codec.ALP)
    w.add_series_column("s", DataType.BINARY, Codec.VARLEN)

    with pytest.raises(ValueError, match="2 arrays but 3 series columns"):
        w.write_series(3, ts(3), px(3))
    with pytest.raises(ValueError, match="'px'.*4.*5"):
        w.write_series(5, ts(5), px(4), text(5, "x"))
    with pytest.raises(ValueError, match="'s'"):
        w.write_series(3, ts(3), px(3), None)
    with pytest.raises(ValueError, match="'s'"):
        w.write_series(3, ts(3), px(3), [1, 2, 3])
    with pytest.raises(ValueError):
        w.write_series(-1, ts(3), px(3), text(3, "x"))
    with pytest.raises(ValueError, match="1-D"):
        w.write_series(3, np.zeros((3, 2), dtype=np.int64), px(3), text(3, "x"))
    with pytest.raises(ValueError, match="event"):
        w.write_events(1, ts(1))


def test_an_array_longer_than_the_row_count_is_fine_and_only_the_rows_are_written() -> None:
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.write_series(3, ts(10))
    assert list(LastraReader.from_bytes(w.to_bytes()).read_series_long("ts")) == [0, 1000, 2000]


def test_lists_and_bytearrays_are_accepted_for_binary_columns() -> None:
    w = LastraWriter()
    w.add_series_column("s", DataType.BINARY, Codec.VARLEN)
    w.write_series(3, [b"a", bytearray(b"b"), memoryview(b"c")])
    assert LastraReader.from_bytes(w.to_bytes()).read_series_binary("s") == [b"a", b"b", b"c"]


# --- Reader limits -------------------------------------------------------------------------------


def _one_column_file(rows: int = 100) -> bytes:
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.write_series(rows, ts(rows))
    return w.to_bytes()


def test_the_row_limit_stops_a_file_that_declares_more_rows() -> None:
    data = _one_column_file(100)
    assert LastraReader.from_bytes(data, max_rows=100).series_row_count == 100
    with pytest.raises(ValueError, match="100.*99"):
        LastraReader.from_bytes(data, max_rows=99)
    import io

    with pytest.raises(ValueError):
        LastraReader.from_stream(io.BytesIO(data), max_rows=99)


def test_a_header_that_claims_a_billion_rows_is_refused_before_any_allocation_when_a_limit_is_set() -> None:
    data = bytearray(_one_column_file(2))
    struct.pack_into("<I", data, 8, 1_000_000_000)
    with pytest.raises(ValueError):
        LastraReader.from_bytes(bytes(data), max_rows=1_000_000)


def test_flags_are_readable_from_the_reader() -> None:
    w = LastraWriter(row_group_size=2)
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.write_series(5, ts(5))
    assert LastraReader.from_bytes(w.to_bytes()).flags == (
        FLAG_HAS_FOOTER | FLAG_HAS_CHECKSUMS | FLAG_HAS_ROW_GROUPS
    )


def test_reading_a_row_group_of_a_flat_file_returns_the_whole_series_as_group_zero() -> None:
    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_series_column("px", DataType.DOUBLE, Codec.ALP)
    w.add_series_column("s", DataType.BINARY, Codec.VARLEN)
    w.write_series(5, ts(5), px(5), text(5, "s"))
    r = LastraReader.from_bytes(w.to_bytes())
    assert list(r.read_row_group_long(0, "ts")) == list(ts(5))
    assert list(r.read_row_group_double(0, "px")) == list(px(5))
    assert len(r.read_row_group_binary(0, "s")) == 5
    with pytest.raises(ValueError):
        r.read_row_group_long(1, "ts")
    with pytest.raises(ValueError):
        r.read_row_group_long(-1, "ts")


def test_a_row_group_index_outside_a_grouped_file_is_refused_not_wrapped_around() -> None:
    w = LastraWriter(row_group_size=2)
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.write_series(5, ts(5))
    r = LastraReader.from_bytes(w.to_bytes())
    with pytest.raises(ValueError):
        r.read_row_group_long(-1, "ts")
    with pytest.raises(ValueError):
        r.read_row_group_long(3, "ts")


def test_a_corrupted_column_is_reported_as_a_checksum_error() -> None:
    w = LastraWriter()
    w.add_series_column("px", DataType.DOUBLE, Codec.RAW)
    w.write_series(4, px(4))
    data = bytearray(w.to_bytes())
    data[22 + 4 + 2 + 4 + 5] ^= 0x01  # inside the column bytes
    r = LastraReader.from_bytes(bytes(data))
    with pytest.raises(ValueError, match="CRC32"):
        r.read_series_double("px")


def test_a_file_without_the_footer_flag_is_refused_when_opened() -> None:
    data = bytearray(_one_column_file(3))
    struct.pack_into("<H", data, 6, 0)
    with pytest.raises(ValueError, match="footer"):
        LastraReader.from_bytes(bytes(data))


# --- Random shapes: every file follows the document and round trips ---------------------------


def test_random_shapes_follow_the_document_and_round_trip() -> None:
    rnd = random.Random(20261212)
    sizes = [0, 1, 2, 3, 7, 100, 999, 1000, 1001, 2047, 2048, 2049, 4095, 4096, 4097, 9000]
    double_codecs = [Codec.RAW, Codec.ALP, Codec.GORILLA, Codec.PONGO]
    binary_codecs = [Codec.VARLEN, Codec.VARLEN_ZSTD, Codec.VARLEN_GZIP]
    nprng = np.random.default_rng(7)

    def make_col(name: str, rows: int, timestamps: bool):
        t = DataType.LONG if timestamps else rnd.choice(list(DataType))
        if t is DataType.LONG:
            codec = Codec.DELTA_VARINT if timestamps or rnd.random() < 0.5 else Codec.RAW
            steps = (
                nprng.integers(1, 2000, rows)
                if timestamps or rnd.random() < 0.5
                else nprng.integers(-1_000_000, 1_000_000, rows)
            )
            data = 1_700_000_000_000 + np.cumsum(steps).astype(np.int64)
        elif t is DataType.DOUBLE:
            codec = rnd.choice(double_codecs)
            data = nprng.integers(-1_000_000, 1_000_000, rows) / 100.0
        else:
            codec = rnd.choice(binary_codecs)
            data = [
                None if k == 0 else (b"" if k == 1 else f"v{rnd.randrange(5000)}".encode())
                for k in (rnd.randrange(10) for _ in range(rows))
            ]
        return name, t, codec, data

    for round_no in range(60):
        rows = rnd.choice(sizes)
        group = rnd.choice([4096, rnd.randrange(1, 3000)])
        event_rows = 0 if rnd.random() < 0.33 else rnd.randrange(30)
        series = [make_col(f"s{i}", rows, round_no % 5 == 0 and i == 0) for i in range(rnd.randrange(6))]
        events = [make_col(f"e{i}", event_rows, False) for i in range(rnd.randrange(4))]
        at = f"round {round_no} rows={rows} group={group} events={event_rows}"

        w = LastraWriter(row_group_size=group)
        for name, t, codec, _ in series:
            w.add_series_column(name, t, codec)
        for name, t, codec, _ in events:
            w.add_event_column(name, t, codec)
        if series:
            w.write_series(rows, *[d for *_, d in series])
        if events:
            w.write_events(event_rows, *[d for *_, d in events])
        data = w.to_bytes()

        r = LastraReader.from_bytes(data)
        names = [n for n, *_ in series]
        assert_conforms(data, group_values(r, names) if r.row_group_stats else None)
        assert r.series_row_count == (rows if series else 0), at

        def check(read_long, read_double, read_binary, cols, at=at):
            for name, t, _, expected in cols:
                got = {DataType.LONG: read_long, DataType.DOUBLE: read_double}.get(t, read_binary)(name)
                if t is DataType.BINARY:
                    assert got == expected, f"{at} {name}"
                else:
                    assert list(got) == list(expected), f"{at} {name}"

        check(r.read_series_long, r.read_series_double, r.read_series_binary, series)
        if events and event_rows > 0:
            assert r.events_row_count == event_rows
            check(r.read_event_long, r.read_event_double, r.read_event_binary, events)
        else:
            assert r.events_row_count == 0
