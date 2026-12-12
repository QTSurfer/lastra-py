"""A parser of FORMAT.md that shares no code with :mod:`lastra.reader`.

Header, descriptors, framing, footer layout, offsets, checksums and row-group entries are
recomputed from the bytes alone. A writer and a reader that agree with each other but not with
the document would pass every round-trip test and fail here.
"""

from __future__ import annotations

import struct
import zlib

MAGIC = 0x4C415354
FOOTER_MAGIC = 0x4C415321

_LONG, _DOUBLE, _BINARY = 0, 1, 2


def _valid_codec(type_id: int, codec: int) -> bool:
    if type_id == _LONG:
        return codec in (0, 1)
    if type_id == _DOUBLE:
        return codec in (0, 2, 6, 7)
    if type_id == _BINARY:
        return codec in (3, 4, 5)
    return False


def _u32(b: bytes, pos: int) -> int:
    return struct.unpack_from("<I", b, pos)[0]


def _i64(b: bytes, pos: int) -> int:
    return struct.unpack_from("<q", b, pos)[0]


def assert_conforms(file: bytes, group_stats_reader=None) -> None:
    """Assert that ``file`` is laid out exactly as FORMAT.md says.

    ``group_stats_reader`` is an optional callable ``(group_index, column_index) -> list[int]``
    that returns the decoded values of a LONG column of a group; when given, the statistics
    stored for each group are checked against their real minimum and maximum.
    """
    assert _u32(file, 0) == MAGIC, "magic"
    assert struct.unpack_from("<H", file, 4)[0] == 1, "version"
    flags = struct.unpack_from("<H", file, 6)[0]
    series_rows = _u32(file, 8)
    series_cols = _u32(file, 12)
    event_rows = _u32(file, 16)
    event_cols = struct.unpack_from("<H", file, 20)[0]
    has_events = bool(flags & 1)
    has_footer = bool(flags & 2)
    has_crcs = bool(flags & 4)
    has_rgs = bool(flags & 8)
    assert flags & 0xFFF0 == 0, "reserved flag bits"
    assert has_footer and has_crcs, "the writer always sets the footer and checksum flags"
    if not has_events:
        assert event_rows == 0 and event_cols == 0, "event counts without the events flag"
        event_cols = 0

    pos = 22
    names: list[str] = []
    types: list[int] = []
    for _ in range(series_cols + event_cols):
        codec, type_id, col_flags, name_len = file[pos], file[pos + 1], file[pos + 2], file[pos + 3]
        assert col_flags & ~0x02 == 0, "reserved colFlags bits"
        assert _valid_codec(type_id, codec), f"codec {codec} for type {type_id}"
        names.append(file[pos + 4 : pos + 4 + name_len].decode("utf-8"))
        types.append(type_id)
        pos += 4 + name_len
        if col_flags & 0x02:
            meta_len = struct.unpack_from("<H", file, pos)[0]
            blob = file[pos + 2 : pos + 2 + meta_len].decode("utf-8")
            assert blob.startswith("{") and blob.endswith("}"), "metadata is a JSON object"
            pos += 2 + meta_len
    data_start = pos

    assert _u32(file, len(file) - 8) == FOOTER_MAGIC, "footer magic"
    footer_size = _u32(file, len(file) - 4)
    footer_start = len(file) - 8 - footer_size
    assert footer_start >= data_start, "footer start"

    rg_count = _u32(file, footer_start) if has_rgs else 1
    if series_cols == 0:
        rg_count = 0
    if has_rgs:
        assert rg_count > 1, "row-group count"

    p = data_start
    frames: list[list[tuple[int, int]]] = []  # per group, per column: (offset from data start, crc)
    for _ in range(rg_count):
        group = []
        for _ in range(series_cols):
            length = _u32(file, p)
            group.append((p - data_start, zlib.crc32(file[p + 4 : p + 4 + length]) & 0xFFFFFFFF))
            p += 4 + length
        frames.append(group)
    event_frames: list[tuple[int, int]] = []
    for _ in range(event_cols):
        length = _u32(file, p)
        event_frames.append((p - data_start, zlib.crc32(file[p + 4 : p + 4 + length]) & 0xFFFFFFFF))
        p += 4 + length
    assert p == footer_start, "the column data ends where the footer starts"

    fp = footer_start
    if has_rgs:
        assert footer_size == 4 + 24 * rg_count + 4 * rg_count * series_cols + 8 * event_cols
        fp += 4
        row_sum = 0
        group_rows: list[int] = []
        stats: list[tuple[int, int]] = []
        for g in range(rg_count):
            assert _u32(file, fp) == frames[g][0][0], f"group {g} offset"
            rows = _u32(file, fp + 4)
            assert rows > 0, f"group {g} rows"
            group_rows.append(rows)
            stats.append((_i64(file, fp + 8), _i64(file, fp + 16)))
            row_sum += rows
            fp += 24
        assert row_sum == series_rows, "sum of group rows"
        for g in range(rg_count):
            for c in range(series_cols):
                assert _u32(file, fp) == frames[g][c][1], f"crc of group {g} column {c}"
                fp += 4
        for c in range(event_cols):
            assert _u32(file, fp) == event_frames[c][0], f"event offset {c}"
            fp += 4
        for c in range(event_cols):
            assert _u32(file, fp) == event_frames[c][1], f"event crc {c}"
            fp += 4
        if group_stats_reader is not None:
            first_long = next((c for c in range(series_cols) if types[c] == _LONG), -1)
            for g in range(rg_count):
                if first_long >= 0:
                    values = group_stats_reader(g, first_long)
                    assert len(values) == group_rows[g]
                    expected = (min(values), max(values))
                else:
                    expected = (-(1 << 63), (1 << 63) - 1)
                assert stats[g] == expected, f"statistics of group {g}"
    else:
        assert footer_size == 8 * (series_cols + event_cols), "flat footer size"
        for c in range(series_cols):
            assert _u32(file, fp) == frames[0][c][0], f"series offset {c}"
            fp += 4
        for c in range(event_cols):
            assert _u32(file, fp) == event_frames[c][0], f"event offset {c}"
            fp += 4
        for c in range(series_cols):
            assert _u32(file, fp) == frames[0][c][1], f"series crc {c}"
            fp += 4
        for c in range(event_cols):
            assert _u32(file, fp) == event_frames[c][1], f"event crc {c}"
            fp += 4
        if series_cols > 0 and series_rows == 0:
            assert not has_rgs, "a series without rows is stored flat"
    assert fp == len(file) - 8, "the footer is read to its end"
