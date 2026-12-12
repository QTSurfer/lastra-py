"""High-level :class:`LastraReader` — parses a complete ``.lastra`` blob.

Mirrors :class:`com.wualabs.qtsurfer.lastra.LastraReader` but presents a
Pythonic API: NumPy arrays for numeric columns, ``list[bytes | None]``
for binary columns, and a ``RowGroupStats`` dataclass for partition
metadata.

Whatever is wrong with a file, the reader answers with a :class:`ValueError`
that says what; it never lets an ``IndexError`` or a NumPy error out. The
header alone decides how much memory a read allocates, so a file that comes
from outside should be opened with ``max_rows``.
"""

from __future__ import annotations

import dataclasses
import zlib
from dataclasses import dataclass
from typing import BinaryIO

import numpy as np

from . import _descriptor as _desc
from . import format as _format
from .codecs import alp, delta_varint, gorilla, pongo, raw, varlen
from .format import (
    Codec,
    ColumnDescriptor,
    FOOTER_MAGIC,
    Header,
    is_valid_codec,
    parse_header,
)

_TRAILER_SIZE = 8  # FOOTER_MAGIC (4) + footerSize (4)
_LEGACY_TRAILER_SIZE = 4  # FOOTER_MAGIC alone (files from before the size hint)
_MAX_SCANNED_GROUPS = 1_000_000


@dataclass(frozen=True)
class RowGroupStats:
    """Per-row-group metadata stored in the footer."""

    row_count: int
    byte_offset: int
    ts_min: int
    ts_max: int


def _corrupt(what: str) -> ValueError:
    return ValueError(f"corrupt Lastra file: {what}")


def _u32(data: bytes, pos: int) -> int:
    if pos < 0 or pos + 4 > len(data):
        raise _corrupt(f"read of 4 bytes at byte {pos} is outside the file ({len(data)} bytes)")
    return int.from_bytes(data[pos : pos + 4], "little", signed=False)


def _i64(data: bytes, pos: int) -> int:
    if pos < 0 or pos + 8 > len(data):
        raise _corrupt(f"read of 8 bytes at byte {pos} is outside the file ({len(data)} bytes)")
    return int.from_bytes(data[pos : pos + 8], "little", signed=True)


def _frame_length(data: bytes, pos: int, limit: int, what: str) -> int:
    """Length of the column framed at ``pos``, checked to end at or before ``limit``."""
    if pos + 4 > limit:
        raise _corrupt(f"{what} starts at byte {pos}, past the end of the data")
    length = _u32(data, pos)
    if pos + 4 + length > limit:
        raise _corrupt(
            f"{what} declares {length} bytes at byte {pos}, more than the data that is left"
        )
    return length


def _footer_size_for(rg_count: int, series_cols: int, event_cols: int, has_crcs: bool) -> int:
    size = 4 + 24 * rg_count + 4 * event_cols
    if has_crcs:
        size += 4 * rg_count * series_cols + 4 * event_cols
    return size


class LastraReader:
    """Random-access reader for Lastra files.

    Build one with :meth:`from_bytes` (zero-copy, recommended) or
    :meth:`from_stream` (consumes an :class:`io.BufferedReader`-like
    source). Then call :meth:`read_series_long` / :meth:`read_series_double`
    / :meth:`read_series_binary` for whole-column reads, or the
    ``read_row_group_*`` variants for HTTP-Range-style partial reads.

    ``max_rows`` refuses a file that declares more rows, in its series or its
    events, than the caller accepts.
    """

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------

    def __init__(self, data: bytes, max_rows: int | None = None) -> None:
        if not isinstance(data, bytes):
            data = bytes(data)
        self._data = data
        try:
            self._open(data, max_rows)
        except ValueError:
            raise
        except Exception as exc:  # anything else a damaged file can provoke
            raise _corrupt(f"{type(exc).__name__}: {exc}") from exc

    @classmethod
    def from_bytes(cls, data: bytes, max_rows: int | None = None) -> "LastraReader":
        """Build a reader directly from an in-memory blob."""
        return cls(data, max_rows)

    @classmethod
    def from_stream(cls, stream: BinaryIO, max_rows: int | None = None) -> "LastraReader":
        """Read the whole stream into memory and parse it."""
        if hasattr(stream, "read"):
            return cls(stream.read(), max_rows)
        raise TypeError("expected a binary stream with a .read() method")

    @staticmethod
    def read_footer_size(trailer: bytes) -> int:
        """Return the footer size encoded in the last 8 bytes of a file.

        ``-1`` if the trailer doesn't contain a Lastra footer magic.
        Useful for HTTP-Range planning: fetch the last 8 bytes, then the
        footer body, then only the columns/row-groups you actually need.
        """
        if len(trailer) < _TRAILER_SIZE:
            return -1
        magic = int.from_bytes(trailer[-_TRAILER_SIZE:-4], "little", signed=False)
        if magic != FOOTER_MAGIC:
            return -1
        return int.from_bytes(trailer[-4:], "little", signed=False)

    # ------------------------------------------------------------------
    # Public introspection
    # ------------------------------------------------------------------

    @property
    def header(self) -> Header:
        """The header, with the event counts at 0 when the file has no events."""
        return self._header

    @property
    def flags(self) -> int:
        """The header flag bits as stored in the file (reserved bits included)."""
        return self._header.flags

    @property
    def series_columns(self) -> list[ColumnDescriptor]:
        return list(self._series_columns)

    @property
    def event_columns(self) -> list[ColumnDescriptor]:
        return list(self._event_columns)

    @property
    def series_row_count(self) -> int:
        return self._header.series_row_count

    @property
    def events_row_count(self) -> int:
        return self._header.events_row_count

    @property
    def has_checksums(self) -> bool:
        return self._header.has_checksums

    @property
    def row_group_count(self) -> int:
        return len(self._row_groups) if self._row_groups else 1

    @property
    def row_group_stats(self) -> list[RowGroupStats]:
        """Per-row-group stats. Empty for files written without row groups."""
        return list(self._row_groups)

    def get_series_column(self, name: str) -> ColumnDescriptor:
        return self._series_columns[self._find_index(self._series_columns, name)]

    def get_event_column(self, name: str) -> ColumnDescriptor:
        return self._event_columns[self._find_index(self._event_columns, name)]

    # ------------------------------------------------------------------
    # Series readers (whole column across all row groups)
    # ------------------------------------------------------------------

    def read_series_long(self, name: str) -> np.ndarray:
        idx = self._find_index(self._series_columns, name)
        if self._row_groups:
            return self._concat_long_across_row_groups(idx, name)
        col = self._series_columns[idx]
        blob = self._extract(self._series_data_pos[idx], self._series_data_len[idx],
                             self._series_crcs, idx, name)
        return _decode_long(blob, self._header.series_row_count, col.codec, name)

    def read_series_double(self, name: str) -> np.ndarray:
        idx = self._find_index(self._series_columns, name)
        if self._row_groups:
            return self._concat_double_across_row_groups(idx, name)
        col = self._series_columns[idx]
        blob = self._extract(self._series_data_pos[idx], self._series_data_len[idx],
                             self._series_crcs, idx, name)
        return _decode_double(blob, self._header.series_row_count, col.codec, name)

    def read_series_binary(self, name: str) -> list[bytes | None]:
        idx = self._find_index(self._series_columns, name)
        if self._row_groups:
            return self._concat_binary_across_row_groups(idx, name)
        blob = self._extract(self._series_data_pos[idx], self._series_data_len[idx],
                             self._series_crcs, idx, name)
        return _decode_binary(blob, self._header.series_row_count, name)

    # ------------------------------------------------------------------
    # Row-group-scoped readers (range queries)
    # ------------------------------------------------------------------

    def read_row_group_long(self, rg_index: int, name: str) -> np.ndarray:
        if not self._row_groups:
            self._check_flat_group(rg_index)
            return self.read_series_long(name)
        self._check_group(rg_index)
        idx = self._find_index(self._series_columns, name)
        col = self._series_columns[idx]
        blob = self._extract_row_group(rg_index, idx, name)
        return _decode_long(blob, self._row_groups[rg_index].row_count, col.codec, name)

    def read_row_group_double(self, rg_index: int, name: str) -> np.ndarray:
        if not self._row_groups:
            self._check_flat_group(rg_index)
            return self.read_series_double(name)
        self._check_group(rg_index)
        idx = self._find_index(self._series_columns, name)
        col = self._series_columns[idx]
        blob = self._extract_row_group(rg_index, idx, name)
        return _decode_double(blob, self._row_groups[rg_index].row_count, col.codec, name)

    def read_row_group_binary(self, rg_index: int, name: str) -> list[bytes | None]:
        if not self._row_groups:
            self._check_flat_group(rg_index)
            return self.read_series_binary(name)
        self._check_group(rg_index)
        idx = self._find_index(self._series_columns, name)
        blob = self._extract_row_group(rg_index, idx, name)
        return _decode_binary(blob, self._row_groups[rg_index].row_count, name)

    # ------------------------------------------------------------------
    # Event readers
    # ------------------------------------------------------------------

    def read_event_long(self, name: str) -> np.ndarray:
        idx = self._find_index(self._event_columns, name)
        col = self._event_columns[idx]
        blob = self._extract(self._event_data_pos[idx], self._event_data_len[idx],
                             self._event_crcs, idx, name)
        return _decode_long(blob, self._header.events_row_count, col.codec, name)

    def read_event_double(self, name: str) -> np.ndarray:
        idx = self._find_index(self._event_columns, name)
        col = self._event_columns[idx]
        blob = self._extract(self._event_data_pos[idx], self._event_data_len[idx],
                             self._event_crcs, idx, name)
        return _decode_double(blob, self._header.events_row_count, col.codec, name)

    def read_event_binary(self, name: str) -> list[bytes | None]:
        idx = self._find_index(self._event_columns, name)
        blob = self._extract(self._event_data_pos[idx], self._event_data_len[idx],
                             self._event_crcs, idx, name)
        return _decode_binary(blob, self._header.events_row_count, name)

    # ==================================================================
    # Internals
    # ==================================================================

    def _open(self, data: bytes, max_rows: int | None) -> None:
        n = len(data)
        if n < _format.HEADER_SIZE:
            raise _corrupt(f"the file is {n} bytes, shorter than the {_format.HEADER_SIZE}-byte header")
        header = parse_header(data[: _format.HEADER_SIZE])
        if not header.has_footer:
            raise _corrupt(
                "the footer flag is not set; no writer produces such a file and the "
                "column offsets cannot be found without a footer"
            )

        # The event counts only mean something when the events flag is set (FORMAT.md, "Header").
        has_events = header.has_events
        events_rows = header.events_row_count if has_events else 0
        events_cols = header.events_col_count if has_events else 0
        header = dataclasses.replace(
            header, events_row_count=events_rows, events_col_count=events_cols
        )
        if max_rows is not None and max(header.series_row_count, events_rows) > max_rows:
            raise ValueError(
                f"the file declares {max(header.series_row_count, events_rows)} rows, "
                f"above the limit of {max_rows}"
            )
        room = (n - _format.HEADER_SIZE) // 4  # a descriptor is at least 4 bytes
        if header.series_col_count > room or events_cols > room:
            raise _corrupt("it declares more columns than the file can hold")
        self._header: Header = header

        pos = _format.HEADER_SIZE
        self._series_columns, pos = _desc.read_descriptors(
            data, count=header.series_col_count, pos=pos
        )
        if has_events:
            self._event_columns, pos = _desc.read_descriptors(data, count=events_cols, pos=pos)
        else:
            self._event_columns = []
        for col in (*self._series_columns, *self._event_columns):
            if not is_valid_codec(col.data_type, col.codec):
                raise _corrupt(
                    f"column {col.name!r} is {col.data_type.name} but its codec is {col.codec.name}"
                )
        self._data_offset = pos

        # Defaults
        self._series_offsets: list[int] = []
        self._event_offsets: list[int] = []
        self._series_crcs: list[int] = []
        self._event_crcs: list[int] = []
        self._series_data_pos: list[int] = []
        self._series_data_len: list[int] = []
        self._event_data_pos: list[int] = []
        self._event_data_len: list[int] = []
        self._row_groups: list[RowGroupStats] = []
        self._rg_col_pos: list[list[int]] = []
        self._rg_col_len: list[list[int]] = []
        self._rg_col_crcs: list[list[int]] = []

        self._parse_footer_and_data_index()

    def _parse_footer_and_data_index(self) -> None:
        """Locate the footer and fill column offsets, lengths and CRCs."""
        data = self._data
        n = len(data)
        header = self._header
        # Two trailers coexist: [LAS!][footerSize] (current) and [LAS!] alone (files written
        # before the size hint). Try the current one first.
        if n >= _TRAILER_SIZE and _u32(data, n - 8) == FOOTER_MAGIC:
            has_hint = True
            trailer = _TRAILER_SIZE
        elif n >= _LEGACY_TRAILER_SIZE and _u32(data, n - 4) == FOOTER_MAGIC:
            has_hint = False
            trailer = _LEGACY_TRAILER_SIZE
        else:
            raise _corrupt("the footer trailer is missing (the file is truncated or not finished)")
        trailer_start = n - trailer
        if trailer_start < self._data_offset:
            raise _corrupt("the footer trailer overlaps the column descriptors")

        if header.has_row_groups:
            self._parse_with_row_groups(trailer_start, has_hint)
        elif self._is_old_zero_row_series(trailer, has_hint):
            # A series with columns and no rows, as older writers left it: no column data and
            # no footer entries. Read it as empty columns.
            cols = header.series_col_count
            self._series_data_pos = [self._data_offset] * cols
            self._series_data_len = [0] * cols
            self._series_offsets = [0] * cols
        else:
            self._parse_flat(trailer_start, has_hint)

    def _is_old_zero_row_series(self, trailer: int, has_hint: bool) -> bool:
        header = self._header
        return (
            header.series_row_count == 0
            and header.series_col_count > 0
            and not self._event_columns
            and self._data_offset + trailer == len(self._data)
            and (not has_hint or _u32(self._data, len(self._data) - 4) == 0)
        )

    def _parse_flat(self, trailer_start: int, has_hint: bool) -> None:
        data = self._data
        series_count = self._header.series_col_count
        event_count = len(self._event_columns)
        has_crcs = self._header.has_checksums

        total_cols = series_count + event_count
        footer_len = total_cols * 4 * (2 if has_crcs else 1)
        if has_hint:
            footer_size = _u32(data, len(data) - 4)
            if footer_size != footer_len:
                raise _corrupt(
                    f"the footer is {footer_size} bytes but {total_cols} columns imply {footer_len}"
                )
        footer_start = trailer_start - footer_len
        if footer_start < self._data_offset:
            raise _corrupt(f"the footer of {footer_len} bytes does not fit the file")

        fp = footer_start
        self._series_offsets = [_u32(data, fp + 4 * i) for i in range(series_count)]
        fp += 4 * series_count
        self._event_offsets = [_u32(data, fp + 4 * i) for i in range(event_count)]
        fp += 4 * event_count
        if has_crcs:
            self._series_crcs = [_u32(data, fp + 4 * i) for i in range(series_count)]
            fp += 4 * series_count
            self._event_crcs = [_u32(data, fp + 4 * i) for i in range(event_count)]

        # Index actual column positions by walking the data section's length prefixes.
        pos = self._data_offset
        for i in range(series_count):
            length = _frame_length(data, pos, footer_start, f"series column {i}")
            self._series_data_pos.append(pos + 4)
            self._series_data_len.append(length)
            pos += 4 + length
        for i in range(event_count):
            length = _frame_length(data, pos, footer_start, f"event column {i}")
            self._event_data_pos.append(pos + 4)
            self._event_data_len.append(length)
            pos += 4 + length
        if pos != footer_start:
            raise _corrupt(
                f"the column data ends at byte {pos} but the footer starts at byte {footer_start}"
            )

    def _parse_with_row_groups(self, trailer_start: int, has_hint: bool) -> None:
        data = self._data
        series_count = self._header.series_col_count
        event_count = len(self._event_columns)
        has_crcs = self._header.has_checksums

        event_entries = True
        if has_hint:
            footer_size = _u32(data, len(data) - 4)
            if footer_size < 4 or footer_size > trailer_start - self._data_offset:
                raise _corrupt(f"the footer size {footer_size} does not fit the file")
            footer_pos = trailer_start - footer_size
            rg_count = _u32(data, footer_pos)
            if rg_count < 1:
                raise _corrupt(f"the file has the row-groups flag but declares {rg_count} row groups")
            with_events = _footer_size_for(rg_count, series_count, event_count, has_crcs)
            without_events = _footer_size_for(rg_count, series_count, 0, has_crcs)
            if footer_size == with_events:
                pass  # the layout of FORMAT.md
            elif event_count > 0 and footer_size == without_events:
                # Written by lastra-java 0.8.1 to 0.8.6, which left the event entries out of the
                # footer when a file had events and several row groups.
                event_entries = False
            else:
                raise _corrupt(
                    f"the footer is {footer_size} bytes but {rg_count} row groups imply {with_events}"
                )
        else:
            footer_pos, rg_count = self._scan_row_groups_for_footer(
                trailer_start, series_count, event_count, has_crcs
            )

        fp = footer_pos + 4  # past rgCount
        row_sum = 0
        for i in range(rg_count):
            rg_offset = _u32(data, fp)
            rg_rows = _u32(data, fp + 4)
            ts_min = _i64(data, fp + 8)
            ts_max = _i64(data, fp + 16)
            fp += 24
            row_sum += rg_rows
            self._row_groups.append(
                RowGroupStats(row_count=rg_rows, byte_offset=rg_offset, ts_min=ts_min, ts_max=ts_max)
            )
        if row_sum != self._header.series_row_count:
            raise _corrupt(
                f"the row groups hold {row_sum} rows but the header declares "
                f"{self._header.series_row_count}"
            )

        if has_crcs:
            for _ in range(rg_count):
                self._rg_col_crcs.append([_u32(data, fp + 4 * c) for c in range(series_count)])
                fp += 4 * series_count

        if event_entries:
            self._event_offsets = [_u32(data, fp + 4 * i) for i in range(event_count)]
            fp += 4 * event_count
            if has_crcs:
                self._event_crcs = [_u32(data, fp + 4 * i) for i in range(event_count)]
        else:
            # No event checksums to verify when the writer left the entries out.
            self._event_offsets = [0] * event_count

        # Walk the row-group data to record per-group, per-column positions and lengths.
        scan = self._data_offset
        for rg in range(rg_count):
            col_pos: list[int] = []
            col_len: list[int] = []
            for _ in range(series_count):
                length = _frame_length(data, scan, footer_pos, f"a column of row group {rg}")
                col_pos.append(scan + 4)
                col_len.append(length)
                scan += 4 + length
            self._rg_col_pos.append(col_pos)
            self._rg_col_len.append(col_len)

        # Events follow the row groups in the data section.
        for i in range(event_count):
            length = _frame_length(data, scan, footer_pos, f"event column {i}")
            self._event_data_pos.append(scan + 4)
            self._event_data_len.append(length)
            scan += 4 + length
        if scan != footer_pos:
            raise _corrupt(
                f"the column data ends at byte {scan} but the footer starts at byte {footer_pos}"
            )

    def _scan_row_groups_for_footer(
        self, trailer_start: int, series_count: int, event_count: int, has_crcs: bool
    ) -> tuple[int, int]:
        """Find the footer of a row-group file written without the size hint.

        Walks the data group by group; at each boundary it tries to read the event columns
        and checks whether what remains up to the trailer is exactly the footer those groups
        imply. Returns ``(footer_pos, rg_count)``.
        """
        data = self._data
        scan = self._data_offset
        rg_count = 0
        while True:
            event_end = scan
            events_valid = True
            for _ in range(event_count):
                if event_end + 4 > trailer_start:
                    events_valid = False
                    break
                length = _u32(data, event_end)
                if event_end + 4 + length > trailer_start:
                    events_valid = False
                    break
                event_end += 4 + length
            if events_valid and rg_count > 0:
                expected = _footer_size_for(rg_count, series_count, event_count, has_crcs)
                if trailer_start - event_end == expected:
                    return event_end, rg_count
            if scan >= trailer_start:
                raise _corrupt("could not locate the row-groups footer: the scan ran off the data")
            nxt = scan
            for _ in range(series_count):
                if nxt + 4 > trailer_start:
                    raise _corrupt("truncated row-group data while scanning for the footer")
                length = _u32(data, nxt)
                if nxt + 4 + length > trailer_start:
                    raise _corrupt(
                        f"invalid column length while scanning for the footer at byte {nxt} "
                        f"(rgCount={rg_count})"
                    )
                nxt += 4 + length
            scan = nxt
            rg_count += 1
            if rg_count > _MAX_SCANNED_GROUPS:
                raise _corrupt("the row-group scan exceeded 1M groups")

    # --- Slice extraction with optional CRC verification --------------

    def _extract(self, pos: int, length: int, crcs: list[int], idx: int, name: str) -> bytes:
        blob = self._data[pos : pos + length]
        if self._header.has_checksums and idx < len(crcs):
            actual = zlib.crc32(blob)
            if actual != (crcs[idx] & 0xFFFFFFFF):
                raise ValueError(
                    f"CRC32 mismatch on column {name!r}: "
                    f"expected 0x{crcs[idx] & 0xFFFFFFFF:08X}, got 0x{actual:08X}"
                )
        return blob

    def _extract_row_group(self, rg_index: int, col_idx: int, name: str) -> bytes:
        pos = self._rg_col_pos[rg_index][col_idx]
        length = self._rg_col_len[rg_index][col_idx]
        blob = self._data[pos : pos + length]
        if self._header.has_checksums and rg_index < len(self._rg_col_crcs):
            expected = self._rg_col_crcs[rg_index][col_idx]
            actual = zlib.crc32(blob)
            if actual != (expected & 0xFFFFFFFF):
                raise ValueError(
                    f"CRC32 mismatch on RG {rg_index} column {name!r}: "
                    f"expected 0x{expected & 0xFFFFFFFF:08X}, got 0x{actual:08X}"
                )
        return blob

    # --- Cross-row-group concatenation --------------------------------

    def _concat_long_across_row_groups(self, col_idx: int, name: str) -> np.ndarray:
        out = np.empty(self._header.series_row_count, dtype=np.int64)
        offset = 0
        for rg in range(len(self._row_groups)):
            chunk = self.read_row_group_long(rg, name)
            out[offset : offset + chunk.size] = chunk
            offset += chunk.size
        return out

    def _concat_double_across_row_groups(self, col_idx: int, name: str) -> np.ndarray:
        out = np.empty(self._header.series_row_count, dtype=np.float64)
        offset = 0
        for rg in range(len(self._row_groups)):
            chunk = self.read_row_group_double(rg, name)
            out[offset : offset + chunk.size] = chunk
            offset += chunk.size
        return out

    def _concat_binary_across_row_groups(self, col_idx: int, name: str) -> list[bytes | None]:
        out: list[bytes | None] = []
        for rg in range(len(self._row_groups)):
            out.extend(self.read_row_group_binary(rg, name))
        return out

    # --- Helpers ------------------------------------------------------

    def _check_group(self, rg_index: int) -> None:
        if not 0 <= rg_index < len(self._row_groups):
            raise ValueError(
                f"row group {rg_index} does not exist; the file has {len(self._row_groups)}"
            )

    @staticmethod
    def _check_flat_group(rg_index: int) -> None:
        # A file without row groups is read as one group, number 0.
        if rg_index != 0:
            raise ValueError(
                f"row group {rg_index} does not exist; the file has 1 (stored without row groups)"
            )

    @staticmethod
    def _find_index(columns: list[ColumnDescriptor], name: str) -> int:
        for i, c in enumerate(columns):
            if c.name == name:
                return i
        raise KeyError(f"column not found: {name!r}")


# Module-level codec dispatchers — keeps :class:`LastraReader` short.


def _decoded(name: str, values, count: int):
    if len(values) != count:
        raise _corrupt(f"column {name!r} decodes to {len(values)} values but {count} were declared")
    return values


def _decode_long(blob: bytes, count: int, codec: Codec, name: str = "?") -> np.ndarray:
    if count == 0:
        return np.empty(0, dtype=np.int64)
    try:
        if codec is Codec.DELTA_VARINT:
            values = delta_varint.decode(blob, count)
        elif codec is Codec.RAW:
            values = raw.decode_long(blob, count)
        else:
            raise ValueError(f"codec {codec.name} is not valid for LONG columns")
    except ValueError:
        raise
    except Exception as exc:
        raise _corrupt(f"column {name!r} cannot be decoded ({type(exc).__name__}: {exc})") from exc
    return _decoded(name, values, count)


def _decode_double(blob: bytes, count: int, codec: Codec, name: str = "?") -> np.ndarray:
    if count == 0:
        return np.empty(0, dtype=np.float64)
    try:
        if codec is Codec.ALP:
            values = alp.decode(blob, count)
        elif codec is Codec.GORILLA:
            values = gorilla.decode(blob, count)
        elif codec is Codec.PONGO:
            values = pongo.decode(blob, count)
        elif codec is Codec.RAW:
            values = raw.decode_double(blob, count)
        else:
            raise ValueError(f"codec {codec.name} is not valid for DOUBLE columns")
    except ValueError:
        raise
    except Exception as exc:
        raise _corrupt(f"column {name!r} cannot be decoded ({type(exc).__name__}: {exc})") from exc
    return _decoded(name, values, count)


def _decode_binary(blob: bytes, count: int, name: str = "?") -> list[bytes | None]:
    if count == 0:
        return []
    try:
        values = varlen.decode(blob, count)
    except ValueError:
        raise
    except Exception as exc:
        raise _corrupt(f"column {name!r} cannot be decoded ({type(exc).__name__}: {exc})") from exc
    return _decoded(name, values, count)
