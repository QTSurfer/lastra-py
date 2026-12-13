"""High-level :class:`LastraWriter` — encodes a complete ``.lastra`` blob.

Mirrors :class:`com.wualabs.qtsurfer.lastra.LastraWriter`. The default
flags (``FLAG_HAS_FOOTER | FLAG_HAS_CHECKSUMS``) match the Java reference
so files written here round-trip through the Java reader and vice versa.

Usage::

    w = LastraWriter()
    w.add_series_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_series_column("close", DataType.DOUBLE, Codec.ALP)
    w.add_event_column("ts", DataType.LONG, Codec.DELTA_VARINT)
    w.add_event_column("type", DataType.BINARY, Codec.VARLEN)
    w.write_series(n, ts, close)
    w.write_events(m, event_ts, event_type)
    blob = w.to_bytes()
"""

from __future__ import annotations

import zlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, BinaryIO

import numpy as np

from . import _descriptor as _desc
from . import format as _format
from .codecs import alp, delta_varint, gorilla, pongo, raw, varlen
from .format import (
    FLAG_HAS_CHECKSUMS,
    FLAG_HAS_EVENTS,
    FLAG_HAS_FOOTER,
    FLAG_HAS_ROW_GROUPS,
    FOOTER_MAGIC,
    MAX_EVENT_COLUMNS,
    MAX_NAME_BYTES,
    Codec,
    ColumnDescriptor,
    DataType,
    Header,
    is_valid_codec,
    write_header,
)

DEFAULT_ROW_GROUP_SIZE: int = 4096


@dataclass
class _RowGroupData:
    row_count: int
    ts_min: int
    ts_max: int
    compressed_columns: list[bytes]
    crcs: list[int]


class LastraWriter:
    """Buffered writer. Add columns, push data, then finalise to bytes/stream."""

    def __init__(self, row_group_size: int = DEFAULT_ROW_GROUP_SIZE) -> None:
        self._series_columns: list[ColumnDescriptor] = []
        self._event_columns: list[ColumnDescriptor] = []

        self.set_row_group_size(row_group_size)
        self._series_row_count = 0
        self._events_row_count = 0
        self._row_groups: list[_RowGroupData] = []

        # Event column buffers (compressed lazily on close).
        self._event_columns_data: list[Any] = []

    # ------------------------------------------------------------------
    # Column registration
    # ------------------------------------------------------------------

    def add_series_column(
        self,
        name: str,
        data_type: DataType,
        codec: Codec,
        metadata: Mapping[str, str] | None = None,
    ) -> LastraWriter:
        """Declare a series column.

        Raises :class:`ValueError` if the name is longer than 255 UTF-8 bytes, the codec does
        not fit the type, or the metadata is outside the subset the readers share (FORMAT.md,
        "Metadata"). Metadata keys are written in the map's iteration order.
        """
        self._series_columns.append(_make_descriptor(name, data_type, codec, metadata))
        return self

    def add_event_column(
        self,
        name: str,
        data_type: DataType,
        codec: Codec,
        metadata: Mapping[str, str] | None = None,
    ) -> LastraWriter:
        """Declare an event column. Same rules as :meth:`add_series_column`."""
        if len(self._event_columns) >= MAX_EVENT_COLUMNS:
            raise ValueError(f"a file holds at most {MAX_EVENT_COLUMNS} event columns")
        self._event_columns.append(_make_descriptor(name, data_type, codec, metadata))
        return self

    def set_row_group_size(self, size: int) -> LastraWriter:
        if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
            raise ValueError(f"row group size must be a positive integer, got {size!r}")
        self._row_group_size = size
        return self

    # ------------------------------------------------------------------
    # Data ingestion
    # ------------------------------------------------------------------

    def write_series(self, row_count: int, *column_data: Any) -> LastraWriter:
        """Buffer + auto-partition series data into row groups.

        ``column_data`` order matches the registration order, each holding at least
        ``row_count`` values. The first ``LONG`` column is the timestamp column: the minimum
        and the maximum of its values in each row group are stored as the group's statistics
        (the data need not be sorted). Without a ``LONG`` column the statistics are written
        as unknown (the minimum and maximum of a signed 64-bit integer).

        Every call appends rows to the same series.
        """
        columns = _check_data("series", self._series_columns, row_count, column_data)
        row_count = int(row_count)
        if self._series_row_count + row_count > 0xFFFFFFFF:
            raise ValueError("a series holds at most 4294967295 rows")
        self._series_row_count += row_count

        ts_col = _first_long_column(self._series_columns)

        for start in range(0, row_count, self._row_group_size):
            end = min(start + self._row_group_size, row_count)
            rg_rows = end - start

            slices: list[Any] = []
            for i, col in enumerate(self._series_columns):
                src = columns[i]
                if col.data_type is DataType.BINARY:
                    slices.append(src[start:end])
                else:
                    slices.append(np.ascontiguousarray(src[start:end]))

            if ts_col >= 0:
                ts_min = int(slices[ts_col].min())
                ts_max = int(slices[ts_col].max())
            else:
                ts_min, ts_max = _INT64_MIN, _INT64_MAX

            compressed = [
                _compress_column(self._series_columns[i], slices[i], rg_rows)
                for i in range(len(self._series_columns))
            ]
            crcs = [zlib.crc32(b) & 0xFFFFFFFF for b in compressed]
            self._row_groups.append(
                _RowGroupData(
                    row_count=rg_rows,
                    ts_min=ts_min,
                    ts_max=ts_max,
                    compressed_columns=compressed,
                    crcs=crcs,
                )
            )
        return self

    def write_events(self, row_count: int, *column_data: Any) -> LastraWriter:
        """Set the events, each array holding at least ``row_count`` values.

        A later call replaces the events of an earlier one. A file with event columns but no
        event rows carries no events section.
        """
        columns = _check_data("event", self._event_columns, row_count, column_data)
        row_count = int(row_count)
        self._events_row_count = row_count
        # Keep the arrays — events compress as a single block on to_bytes().
        self._event_columns_data = columns
        return self

    # ------------------------------------------------------------------
    # Output
    # ------------------------------------------------------------------

    def to_bytes(self) -> bytes:
        """Build and return the full ``.lastra`` blob."""
        has_events = bool(self._event_columns) and self._events_row_count > 0

        # A series with columns but no rows still has one (empty) row group, so that the flat
        # footer has the entries the readers expect.
        row_groups = list(self._row_groups)
        if not row_groups and self._series_columns:
            row_groups.append(self._empty_row_group())
        has_row_groups = len(row_groups) > 1

        flags = FLAG_HAS_FOOTER | FLAG_HAS_CHECKSUMS
        if has_events:
            flags |= FLAG_HAS_EVENTS
        if has_row_groups:
            flags |= FLAG_HAS_ROW_GROUPS

        body = bytearray()

        header = Header(
            version=_format.VERSION,
            flags=flags,
            series_row_count=self._series_row_count,
            series_col_count=len(self._series_columns),
            events_row_count=self._events_row_count if has_events else 0,
            events_col_count=len(self._event_columns) if has_events else 0,
        )
        body.extend(write_header(header))

        body.extend(_desc.write_descriptors(self._series_columns))
        if has_events:
            body.extend(_desc.write_descriptors(self._event_columns))

        data_start = len(body)

        rg_offsets: list[int] = []
        if has_row_groups:
            for rg in row_groups:
                rg_offsets.append(len(body) - data_start)
                for col_data in rg.compressed_columns:
                    body.extend(_int_le(len(col_data)))
                    body.extend(col_data)
        elif row_groups:
            for col_data in row_groups[0].compressed_columns:
                body.extend(_int_le(len(col_data)))
                body.extend(col_data)

        event_offsets: list[int] = []
        event_crcs: list[int] = []
        if has_events:
            for i, col in enumerate(self._event_columns):
                blob = _compress_column(col, self._event_columns_data[i], self._events_row_count)
                event_offsets.append(len(body) - data_start)
                body.extend(_int_le(len(blob)))
                body.extend(blob)
                event_crcs.append(zlib.crc32(blob) & 0xFFFFFFFF)

        footer_start = len(body)
        if has_row_groups:
            body.extend(_int_le(len(row_groups)))
            for i, rg in enumerate(row_groups):
                body.extend(_int_le(rg_offsets[i]))
                body.extend(_int_le(rg.row_count))
                body.extend(_long_le(rg.ts_min))
                body.extend(_long_le(rg.ts_max))
            for rg in row_groups:
                for crc in rg.crcs:
                    body.extend(_int_le(crc))
            for offset in event_offsets:
                body.extend(_int_le(offset))
            for crc in event_crcs:
                body.extend(_int_le(crc))
        elif row_groups:
            rg = row_groups[0]
            pos = 0
            for col_data in rg.compressed_columns:
                body.extend(_int_le(pos))
                pos += 4 + len(col_data)
            for offset in event_offsets:
                body.extend(_int_le(offset))
            for crc in rg.crcs:
                body.extend(_int_le(crc))
            for crc in event_crcs:
                body.extend(_int_le(crc))
        else:
            for offset in event_offsets:
                body.extend(_int_le(offset))
            for crc in event_crcs:
                body.extend(_int_le(crc))

        footer_size = len(body) - footer_start
        if len(body) + 8 > 0xFFFFFFFF:
            raise ValueError("a Lastra file cannot be 4 GiB or larger: its offsets are 32-bit")
        body.extend(_int_le(FOOTER_MAGIC))
        body.extend(_int_le(footer_size))

        return bytes(body)

    def _empty_row_group(self) -> _RowGroupData:
        compressed = [
            _compress_column(col, _empty_column(col.data_type), 0) for col in self._series_columns
        ]
        return _RowGroupData(
            row_count=0,
            ts_min=_INT64_MIN,
            ts_max=_INT64_MAX,
            compressed_columns=compressed,
            crcs=[zlib.crc32(b) & 0xFFFFFFFF for b in compressed],
        )

    def write_to(self, stream: BinaryIO) -> int:
        """Write the blob to ``stream`` and return the number of bytes written."""
        blob = self.to_bytes()
        stream.write(blob)
        return len(blob)


# ----------------------------------------------------------------------
# Internals
# ----------------------------------------------------------------------


def _int_le(value: int) -> bytes:
    return (value & 0xFFFFFFFF).to_bytes(4, "little", signed=False)


def _long_le(value: int) -> bytes:
    return (value & 0xFFFFFFFFFFFFFFFF).to_bytes(8, "little", signed=False)


_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1


def _make_descriptor(
    name: str, data_type: DataType, codec: Codec, metadata: Mapping[str, str] | None
) -> ColumnDescriptor:
    if not isinstance(name, str):
        raise ValueError(  # noqa: TRY004 - every malformed input is a ValueError
            f"a column name must be text, got {name!r}"
        )
    try:
        name_bytes = len(name.encode("utf-8"))
    except UnicodeEncodeError:
        raise ValueError(f"column name {name!r} is not valid UTF-8 (an unpaired surrogate)") from None
    if name_bytes > MAX_NAME_BYTES:
        raise ValueError(
            f"column name of {name_bytes} UTF-8 bytes is longer than the "
            f"{MAX_NAME_BYTES} the descriptor can hold"
        )
    data_type = DataType(data_type)
    codec = Codec(codec)
    if not is_valid_codec(data_type, codec):
        raise ValueError(f"codec {codec.name} is not valid for {data_type.name} column {name!r}")
    meta = dict(metadata) if metadata else {}
    if meta:
        _desc._serialise_metadata(meta, name)  # validates; the descriptor writes it again
    return ColumnDescriptor(codec=codec, data_type=data_type, flags=0, name=name, metadata=meta)


def _first_long_column(columns: list[ColumnDescriptor]) -> int:
    for i, col in enumerate(columns):
        if col.data_type is DataType.LONG:
            return i
    return -1


def _empty_column(data_type: DataType) -> Any:
    if data_type is DataType.LONG:
        return np.empty(0, dtype=np.int64)
    if data_type is DataType.DOUBLE:
        return np.empty(0, dtype=np.float64)
    return []


def _check_data(
    section: str, columns: list[ColumnDescriptor], row_count: int, column_data: tuple[Any, ...]
) -> list[Any]:
    """Validate the arrays handed to write_series / write_events; returns them converted."""
    if not isinstance(row_count, (int, np.integer)) or isinstance(row_count, bool) or row_count < 0:
        raise ValueError(f"row_count must be a non-negative integer, got {row_count!r}")
    row_count = int(row_count)
    if len(column_data) != len(columns):
        raise ValueError(
            f"got {len(column_data)} arrays but {len(columns)} {section} columns are declared"
        )
    out: list[Any] = []
    for col, data in zip(columns, column_data):
        if col.data_type is DataType.BINARY:
            if data is None or isinstance(data, (str, bytes)) or not hasattr(data, "__len__"):
                raise ValueError(
                    f"the {section} column {col.name!r} is BINARY and needs a list of bytes, "
                    f"got {type(data).__name__}"
                )
            values = [data[i] for i in range(min(len(data), row_count))]
            for i, v in enumerate(values):
                if v is None or isinstance(v, bytes):
                    continue
                if not isinstance(v, (bytearray, memoryview)):
                    raise ValueError(  # noqa: TRY004 - every malformed input is a ValueError
                        f"the {section} column {col.name!r} holds a {type(v).__name__}; "
                        f"BINARY values are bytes or None"
                    )
                values[i] = bytes(v)
            if len(values) < row_count:
                raise ValueError(
                    f"the {section} column {col.name!r} has {len(values)} values "
                    f"but {row_count} rows were declared"
                )
            out.append(values)
            continue
        dtype = np.int64 if col.data_type is DataType.LONG else np.float64
        try:
            arr = np.asarray(data, dtype=dtype)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"the {section} column {col.name!r} is {col.data_type.name} and its array "
                f"cannot be read as {np.dtype(dtype).name}: {exc}"
            ) from None
        if arr.ndim != 1:
            raise ValueError(f"the {section} column {col.name!r} needs a 1-D array, got {arr.ndim}-D")
        if arr.shape[0] < row_count:
            raise ValueError(
                f"the {section} column {col.name!r} has {arr.shape[0]} values "
                f"but {row_count} rows were declared"
            )
        out.append(arr)
    return out


def _compress_column(col: ColumnDescriptor, data: Any, count: int) -> bytes:
    if col.data_type is DataType.LONG:
        arr = np.asarray(data, dtype=np.int64)[:count]
        if col.codec is Codec.DELTA_VARINT:
            return delta_varint.encode(arr)
        if col.codec is Codec.RAW:
            return raw.encode_long(arr)
        raise ValueError(f"codec {col.codec.name} is not valid for LONG columns")

    if col.data_type is DataType.DOUBLE:
        arr = np.asarray(data, dtype=np.float64)[:count]
        if col.codec is Codec.ALP:
            return alp.encode(arr)
        if col.codec is Codec.GORILLA:
            return gorilla.encode(arr)
        if col.codec is Codec.PONGO:
            return pongo.encode(arr)
        if col.codec is Codec.RAW:
            return raw.encode_double(arr)
        raise ValueError(f"codec {col.codec.name} is not valid for DOUBLE columns")

    if col.data_type is DataType.BINARY:
        values: Sequence[bytes | None] = data if isinstance(data, list) else list(data)
        values = list(values[:count])
        if col.codec is Codec.VARLEN:
            return varlen.encode(values, varlen.COMPRESSION_NONE)
        if col.codec is Codec.VARLEN_ZSTD:
            return varlen.encode(values, varlen.COMPRESSION_ZSTD)
        if col.codec is Codec.VARLEN_GZIP:
            return varlen.encode(values, varlen.COMPRESSION_GZIP)
        raise ValueError(f"codec {col.codec.name} is not valid for BINARY columns")

    raise ValueError(f"unsupported data_type {col.data_type}")
