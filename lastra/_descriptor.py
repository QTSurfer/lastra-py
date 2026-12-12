"""Column descriptor encode/decode.

The descriptor wire layout is documented in ``FORMAT.md``. Header values
match the lastra-java reference byte-for-byte, including the deliberately
minimal JSON metadata format (``{"k":"v",...}`` — no escapes, no nested
structures, no whitespace) described in ``FORMAT.md``.
"""

from __future__ import annotations

from collections.abc import Mapping

from . import format as _format
from .format import Codec, ColumnDescriptor, DataType

# Bit set in colFlags when the descriptor carries metadata bytes.
_COL_FLAG_HAS_METADATA = 0x02


class _Cursor:
    """Tiny helper for advancing through a byte buffer with bounds checking."""

    __slots__ = ("buf", "pos")

    def __init__(self, buf: bytes, pos: int = 0) -> None:
        self.buf = buf
        self.pos = pos

    def read(self, n: int) -> bytes:
        end = self.pos + n
        if end > len(self.buf):
            raise ValueError(
                f"truncated column descriptor: needed {n} bytes at pos {self.pos}, "
                f"only {len(self.buf) - self.pos} remaining"
            )
        chunk = self.buf[self.pos : end]
        self.pos = end
        return chunk

    def read_u8(self) -> int:
        return self.read(1)[0]

    def read_u16_le(self) -> int:
        return int.from_bytes(self.read(2), "little", signed=False)


# What Java's String.trim() removes: every character up to U+0020.
_TRIM = "".join(chr(i) for i in range(0x21))
_FORBIDDEN_IN_KEY = ('"', ",", ":", "\\")
_FORBIDDEN_IN_VALUE = ('"', ",", "\\")


def _describe(ch: str) -> str:
    return f"U+{ord(ch):04X}" if ord(ch) < 0x20 or ch in ('"', "\\") else repr(ch)


def _check_text(kind: str, column: str, key: str, text: str, forbidden: tuple[str, ...]) -> None:
    for ch in text:
        if ch in forbidden or ord(ch) < 0x20:
            raise ValueError(
                f"metadata {kind} {key!r} of column {column!r} contains a forbidden character "
                f"({_describe(ch)}); {kind}s cannot contain {' '.join(forbidden)} or control characters"
            )
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError(
            f"metadata {kind} {key!r} of column {column!r} is not valid UTF-8 (an unpaired surrogate)"
        ) from None


def _serialise_metadata(meta: Mapping[str, str], column: str = "?") -> bytes:
    """Encode a metadata map as the flat ``{"k":"v",...}`` object of FORMAT.md.

    The three readers do not parse metadata alike, so the writer stays inside the
    subset all of them read the same way and refuses anything else: keys are not
    empty and contain none of ``" , : \\`` nor control characters; values contain none
    of ``" , \\`` nor control characters (a ``:`` is fine in a value); the encoded
    object is at most 65535 bytes. Keys are written in the iteration order of the map.
    """
    parts: list[str] = []
    for k, v in meta.items():
        if not isinstance(k, str) or not k:
            raise ValueError(f"metadata of column {column!r} has an empty or non-text key: {k!r}")
        if not isinstance(v, str):
            raise ValueError(  # noqa: TRY004 - every malformed input is a ValueError
                f"metadata value of key {k!r} of column {column!r} is not text: {v!r}"
            )
        _check_text("key", column, k, k, _FORBIDDEN_IN_KEY)
        _check_text("value", column, k, v, _FORBIDDEN_IN_VALUE)
        parts.append(f'"{k}":"{v}"')
    out = ("{" + ",".join(parts) + "}").encode("utf-8")
    if len(out) > _format.MAX_METADATA_BYTES:
        raise ValueError(
            f"metadata of column {column!r} encodes to {len(out)} bytes; "
            f"the limit is {_format.MAX_METADATA_BYTES}"
        )
    return out


def _parse_metadata(blob: bytes) -> dict[str, str]:
    """Inverse of :func:`_serialise_metadata`, and lenient: it never fails.

    A pair that cannot be parsed is skipped and a blob that is not an object reads as
    an empty map, so a file is never rejected because of its metadata.
    """
    text = blob.decode("utf-8", errors="replace").strip(_TRIM)
    if not (text.startswith("{") and text.endswith("}")):
        return {}
    text = text[1:-1]
    if not text.strip(_TRIM):
        return {}
    out: dict[str, str] = {}
    for pair in text.split(","):
        key, sep, value = pair.partition(":")
        if not sep:
            continue
        key = key.strip(_TRIM).replace('"', "")
        value = value.strip(_TRIM).replace('"', "")
        if key:
            out[key] = value
    return out


def write_descriptor(desc: ColumnDescriptor) -> bytes:
    """Serialise one descriptor to its wire bytes."""
    name_bytes = desc.name.encode("utf-8")
    if len(name_bytes) > _format.MAX_NAME_BYTES:
        raise ValueError(
            f"column name {desc.name!r} encodes to {len(name_bytes)} bytes "
            f"but the descriptor only stores 1 byte for nameLen"
        )

    col_flags = _COL_FLAG_HAS_METADATA if desc.metadata else 0

    out = bytearray()
    out.append(int(desc.codec) & 0xFF)
    out.append(int(desc.data_type) & 0xFF)
    out.append(col_flags & 0xFF)
    out.append(len(name_bytes))
    out.extend(name_bytes)

    if col_flags & _COL_FLAG_HAS_METADATA:
        meta_bytes = _serialise_metadata(desc.metadata, desc.name)
        out.extend(len(meta_bytes).to_bytes(2, "little", signed=False))
        out.extend(meta_bytes)

    return bytes(out)


def read_descriptor(buf: bytes, pos: int = 0) -> tuple[ColumnDescriptor, int]:
    """Parse one descriptor starting at ``pos``. Returns ``(descriptor, next_pos)``."""
    cursor = _Cursor(buf, pos)
    codec_id = cursor.read_u8()
    type_id = cursor.read_u8()
    col_flags = cursor.read_u8()
    name_len = cursor.read_u8()
    name = cursor.read(name_len).decode("utf-8", errors="replace")

    metadata: dict[str, str] = {}
    if col_flags & _COL_FLAG_HAS_METADATA:
        meta_len = cursor.read_u16_le()
        metadata = _parse_metadata(cursor.read(meta_len))

    desc = ColumnDescriptor(
        codec=Codec(codec_id),
        data_type=DataType(type_id),
        flags=col_flags,
        name=name,
        metadata=metadata,
    )
    return desc, cursor.pos


def write_descriptors(descriptors: list[ColumnDescriptor]) -> bytes:
    """Serialise a list of descriptors back-to-back."""
    return b"".join(write_descriptor(d) for d in descriptors)


def read_descriptors(buf: bytes, count: int, pos: int = 0) -> tuple[list[ColumnDescriptor], int]:
    """Parse exactly ``count`` descriptors starting at ``pos``."""
    out: list[ColumnDescriptor] = []
    for _ in range(count):
        desc, pos = read_descriptor(buf, pos)
        out.append(desc)
    return out, pos
