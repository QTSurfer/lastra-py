"""Lastra columnar time series format — Python implementation.

Public API::

    from lastra import LastraReader, RowGroupStats, Header, ColumnDescriptor
    from lastra.format import Codec, DataType, FLAG_HAS_FOOTER, ...

The wire format is specified in FORMAT.md, kept in lastra-java, and matches
lastra-java and lastra-ts byte for byte.
"""

from importlib import metadata as _metadata

from .format import Codec, ColumnDescriptor, DataType, Header
from .reader import LastraReader, RowGroupStats
from .writer import DEFAULT_ROW_GROUP_SIZE, LastraWriter

try:
    __version__ = _metadata.version("lastra")
except _metadata.PackageNotFoundError:  # source tree that is not installed
    __version__ = "0.0.0+unknown"

__all__ = [
    "DEFAULT_ROW_GROUP_SIZE",
    "Codec",
    "ColumnDescriptor",
    "DataType",
    "Header",
    "LastraReader",
    "LastraWriter",
    "RowGroupStats",
    "__version__",
]
