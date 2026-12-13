# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog 1.1.0](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- The format specification is kept in [`lastra-java`](https://github.com/QTSurfer/lastra-java/blob/master/FORMAT.md); `FORMAT.md` here points to it.
- The upgrade note of 0.8.5 is corrected: updating `lastra` does update an older `alp-codec`.

## [0.8.5] - 2026-12-12

0.8.4 on PyPI was published from the format review below and does **not** carry this floor: it still
asks for `alp-codec>=0.8`. The floor ships with this release.

### 🔴 Fixed

- The dependency floor is now `alp-codec>=0.8.3` (was `>=0.8`). `alp-codec` 0.8.0,
  0.8.1 and 0.8.2 decode some ALP vectors **wrongly and without any error**: when
  the frame-of-reference deltas of a vector need more than 56 bits (typical for
  prices that went through float32, which carry many decimal places), the group
  fast path of `unpack` read a fixed 8-byte window and lost the high bits, so
  `read_series_double` returned plausible-looking numbers that were not the ones
  written. `alp-codec` 0.8.3 fixes it. The files themselves are correct; only the
  Python read differs.
- `lastra.__version__` now reads the installed package metadata. In 0.8.3 it still
  said `"0.8.2"`.

### ⚠️ Upgrading

`pip install -U lastra` is enough: `alp-codec` 0.8.0-0.8.2 no longer satisfies the requirement, so pip
upgrades it too. (The note published with this release said otherwise, and was wrong.) An environment
that stays on `lastra` 0.8.4 or earlier keeps the `alp-codec` it has: upgrade `lastra`, or run
`pip install -U "alp-codec>=0.8.3"`.

### Added

- Regression test with a 256-row file written by the reference Java encoder whose
  `close` column needs wide bit widths; it reads exactly with `alp-codec>=0.8.3` and
  fails with 0.8.0-0.8.2.

## [0.8.4] - 2026-12-12

Format review: the three implementations were compared with each other and with FORMAT.md,
which had its own mistakes (footer offsets are 32-bit, the multi-group footer order, what the
header counts mean). The wire format is unchanged; every file written by 0.8.3 still reads.

### 🔴 Fixed

- `LastraReader` no longer fails with `IndexError`, `OverflowError` or a NumPy error on a damaged or
  hostile file: header, descriptor, footer, frame and decoded-size checks all end in a `ValueError`
  that says what is wrong. Row-group counts must add up to the header's row count.
- The header's event counts are only read when `FLAG_HAS_EVENTS` is set. Java 0.8.1 to 0.8.6 left
  `eventsColCount` set on a file with declared but unwritten event columns, and this reader then
  mis-parsed the footer.
- Files written by Java 0.8.1 to 0.8.6 with several row groups **and** events (footer without the
  event entries) are read; their event columns have no checksum to verify.
- Files with the 4-byte legacy trailer and several row groups (found by walking the data) and
  zero-row series as older writers left them (no data, empty footer) are read.
- `DELTA_VARINT` decoding wraps at 64 bits like the Java codec: a column with `Long.MIN_VALUE`
  next to `Long.MAX_VALUE` raised `OverflowError`.
- Row-group statistics are the real minimum and maximum of the first `LONG` column (they were the
  first and last value, and `0`/`0` without a `LONG` column); without one they are the signed 64-bit
  limits, as in Java.
- A series with columns and no rows is written as one empty row group in the flat layout (it had no
  footer entries).
- `read_row_group_*(0, ...)` on a file without row groups returns the whole series; a negative or
  out-of-range index is refused (it used to wrap around).

### Added

- `LastraReader.from_bytes(data, max_rows=...)` / `from_stream(..., max_rows=...)`: refuse a file that
  declares more rows. The header alone decides allocations, so use it for files from outside.
- `LastraReader.flags`.
- Writer validation, with the column in the message: names over 255 UTF-8 bytes, codecs that do not fit
  the type, metadata outside the shared subset, arrays that do not match the columns, a negative row
  count and a row group size below 1 raise `ValueError`.
- Metadata values may contain `:` (`"2026-12-12T10:00:00"`); keys still may not. Metadata is written in
  the map's iteration order and the reader never fails because of it.
- A file without `FLAG_HAS_FOOTER` is refused when opened.
- A shared corpus of 26 files written by lastra-java, with conformance, byte-exact and fuzz tests
  (see CONTRIBUTING.md). `__version__` now matches the package version.

### Changed

- `write_series` converts each column once instead of once per row group.

## [0.8.3] - 2026-05-06

### 🔴 Fixed

- `LastraWriter.write_series()` now accumulates `series_row_count` across calls
  instead of overwriting it on every invocation. Pre-0.8.3, when `write_series`
  was called more than once on the same writer (streaming-append usage), the
  footer recorded only the last call's count, and full-series reads via
  `LastraReader.read_series_long` / `read_series_double` raised
  `ValueError: could not broadcast input array from shape (X,) into shape (Y,)`
  because the result buffer was sized from that under-count while per-row-group
  slices fed it the full data. Single-call usage is unaffected. Per-row-group
  reads (`read_row_group_long` / `row_group_stats`) were already correct — only
  the aggregate `series_row_count` was wrong. Mirrors the `lastra-java` 0.8.2
  fix for the same bug.

### 🧪 Tests

- New `test_multiple_write_series_calls_accumulate` covers the streaming-append
  pattern: 4 × `write_series(100, ts, v)` → 4 row groups, validates the
  accumulated `series_row_count`, per-RG stats, full-series concatenation, and
  per-RG selective reads. Mirrors `lastra-java`'s `testMultipleWriteSeriesCallsAccumulate`
  and `lastra-ts`'s `Multiple writeSeries() calls` suite.

### 📝 Docs

- `FORMAT.md`: dropped pre-creation framing now that the package exists.

## [0.8.2] - 2026-04-26

### 📝 Docs

- README status reads version-agnostic (defers to the PyPI badge for the
  current version).

## [0.8.1] - 2026-04-26

### 📝 Docs

- README uses absolute URLs and drops pre-release language.

## [0.8.0] - 2026-04-26

### ✨ Added

- Initial public release. Python reader and writer for the Lastra columnar
  time-series format, bit-exact compatible with `lastra-java` and `lastra-ts`.
- `LastraReader` with full support for series and event sections, row groups
  with per-RG stats, footer-trailer-driven Range-friendly reads, and CRC32
  per-column verification.
- `LastraWriter` with auto-partitioning into row groups, codec selection per
  column, and metadata propagation.
- Codecs: `RAW`, `DELTA_VARINT`, `ALP` (via `alp-codec`), `GORILLA`, `PONGO`,
  and the `VARLEN` family (`VARLEN`, `VARLEN_ZSTD`, `VARLEN_GZIP`) for binary
  columns.
- Adapters for `pandas`, `polars`, and `pyarrow` (optional extras).
- GitHub Actions release workflow that publishes to PyPI on tag push.

[Unreleased]: https://github.com/QTSurfer/lastra-py/compare/0.8.5...HEAD
[0.8.5]: https://github.com/QTSurfer/lastra-py/compare/0.8.4...0.8.5
[0.8.4]: https://github.com/QTSurfer/lastra-py/compare/0.8.3...0.8.4
[0.8.3]: https://github.com/QTSurfer/lastra-py/compare/0.8.2...0.8.3
[0.8.2]: https://github.com/QTSurfer/lastra-py/compare/0.8.1...0.8.2
[0.8.1]: https://github.com/QTSurfer/lastra-py/compare/0.8.0...0.8.1
[0.8.0]: https://github.com/QTSurfer/lastra-py/releases/tag/0.8.0
