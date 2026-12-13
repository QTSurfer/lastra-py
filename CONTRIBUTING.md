# Contributing

## Tests

```
pip install -e '.[dev]'
pytest -q
```

## The shared test corpus

`tests/fixtures/corpus` holds a catalogue of small `.lastra` files and a `manifest.json` that says
what each one contains (flags, rows, columns, codecs, metadata, row-group statistics, the SHA-256
of every decoded column and how its values are generated). The same folder is kept in `lastra-java`
(`src/test/resources/corpus`) and `lastra-ts` (`test/fixtures/corpus`).

The files are **written by lastra-java** (the canonical writer) and copied here unchanged; do not
edit them by hand. Here:

- `tests/test_corpus.py` reads every file with this library and checks it against the manifest,
  checks the files against [FORMAT.md](https://github.com/QTSurfer/lastra-java/blob/master/FORMAT.md) (kept in
  `lastra-java`) with a parser that shares no code with the reader
  (`tests/_conformance.py`), and rebuilds every byte-exact scenario with `LastraWriter`, comparing
  the bytes with the committed file;
- `tests/test_corpus_fuzz.py` truncates, overwrites and bit-flips every file and requires a
  `ValueError` (never an `IndexError` or a NumPy error).

To regenerate after a deliberate change of the format or the scenarios, follow `CONTRIBUTING.md` in
`lastra-java`, then copy `src/test/resources/corpus/*` over `tests/fixtures/corpus/` and run `pytest`.
A scenario whose committed bytes change means the canonical writer's output changed: this writer must
follow, and the change goes in the changelog.
