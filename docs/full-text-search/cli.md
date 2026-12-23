# Full-Text Search — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

**No CLI surface.** Full-text search has no `qrdb` verb group. It is reachable
only by importing `pkg/fts` in-process, in a build carrying the `qrdb_fts` tag.

The only CLI-visible trace of the feature is capability reporting:

```bash
qrdb admin capabilities
```

The verb takes no arguments and has no flags of its own. Its `fts` row reads
`true` when the connected node was built with `WITH_QRDB_FTS=1`, and `false`
otherwise. With the global flag `--output json` or `--output yaml` (default
`table`) the same value is the `fts` field.

Building `bin/qrdbd` and `bin/qrdb` with FTS compiled in (`WITH_QRDB_FTS`
defaults to `0`):

```bash
make build WITH_QRDB_FTS=1
```

A CLI surface follows the SDK surface, which does not exist. See
[api.md](api.md) and [architecture.md](architecture.md#sdk-exposure-gap).
