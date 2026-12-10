Changed:

- **Breaking for go-quicbaas: an unknown backup provider is refused with `*config.ValidationError` (#1863).** `NewStandaloneNode` and `NewClusteredNode` refuse a `backup.destination` that names no registered go-objstore provider while the configuration loads, with `*config.ValidationError` on field `backup.destination.provider` (wrapping `*objstore.UnsupportedProviderError`), not `*lifecycle.BackupDestinationError` as before. An embedder that matches the old type with `errors.As` no longer matches; match `*config.ValidationError` or `*objstore.UnsupportedProviderError`.
