# Capabilities — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Use capabilities to answer "what can this node do right now?"

```bash
qrdb --server https://db.example.com:63002 --ca-file ca.pem \
     --cert-file client.pem --key-file client-key.pem admin capabilities
qrdb --server https://db.example.com:63002 --ca-file ca.pem \
     --cert-file client.pem --key-file client-key.pem admin capabilities --output json
```

If a feature is `false`, check build tags, run mode and configuration. For
example, etcd requires the etcd build tag and raft mode; cluster, backup and
rebalance require raft mode; vector, time-series, SQL, MySQL, PostgreSQL and
full-text search require their build tags; mvcc, watch and lease can be turned
off by config; lock is `true` only when transaction, lease and watch all are; on
a raft node, a feature the configured state machine does not serve is `false`.

RAG needs the vector build tag and an entry in `embedding.providers`. The table
output does not show it; read `rag` from `--output json`.

Each `activeFeature` row names a gated cluster feature the node is using. During
a rolling upgrade a new feature appears here once the cluster has activated it.

The `wireVersion` row is the wire protocol revision the node speaks. A client
built against wire version N reads it from `qrdb admin capabilities` (or
`CapabilitiesResponse.WireVersion` in the Go SDK) and compares: an equal value
means the same schema; a different value means a breaking wire change lies
between them, so upgrade the older side. It changes only on a breaking schema
change, not on every release.
