# Capabilities — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-22
> Conflicts with this document are defects. Fix them here first.

Use capabilities to answer "what can this node do right now?"

```bash
qrdb --server https://db.example.com:63002 admin capabilities
qrdb --server https://db.example.com:63002 admin capabilities --output json
```

If a feature is `false`, check build tags, run mode and configuration. For
example, etcd requires the etcd build tag and raft mode; cluster, backup and
rebalance require raft mode; vector and time-series require their build tags;
mvcc, watch and lease can be turned off by config, and a call to one that is off
is refused with the name of the key; lock is `true` only when
transaction, lease and watch all are; rag requires a vector build and at least one provider
under `embedding.providers`; on a raft node, a feature the
configured state machine does not serve is `false`.

The `wireVersion` row is the wire protocol revision the node speaks. A client
built against wire version N reads it from `qrdb admin capabilities` (or
`CapabilitiesResponse.WireVersion` in the Go SDK) and compares: an equal value
means the same schema; a different value means a breaking wire change lies
between them, so upgrade the older side. It changes only on a breaking schema
change, not on every release.

The feature target is `make integration-test-capabilities`. Its matrix entry is
the `[capabilities](../../docs/capabilities/)` row in
`test/integration/COVERAGE.md`.
