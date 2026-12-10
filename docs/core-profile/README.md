# Core profile

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

The smallest `qrdbd` a deployment can build: the key-value store on Raft with the JSON codec and nothing else. The engines and APIs gated by `qrdb_*` tags (`qrdb_sql`, `qrdb_mysql`, `qrdb_pgsql`, `qrdb_vector`, `qrdb_ts`, `qrdb_vlog`, `qrdb_etcd`, `qrdb_fts`) are absent from it. The default release build keeps its tag set. See also `lean-node-build` ([run-modes/](../run-modes/)).

## Acceptance

`make build-core` builds `qrdbd` with `MIN_TAGS` (`codec_json raft`); every optional engine and API is absent from it, and the default release build is unchanged.

Acceptance: a buildgate test starts the core binary and finds every optional engine and API absent with a typed error naming its tag.
