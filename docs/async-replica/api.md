# Async Replica — API Reference

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
> This is a Go library only: no server offers it.

The exported surface of the Go package
`github.com/jeremyhahn/go-qrdb/pkg/replica`. There is no other API: `qrdbd`
serves no REST route, gRPC or QUIC method or MCP tool for an async replica, and
the SDK does not re-export the package. Tasks are in [user.md](user.md).

## Shipper

```go
func NewShipper(ctx context.Context, cfg Config) (*Shipper, error)
func (s *Shipper) Run(ctx context.Context) error
func (s *Shipper) Status() Status
func (s *Shipper) Promote(ctx context.Context, epoch int64) (Promotion, error)
func (s *Shipper) Replica() *Replica

type Promotion struct {
	Epoch           int64
	AppliedRevision int64
}
```

### `Config`

These are Go fields; no configuration file key or environment variable sets
them.

| Field | Default | Meaning |
|---|---|---|
| `Source` | required | the change stream to ship |
| `Store` | required | the replica's `kvstore.KVStore`, written by the shipper only |
| `SourcePrefix` | empty | stripped from each source key; a key outside it is not shipped |
| `TargetPrefix` | empty | put in place of `SourcePrefix` |
| `PositionKey` | `DefaultPositionKey` | replica-store key of the resume position |
| `EpochKey` | `DefaultEpochKey` | replica-store key of the fencing epoch |
| `Epoch` | 0 | the source's fencing epoch; a promote must name a higher one |
| `MaxLag` | 0, no bound | the lag bound `Status.WithinBound` reports against |
| `PollInterval` | 100ms | how often `Run` samples the source revision |
| `RetryInterval` | 500ms | the wait before a stream that ended is reopened |
| `Now` | `time.Now` | the clock |

`NewShipper` refuses a missing `Source` or `Store`, equal `PositionKey` and
`EpochKey`, either of them under a non-empty `TargetPrefix`, a `TargetPrefix`
under `StateKeyPrefix`, and a stored position or epoch that is not a
non-negative decimal integer.

One revision sample is bounded by `MaxLag`, or by 5s when `MaxLag` is 0.
`EtcdSource` also bounds each revision read to 5s.

### `Status`

| Field | Meaning |
|---|---|
| `SourceRevision` | latest source revision seen |
| `AppliedRevision` | highest source revision applied |
| `ResumeRevision` | persisted position; a restart resumes after it |
| `RevisionLag` | `SourceRevision - AppliedRevision`, never negative |
| `OldestUnappliedAge` | how long the oldest known unapplied change has waited |
| `MaxLag`, `WithinBound` | the bound, and whether it holds |
| `Streaming` | a source stream is open |
| `LastError` | the sample error while sampling fails, else the last stream or apply error |
| `Epoch`, `Promoted` | the replica's fencing epoch (0 until promoted), and whether it is promoted |
| `RefusedKeys`, `LastRefusedKey` | shipped keys skipped as replica state keys |

## Sources

```go
type Source interface {
	WatchFrom(ctx context.Context, startRev int64) (watch.Watcher, error)
	CurrentRevision() int64
}

type RevisionRefresher interface {
	RefreshRevision(ctx context.Context) error
}

type HubSource struct {
	Hub     *watch.Hub
	History watch.HistoryReplayer
	Prefix  string
}

// Build tag qrdb_etcd.
type EtcdSource struct {
	Client *clientv3.Client
	Prefix string
	// unexported fields
}
```

`HubSource` is a `Source`. `*EtcdSource` is a `Source` and a
`RevisionRefresher`: its `CurrentRevision` answers from a cache and never reads
the network, and the shipper calls `RefreshRevision` every `PollInterval`.

## Replica view and fence

```go
func NewReplica(store kvstore.KVStore) *Replica

func OpenFence(ctx context.Context, store kvstore.KVStore, key string) (*Fence, error)
func (f *Fence) Epoch() int64
func (f *Fence) Raise(ctx context.Context, epoch int64) error
func (f *Fence) Check(epoch int64) error
func (f *Fence) Writer(store kvstore.KVStore, epoch int64) *FencedStore
```

`Replica` and `FencedStore` are `kvstore.KVStore`s that guard `Put` and
`Delete`; every other method passes through. Neither is a
`kvstore.AtomicKVStore`, even over a store that is one.

`OpenFence` uses `DefaultEpochKey` when `key` is empty, and a store without an
epoch is at 0. `Raise` waits for writes already admitted, refuses an epoch not
above the current one, and stores the new epoch before it takes effect.
`Check` and a `FencedStore` refuse an epoch below the fence's.

## State keys

| Constant | Value |
|---|---|
| `StateKeyPrefix` | `"\x00replica/"` |
| `DefaultPositionKey` | `"\x00replica/position"` |
| `DefaultEpochKey` | `"\x00replica/epoch"` |

Both values are stored as decimal text. The shipper never ships into a state
key, so a promoted source's epoch does not reach the replica on failback.

## Errors

| Error | Returned when |
|---|---|
| `ErrReadOnlyReplica` | a client writes to a replica that is not promoted, or to a `NewReplica` view |
| `ErrResyncRequired` | `Run`: the source reported a compaction |
| `*FenceError` (`Op`, `Epoch`, `Current`) | a write, ship, raise or promote is refused for its epoch; matches `ErrFenced` with `errors.Is` |
| `ErrFenced` | the sentinel every `FenceError` matches |

`Run` returns the context's error when its context ends. It retries every
other stream or apply error.

### Error texts

| Text | Cause |
|---|---|
| `qrdb/replica: database is a read-only replica` | `ErrReadOnlyReplica` |
| `qrdb/replica: source compacted past the replica position; resync required` | `ErrResyncRequired`; `Run` adds the position and the floor |
| `qrdb/replica: <op> at epoch <n> refused: fenced at epoch <m>` | `FenceError`; `<op>` is `ship`, `promote`, `raise`, `write`, `put` or `delete` |
| `qrdb/replica: Source and Store are required` | `NewShipper` without one of them |
| `qrdb/replica: sample source revision: ...` | in `Status.LastError`: the source revision could not be read |
