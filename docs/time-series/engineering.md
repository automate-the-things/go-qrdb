# Time Series — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

> **Build-tag gated: `qrdb_ts`** (`WITH_QRDB_TS=1`, the default). Without it
> the CLI verb group and `pkg/timeseries` are compiled out, `pkg/capabilities`
> does not register `timeSeries`, and the transports, whose handlers are always
> compiled, answer unimplemented.

## Exported surface

`sdk/go`:

```go
func (c *Client) TimeSeries() transport.TimeSeriesClient
```

`sdk/go/transport`:

```go
type TimeSeriesClient interface {
	TSWrite(ctx context.Context, point *TSDataPoint) error
	TSWriteBatch(ctx context.Context, points []TSDataPoint) error
	TSWritePoint(ctx context.Context, point *TSDataPoint) error
	TSQuery(ctx context.Context, req *TSQueryRequest) (*TSQueryResponse, error)
	TSAggregate(ctx context.Context, req *TSAggregateRequest) (*TSAggregateResponse, error)
	TSRichQuery(ctx context.Context, req *TSRichQueryRequest) (*TSRichQueryResponse, error)
	TSDeleteSeries(ctx context.Context, req *TSDeleteRequest) (*TSDeleteResponse, error)
	TSGetRetention(ctx context.Context, req *TSGetRetentionRequest) (*TSGetRetentionResponse, error)
	TSSetRetention(ctx context.Context, req *TSSetRetentionRequest) error
	TSListMetrics(ctx context.Context, req *TSListMetricsRequest) (*TSListMetricsResponse, error)
}
```

### Types

```go
type TSTag struct{ Key, Value string }

type TSDataPoint struct {
	Metric      string  `json:"metric"`
	Value       float64 `json:"value"`
	TimestampNs int64   `json:"timestamp_ns"`
	Tags        []TSTag `json:"tags,omitempty"`
}

type TSQueryRequest struct {
	Metric      string  `json:"metric"`
	StartNs     int64   `json:"start_ns"`
	EndNs       int64   `json:"end_ns"`
	Tags        []TSTag `json:"tags,omitempty"`
	Limit       int32   `json:"limit,omitempty"`
	Descending  bool    `json:"descending,omitempty"`
	Consistency string  `json:"consistency,omitempty"`
}
type TSQueryResponse struct{ Points []TSDataPoint }

type TSAggregateRequest struct {
	Metric      string  `json:"metric"`
	StartNs     int64   `json:"start_ns"`
	EndNs       int64   `json:"end_ns"`
	Function    AggFunc `json:"function"`
	IntervalNs  int64   `json:"interval_ns,omitempty"`
	Consistency string  `json:"consistency,omitempty"`
}
type TSAggResult struct {
	TimestampNs int64   `json:"timestamp_ns"`
	Value       float64 `json:"value"`
	Count       int64   `json:"count"`
}
type TSAggregateResponse struct{ Results []TSAggResult }

type TSRichQueryRequest struct {
	Metric      string   `json:"metric"`
	StartNs     int64    `json:"start_ns"`
	EndNs       int64    `json:"end_ns"`
	Tags        []TSTag  `json:"tags,omitempty"`
	Aggregation AggFunc  `json:"aggregation,omitempty"`
	IntervalNs  int64    `json:"interval_ns,omitempty"`
	GroupBy     []string `json:"group_by,omitempty"`
	Limit       int      `json:"limit,omitempty"`
	Percentile  float64  `json:"percentile,omitempty"`
	Consistency string   `json:"consistency,omitempty"`
}
type TSRichQueryResponse struct {
	Metric          string
	Tags            []TSTag
	Points          []TSDataPoint
	AggregatedValue *float64          `json:"aggregated_value,omitempty"`
	GroupedResults  []TSGroupedResult `json:"grouped_results,omitempty"`
}
type TSGroupedResult struct {
	Tags            []TSTag
	Points          []TSDataPoint
	AggregatedValue *float64
}

type TSDeleteRequest struct {
	Metric  string  `json:"metric"`
	Tags    []TSTag `json:"tags,omitempty"`
	StartNs *int64  `json:"start_ns,omitempty"` // nil: from the earliest timestamp
	EndNs   *int64  `json:"end_ns,omitempty"`   // nil: to the largest timestamp
}
type TSDeleteResponse struct{}

type TSRetentionPolicy struct {
	DurationNs   int64   `json:"duration_ns"`
	ResolutionNs int64   `json:"resolution_ns,omitempty"`
	Aggregation  AggFunc `json:"aggregation,omitempty"`
}
type TSGetRetentionRequest  struct{ Metric string }
type TSGetRetentionResponse struct{ Policy *TSRetentionPolicy }
type TSSetRetentionRequest  struct{ Metric string; Policy *TSRetentionPolicy }

type TSListMetricsRequest  struct{ Prefix string; Limit int32; Consistency string }
type TSListMetricsResponse struct{ Metrics []string }
```

### Aggregation functions

`AggFunc` is a `uint8` with **explicit numeric values**. The numbering is part
of the contract: a stored retention policy encodes it as one byte
(`pkg/timeseries/storage.go`), and the SDK types and QUIC's JSON methods carry
it as a number. REST and MCP take names and gRPC has its own enum
([api.md](api.md#wire-forms-per-transport)).

| Constant | Value |
|---|---|
| `AggNone` | 0 |
| `AggAvg` | 1 |
| `AggSum` | 2 |
| `AggMin` | 3 |
| `AggMax` | 4 |
| `AggCount` | 5 |
| `AggPercentile` | 6 |
| `AggFirst` | 7 |
| `AggLast` | 8 |

`AggPercentile` reads `TSRichQueryRequest.Percentile`; it is meaningless on
`TSAggregateRequest`, which carries no percentile field.

## Invariants

- **All timestamps are nanoseconds** (`TimestampNs`, `StartNs`, `EndNs`,
  `IntervalNs`, `DurationNs`, `ResolutionNs`). The one exception is MCP's
  `qrdb_ts_set_retention_policy`, which takes `duration_seconds` and
  `resolution_seconds`.
- **Ranges are `[start_ns, end_ns]`** — both ends inclusive.
- **Every range stays inside one metric.** The key range of `disk` holds no key
  of `disk:0`; see [Persistence](#persistence). In the layout of the previous
  release it can, so while a group is in that layout `Query`, `QueryRich` and
  `Aggregate` skip a point stored under another metric before they count or
  return it.
- **`AggFunc` values are fixed numbers** on the SDK types and in a stored
  retention policy. Renumbering them is a breaking wire and disk change. The
  other transports' forms are in [api.md](api.md#wire-forms-per-transport).
- **`TSWrite` and `TSWritePoint` are both single-point writes** with distinct
  permissions (`timeseries:write`, `timeseries:write_point`). They are separate
  RPCs on every transport; treat `TSWritePoint` as the narrower grant.
- **Retention is per metric and is intended as a downsampling policy**, not
  just a delete horizon: `duration_ns` bounds age, `resolution_ns` sets
  downsampled resolution, and `aggregation` chooses the function that would
  produce the downsampled value. **`duration_ns` is enforced;
  `resolution_ns`/`aggregation` are not**; see
  [architecture.md](architecture.md#retention-enforcement).
- **A metric's retention is its policy's `duration_ns`, or the default.** A
  metric with no policy, or with a policy whose `duration_ns` is zero, is
  swept at `timeseries.default_retention` (seconds), which `cmd/qrdbd` and
  `sdk/go/node` pass to the scheduler through `server.WithDefaultRetention`.
  Zero, the default, keeps such a metric's points; a policy's non-zero
  duration always wins (`retentionScheduler.retentionFor`).
- **`TSDeleteSeries` is bounded by its request**: metric, optionally tags,
  optionally a time range. With no range it deletes the whole series. The
  default end is the largest timestamp, 2^63-1, a constant: the points a
  command removes do not depend on when a replica applies it.
- **A bound the caller gave is never read as no bound.** A missing bound is
  nil, or an absent field, on every transport; any number is a bound, 0 (1970)
  and the times before it included. A marked delete command names both bounds.
  A command without the marker cannot carry an end of 0, and the keys it works
  on sort the times before 1970 after the later ones. It cannot carry a start
  of 0 as a bound either, and a delete without an end would end at the clock
  of each replica. So until the feature is active the service runs a delete
  that has an end and lies whole on one side of 1970: no start or one above 0
  with an end above 0, or a start below 0 with an end below -1. It refuses any
  other range, and a retention run with a cutoff of 0 or below, with
  `*feature.NotActiveError`.
- **A retention cutoff past 2^63-1 ns is refused** with
  `*service.RetentionCutoffError`: a command cannot carry it.
- **A marked command needs `timeseries-data` too.** It may store the layout
  record, so a delete or a retention run is refused, like a write, until that
  feature is active.
- **A range outside the timestamps holds no point.** A range that ends before
  the smallest timestamp or starts after the largest one reads and deletes
  nothing; the service proposes no command for such a delete.
- **A `statemachine.TimeSeriesStore` says that it takes exact bounds** by its
  method `DeleteSeriesRange`, which has the parameters of `DeleteSeries`. A
  marked delete goes there. `DeleteSeries` has always been given a 0 for a
  missing bound, so it gets the unmarked ones only, and a marked delete is
  refused by a store without the other method.
- **Buckets are counted from 1970 and have one width.** A time before 1970 lies
  in the bucket that starts at or before it, never in the one of a later time
  on the other side.
- **A client does not know the wire version of its server.** A server of
  version 3 reads a bound of 0 or less as no bound, and its MCP tool rounds a
  bound that a float64 cannot hold. The SDK transports send such a range in a
  form that server refuses before its service is called (`sdk/go/transport/internal/tsrange`); the forms are in
  [api.md](api.md#capability-matrix).
- **A refusal at apply is an answer.** A committed command that the store
  refuses, a reversed range for one, is answered with that refusal, and the
  shard applies the next command.
- **The key layout changes only behind a feature gate.** `TimeSeriesService`
  marks every write, delete and retention command once the group activates
  `timeseries-compound-keys`; a standalone node marks from its first command.
  A command without the marker, which is every command already in a log, is
  applied by the rules of the binaries before it: the previous layout, other
  metrics in a delete's or a sweep's key range removed too, and a delete's
  default end taken from the applying replica's clock. So an old and a new
  member treat one command alike.
- **A store never goes back to the previous layout.** The first marked write,
  delete or retention command stores a layout record in the reserved 0x00
  namespace (`timeseries.IsLayoutRecord` tells it), which no client key-value command
  can read or change; snapshots carry it. Once it is there,
  a command without the marker uses the new layout too, so a command proposed
  before the switch and ordered after it adds no point that no read returns.
- **A read takes its layout from the same record**, never from what the serving
  node knows of the feature: nodes learn of an activation at different times,
  and two linearizable reads at one applied index must agree. Until the first
  marked command is applied, reads return the points of the previous layout.
- **Time-series keys live under reserved prefixes** (`ts:`, `idx:metric:`,
  `idx:tag:`, `retention:`) and are granted **no** enumeration escape — the
  subsystem reads through `pkg/timeseries`, never through KV enumeration.
  They are therefore invisible to `kv list`/`kv scan` and unreachable by
  `kv restore`.
- **Metric names are capped at `timeseries.max_metrics` per shard.**
  `TimeSeriesService` (`pkg/service`) carries the cap in every `TSWrite`,
  `TSWritePoint` and `TSWriteBatch` command (a trailer,
  `protocol.AppendTSMetricCap`, which also carries the key-layout marker) and
  reads nothing before
  proposing. The apply path (`timeseries.AdmitMetrics`, in `MVCCEngine` and
  the Pebble store) decides it against the metric index the write applies
  over: a write naming only held metrics costs one point read per metric and
  is never refused; a write that would create a metric past the cap is
  refused whole, nothing written, with a limit refusal result the service
  returns as `*service.MetricLimitError`; only a creating write counts the
  index, bounded at the cap. Because writes and `TSDeleteSeries` apply in log
  order over replicated state, writes through any number of nodes take the
  last slot exactly once and no delete can interleave with a write's check
  (#1088). A `TSDeleteSeries` with no tags and no range drops the metric's
  index entry and frees its slot; retention does not. Zero, the
  default, is unlimited. **The cap is carried only once the group activates
  `command-caps` (`featuregate.CommandCaps`):** a binary from before the cap
  ignores the trailer and would admit a write its peers refuse, so until every
  replica of the group advertises the feature the writes are proposed
  uncapped, byte-identical to an older binary's, and the cap is not enforced.
  A standalone node gates nothing and carries it from its first write.
  `cmd/qrdbd`, `sdk/go/node` and the standalone server
  pass the cap to every `TimeSeriesService` they build — the system shard,
  each tenant host and each dedicated Raft shard (`service.WithMaxMetrics`).
- **Tag cardinality is unbounded and unpoliced.** High-cardinality tags are the
  standard way to make a time-series store unusable, and nothing here stops it;
  `timeseries.max_metrics` bounds metric names, not tag combinations.

## Error semantics

| Condition | Behavior | Fails closed? |
|---|---|---|
| Built without `qrdb_ts` | capability absent; CLI verb group absent; every transport answers unimplemented (REST 501, gRPC `UNIMPLEMENTED`) | **yes** |
| Unknown metric on query | empty result (a metric is created by writing to it) | n/a |
| `end_ns < start_ns` | invalid-argument | **yes** |
| Unknown aggregation function | invalid-argument | **yes** |
| `AggPercentile` without `percentile` | invalid-argument | **yes** |
| Retention policy with `duration_ns <= 0` | invalid-argument | **yes** |
| Missing `timeseries:*` permission | permission denied | **yes** |
| Barrier sealed | refused | **yes** |
| Write that would create a metric past `timeseries.max_metrics` | `*service.MetricLimitError` (429 / `RESOURCE_EXHAUSTED`) | **yes** — refused at apply, nothing written |
| Point key longer than `protocol.MaxClientKeyLength` (65535 bytes: metric, tags and their end marks) | `*protocol.KeyTooLongError` (400 / `INVALID_ARGUMENT`) | **yes** — refused at apply, nothing of the command written |
| A `TSDeleteSeries` bound that is empty (REST), no number (REST, QUIC, MCP), or a fraction or outside 64 bits (REST, QUIC, MCP) | invalid-argument | **yes** — nothing deleted |
| A REST query string that does not decode, or a tag filter that is not `key=value` pairs | 400 | **yes** — the service is not called |

## Configuration

Retention is per metric through `TSSetRetention`. Two config keys apply to
every shard's time-series store: `timeseries.default_retention` (seconds; the
retention of a metric with no policy or a zero-duration one) and
`timeseries.max_metrics` (the metric-name cap). Both default to zero, which
keeps points for good and leaves metric names unlimited.
Build flag: `WITH_QRDB_TS=1`.

## Persistence

- Points: composite keys under `ts:`, built by the compound key encoder
  (`index.EncodeCompoundValue`, `pkg/index/encoding.go`), the one the SQL key
  codec uses: the metric as a string member, the timestamp as a `Fixed64`
  member, then every tag in key order as two string members, key and value.
  A string member ends with its own end mark, so a metric's time range is a
  contiguous seek and the range of `disk` holds no key of `disk:0`.
- Two different tag sets never share a key: the key holds the tag set itself,
  not a hash of it. `:` and `;` are ordinary characters in a metric, a tag key
  and a tag value; none is refused.
- A point key is held to `protocol.MaxClientKeyLength`; a longer one is
  refused with `KeyTooLongError`.
- One store can hold points of both layouts under `ts:`: those written before
  the switch stay where they are. A point of the previous layout whose metric
  continues with zero bytes can lie in the key range of a shorter metric. Each
  read, delete and sweep tells them apart by the end of the key: a key of this
  layout ends with the zero byte of an end mark, or with the timestamp at the
  exact length of a key without tags; one of the previous layout ends with a
  hexadecimal digit and is longer.
- Tag indexes: `idx:metric:` and `idx:tag:`. An `idx:tag:` key is the tag key
  and the tag value as two string members of the same encoder.
- Retention policies: `retention:`.
- Rolling upgrade: write, delete and retention commands use this layout only
  once every member of the group advertises its cluster feature (row
  `rolling-upgrades`, clause (4)); until then every replica applies the layout
  of the previous release, and reads build keys in the layout the group is in.
- **Compatibility**: the key layout and the `AggFunc` numbering are both
  on-disk/on-wire format. A release reads and writes only its own key layout.
  Points stored in the layout of an earlier release are not migrated: they are
  not returned by a query or an aggregate and not removed by a delete or by
  retention, and they go when their database is dropped (row
  `public-surface-stability`; company ruling 1872).

## The time-series engine over the storage interface

### Contract

```go
// Storage is the time-series engine over a storage.Storage. It holds the
// storage.Storage itself (not a *pebble.DB), and does not own it: the
// caller opens and closes it, exactly as the caller owns the storage.Batch
// passed to every write method.
type Storage struct{ /* stg storage.Storage; reader storage.Reader; closed *atomic.Bool */ }

func New(stg storage.Storage) (*Storage, error)

// View returns s with every query read through r rather than through live
// storage; writes still go to the batch each write method is given.
func (s *Storage) View(r storage.Reader) *Storage

// SelectKeys returns s with its key layout chosen: true, the default of New,
// is the layout under "Persistence"; false is the one of the previous
// release, unless the store has already left it.
func SelectKeys(s *Storage, compound bool) *Storage

func (s *Storage) Write(batch storage.Batch, metric string, value float64, timestamp time.Time, tags map[string]string) error
func (s *Storage) WritePoint(batch storage.Batch, point *DataPoint) error
func (s *Storage) WriteBatch(batch storage.Batch, points []DataPoint) error
func (s *Storage) DeleteSeries(batch storage.Batch, req *DeleteRequest) error
func (s *Storage) SetRetentionPolicy(batch storage.Batch, metric string, policy *RetentionPolicy) error
func (s *Storage) ApplyRetention(batch storage.Batch, metric string, cutoff time.Time) error

func (s *Storage) Query(metric string, start, end time.Time, opts ...TSQueryOption) ([]DataPoint, error)
func (s *Storage) QueryRich(req *QueryRequest) (*QueryResult, error)
func (s *Storage) Aggregate(metric string, start, end time.Time, fn AggFunc, interval time.Duration) ([]AggResult, error)
func (s *Storage) GetRetentionPolicy(metric string) (*RetentionPolicy, error)
func (s *Storage) ListMetrics(prefix string, limit int) ([]string, error)

// Close marks the Storage closed; later calls return *ClosedError. It does
// not close the storage.Storage.
func (s *Storage) Close() error
```

- **Write methods take only `batch`, not a separate reader.** `storage.Batch`
  already implements `storage.Reader` (it reads its own pending writes
  layered over committed storage — see `pkg/storage`'s `Reader` doc comment).
  A point written earlier in the same apply batch is visible to a later write
  in it because every read inside `Write`/`WriteBatch`/`DeleteSeries`/
  `ApplyRetention` goes through `batch`, not through `s.stg`.
- **Read methods (`Query`, `QueryRich`, `Aggregate`, `GetRetentionPolicy`,
  `ListMetrics`) take no reader argument.** They read through the
  `Storage`'s own reader -- the `stg` given to `New`, or the reader given to
  `View` (a published snapshot, so a time-series answer and a KV read come
  from one commit) -- because a query is never part of an in-flight apply
  batch.

Other facts:

- Only the state machines call `SelectKeys` with `false`: for a command without
  the `timeseries-compound-keys` marker and for every read, which then follows
  the layout record.
- A standalone embedder that wants a directory-backed store uses the SDK
  (`NewTimeSeriesStorageWithDir`, and
  `NewTimeSeriesStorageWithEncryptor`, which takes an
  `*atrest.Encryptor`; both in package
  `github.com/jeremyhahn/go-qrdb/sdk/go/timeseries`, `sdk/go/timeseries/timeseries.go`). The SDK owns
  Pebble for that one use case; `pkg/timeseries` does not import Pebble.
  Both return a `*TimeSeriesDirStorage`, which embeds the store and adds
  `Batch`, the `TimeSeriesBatch` over the database it opened that every
  write takes, and a `Close` that closes the store and that database.
- The engine's time-series handlers pass the batch they are given; the
  engine's `WithMVCCTimeSeries(ts *timeseries.Storage)` option takes no Pebble
  handle.
- `protocol.OpTSApplyRetention` is an extended-protocol command;
  `MVCCEngine.handleTSApplyRetention` stages into the caller's batch like
  every other time-series handler.

### Acceptance tests

Shipped:

1. **In the batch.** A time-series write and a KV write in one entry
   whose batch commit is forced to fail leave neither
   (`pkg/engine.TestMVCCEngine_TSAndKVWriteInOneApplyBatch_CommitFailureLeavesNeither`).
2. **Every backend, basic read/write.** `pkg/engine.TestEngineConformance`
   proves a time-series write and a range query round-trip identically on
   memory, file, pebble and local-provider objstore. Tag filters, every
   `AggFunc`, interval bucketing, `group_by`, percentile, delete with and
   without a range, and the retention round trip are each tested in
   `pkg/timeseries` over one in-memory `storage.Storage`, not across all four
   backends.
3. **No Pebble import.** `test/buildgates.TestEngineAndTimeSeriesDoNotImportPebble`
   gates both `pkg/engine` and `pkg/timeseries`.
4. **Bounded deletes.** One `ApplyRetention` call deletes at most
   `MaxRetentionDeletesPerApply` points
   (`pkg/timeseries.TestStorage_ApplyRetention_BoundsDeletesPerCall`).
5. **One metric per range.** A delete of `<name>` leaves `<name>:0` whole over
   REST, gRPC, QUIC, MCP and the Unix socket, and three replicas hold the same
   state afterwards
   (`test/integration.TestTS_Cluster_DeleteStaysInsideOneMetric`). The same test
   writes two tag sets that shared a key in the previous layout and a point
   whose key is too long. The key bytes, each read, delete and retention path,
   and the change from the previous layout are tested in
   `pkg/timeseries/layout_test.go` and `metric_bounds_test.go`, the unmarked
   command and reads by members that disagree on the gate
   in `ts_metric_bounds_test.go` of `pkg/engine` and `pkg/store`.

Not yet tested:

6. **Placement.** On a barrier, volume or raft tenant's database the `ts:` keys
   are found by exact key in that database's own store and not in any other,
   and cannot be read with the node's encryptor.
7. **Deterministic sweep.** Three replicas apply the same
   `protocol.OpTSApplyRetention` and hold byte-identical `ts:` ranges
   afterwards, with their clocks deliberately skewed.
8. **Downsampling.** A policy with a resolution replaces expired points by one
   point per bucket whose value is the policy's aggregation of the bucket.
9. **Bounded entries across commands.** A metric with more expired points than
   one entry's bound is fully swept across several commands, and no entry
   exceeds the bound.
10. **The drop fence.** A sweep proposed before the database's drop fence and
   applied after it is refused.

## Test strategy

- **Unit**, under `qrdb_ts`: write and batch write, range query boundary
  behaviour (`[start, end]`), tag filtering, each `AggFunc`, interval bucketing,
  `group_by` in rich query, percentile, delete with and without a range, and
  retention round-trip.
- **Error tests** per function.
- **No `time.Sleep`** — retention expiry is driven by the `cutoff` passed to
  `ApplyRetention`, never the wall clock.
- **Integration**: `make integration-test-time-series` runs
  `TestTS_CLI_PerProtocol` (`test/integration/ts_cli_test.go`) over REST,
  gRPC, QUIC, MCP and the Unix socket, and
  `TestTS_Cluster_DeleteStaysInsideOneMetric`
  (`test/integration/ts_metric_bounds_test.go`) over the same five on three
  nodes.

## Known gap — CLI does not cover the API

The `qrdb ts` command group exposes four of the ten capabilities: `write`,
`write-batch`, `query`, `aggregate`. Six have **no CLI verb**:
`TSWritePoint`, `TSRichQuery`, `TSDeleteSeries`, `TSGetRetention`,
`TSSetRetention`, `TSListMetrics`. They are reachable on all six transports
through the SDK. Recorded in [cli.md](cli.md) and [api.md](api.md).

## Observability

- Each call's authorization decision is audited as `auth.authorize`, with the
  `timeseries:*` permission as its resource ([../audit/](../audit/)). The
  write or delete itself has no record of its own.
- `TSListMetrics` is the discovery surface — it is how an operator finds out
  what is being written, since metrics are created implicitly by writing.

## Wire-field bounds

The length-field contract for this plane — what each field can describe, that a
longer value is refused rather than truncated, that encoders return
`([]byte, error)` and validate before allocating, and that a refusal is a client
error mapping to `InvalidArgument`/400 — is one rule for the whole extended wire
protocol and is stated once, in
[../key-value/engineering.md](../key-value/engineering.md#wire-field-bounds--the-owning-contract-for-every-plane).

It is not restated here on purpose: four copies of a bound is how the four drift
apart.
