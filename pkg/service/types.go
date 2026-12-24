// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// ---------------------------------------------------------------------------
// Consistency levels
// ---------------------------------------------------------------------------

// ConsistencyLevel determines the read consistency guarantee.
type ConsistencyLevel uint8

const (
	// ConsistencyStrong performs a linearizable read through the Raft
	// leader, guaranteeing the most recent committed value.
	ConsistencyStrong ConsistencyLevel = iota

	// ConsistencyLinearizable is an alias for ConsistencyStrong.
	ConsistencyLinearizable

	// ConsistencyEventual reads from the local replica without a Raft
	// round-trip, allowing stale reads for lower latency.
	ConsistencyEventual
)

// ---------------------------------------------------------------------------
// MVCC key-value
// ---------------------------------------------------------------------------

// KeyValue is a versioned key-value pair with MVCC revision metadata.
// The canonical definition lives in pkg/kv; this is a type alias so
// callers can use the service package's facade without also importing
// pkg/kv directly.
type KeyValue = kv.KeyValue

// ---------------------------------------------------------------------------
// Watch events
// ---------------------------------------------------------------------------

// EventType identifies the type of a watch event.
// The canonical definition lives in pkg/watch.
type EventType = watch.EventType

// Watch event type constants.
var (
	EventPut    = watch.EventPut
	EventDelete = watch.EventDelete
)

// Event represents a single change to a key observed by a watcher.
// The canonical definition lives in pkg/watch.
type Event = watch.Event

// Watcher delivers a stream of events for watched keys.
// The canonical definition lives in pkg/watch.
type Watcher = watch.Watcher

// WatchResponse is the envelope delivered to watchers.
// The canonical definition lives in pkg/watch.
type WatchResponse = watch.WatchResponse

// ---------------------------------------------------------------------------
// Leases
// ---------------------------------------------------------------------------

// Lease is an alias for the canonical lease.Lease type.
type Lease = lease.Lease

// ---------------------------------------------------------------------------
// Compare-and-swap (transactions)
//
// Canonical definitions live in pkg/lock to avoid the lock <-> service import
// cycle. These are type aliases so the service package's facade does not
// require callers to also import pkg/lock directly.
// ---------------------------------------------------------------------------

// CompareTarget selects which field of a key-value is compared in a
// transaction precondition.
// The canonical definition lives in pkg/lock.
type CompareTarget = lock.CompareTarget

// Compare target constants — alias the canonical pkg/lock values.
var (
	CompareVersion        = lock.CompareVersion
	CompareCreateRevision = lock.CompareCreateRevision
	CompareModRevision    = lock.CompareModRevision
	CompareValue          = lock.CompareValue
	CompareLease          = lock.CompareLease
)

// CompareResult specifies the comparison operator for a transaction
// precondition.
// The canonical definition lives in pkg/lock.
type CompareResult = lock.CompareResult

// Compare result constants — alias the canonical pkg/lock values.
var (
	CompareEqual    = lock.CompareEqual
	CompareGreater  = lock.CompareGreater
	CompareLess     = lock.CompareLess
	CompareNotEqual = lock.CompareNotEqual
)

// Compare is a single precondition in a transaction.
// The canonical definition lives in pkg/lock.
type Compare = lock.Compare

// ---------------------------------------------------------------------------
// Operations (transaction / batch)
// ---------------------------------------------------------------------------

// OpType identifies the type of operation in a transaction or batch.
// The canonical definition lives in pkg/lock.
type OpType = lock.OpType

// Op type constants — alias the canonical pkg/lock values.
var (
	OpPut     = lock.OpPut
	OpGet     = lock.OpGet
	OpDelete  = lock.OpDelete
	OpRange   = lock.OpRange
	OpTxn     = lock.OpTxn
	OpUnknown = lock.OpUnknown
)

// Op is a single operation within a transaction or batch.
// The canonical definition lives in pkg/lock.
type Op = lock.Op

// TxnOp is a nested transaction, the Txn of an OpTxn.
type TxnOp = lock.TxnOp

// OpResponse is the result of a single operation within a transaction
// or batch.
// The canonical definition lives in pkg/lock.
type OpResponse = lock.OpResponse

// TransactionResponse is the result of a compare-and-swap transaction.
// The canonical definition lives in pkg/lock.
type TransactionResponse = lock.TransactionResponse

// ---------------------------------------------------------------------------
// Range query options
// ---------------------------------------------------------------------------

// RangeOptions holds the resolved configuration for a range query.
// The canonical definition lives in pkg/lock.
type RangeOptions = lock.RangeOptions

// RangeOption configures a range query.
// The canonical definition lives in pkg/lock.
type RangeOption = lock.RangeOption

// RangeResultTooLargeError reports a range that crossed its
// WithMaxResultBytes bound.
type RangeResultTooLargeError = lock.ResultTooLargeError

// RangePage describes one page of a range; see WithPage.
// The canonical definition lives in pkg/lock.
type RangePage = lock.RangePage

// Range option constructors — delegate to pkg/lock.
var (
	WithLimit          = lock.WithLimit
	WithRevision       = lock.WithRevision
	WithCountOnly      = lock.WithCountOnly
	WithKeysOnly       = lock.WithKeysOnly
	WithMaxResultBytes = lock.WithMaxResultBytes
	WithPage           = lock.WithPage
	ApplyRangeOptions  = lock.ApplyRangeOptions
)

// SortOrder specifies the sort direction for range results.
// The canonical definition lives in pkg/lock.
type SortOrder = lock.SortOrder

// Sort order constants — alias the canonical pkg/lock values.
var (
	SortNone    = lock.SortNone
	SortAscend  = lock.SortAscend
	SortDescend = lock.SortDescend
)

// SortTarget specifies which field to sort by.
// The canonical definition lives in pkg/lock.
type SortTarget = lock.SortTarget

// Sort target constants — alias the canonical pkg/lock values.
var (
	SortByKey            = lock.SortByKey
	SortByVersion        = lock.SortByVersion
	SortByCreateRevision = lock.SortByCreateRevision
	SortByModRevision    = lock.SortByModRevision
	SortByValue          = lock.SortByValue
)

// WithSort configures the sort order and target for range results.
var WithSort = lock.WithSort

// ---------------------------------------------------------------------------
// Watch options
// ---------------------------------------------------------------------------

// WatchOptions holds the resolved configuration for a watch request.
// The canonical definition lives in pkg/watch.
type WatchOptions = watch.WatchOptions

// WatchOption configures a watch request.
// The canonical definition lives in pkg/watch.
type WatchOption = watch.WatchOption

// Watch option constructors — delegate to pkg/watch.
var (
	WithStartRevision  = watch.WithStartRevision
	WithPrevKV         = watch.WithPrevKV
	WithProgressNotify = watch.WithProgressNotify
	ApplyWatchOptions  = watch.ApplyWatchOptions
)

// ---------------------------------------------------------------------------
// Time-series types (aliases from pkg/timeseries)
// ---------------------------------------------------------------------------

// DataPoint is an alias for the canonical timeseries.DataPoint type.
type DataPoint = timeseries.DataPoint

// AggFunc is an alias for the canonical timeseries.AggFunc type.
type AggFunc = timeseries.AggFunc

// AggResult is an alias for the canonical timeseries.AggResult type.
type AggResult = timeseries.AggResult

// TSQueryOptions is an alias for the canonical timeseries.TSQueryOptions type.
type TSQueryOptions = timeseries.TSQueryOptions

// TSQueryOption is an alias for the canonical timeseries.TSQueryOption type.
type TSQueryOption = timeseries.TSQueryOption

// Aggregation function constants.
var (
	AggAvg        = timeseries.AggAvg
	AggSum        = timeseries.AggSum
	AggMin        = timeseries.AggMin
	AggMax        = timeseries.AggMax
	AggCount      = timeseries.AggCount
	AggPercentile = timeseries.AggPercentile
)

// Functional options for time-series queries.
var (
	WithTags            = timeseries.WithTags
	WithTSLimit         = timeseries.WithTSLimit
	WithDescending      = timeseries.WithDescending
	ApplyTSQueryOptions = timeseries.ApplyTSQueryOptions
)

// ---------------------------------------------------------------------------
// Index configuration (alias from pkg/index)
// ---------------------------------------------------------------------------

// IndexConfig is an alias for the canonical index.IndexConfig type.
type IndexConfig = index.IndexConfig

// ---------------------------------------------------------------------------
// MVCC lookup query types (aliases to statemachine package to avoid
// type mismatch when passed through SyncRead → FSM Lookup)
// ---------------------------------------------------------------------------

// MVCCGetQuery queries the latest value of a key via SyncRead/Lookup.
type MVCCGetQuery = statemachine.MVCCGetQuery

// MVCCGetAtRevisionQuery queries a key at a specific historical revision.
type MVCCGetAtRevisionQuery = statemachine.MVCCGetAtRevisionQuery

// MVCCRangeQuery queries a range of keys with optional parameters.
// Uses flat fields so the FSM can type-switch without circular imports.
type MVCCRangeQuery = statemachine.MVCCRangeQuery

// MVCCRevisionQuery queries the current global MVCC revision.
type MVCCRevisionQuery = statemachine.MVCCRevisionQuery

// MVCCScanChangesQuery enumerates the distinct keys mutated in a revision
// window from the durable revision index, including keys that have since
// been deleted.
type MVCCScanChangesQuery = statemachine.MVCCScanChangesQuery

// MVCCScanChangesResult holds the keys an MVCCScanChangesQuery matched.
// Values are deliberately absent — see MVCCScanChangesQuery.
type MVCCScanChangesResult struct {
	// Keys are the distinct changed keys, sorted ascending.
	Keys []string

	// Revision is the store's current MVCC revision at the time of the scan.
	Revision int64

	// Truncated reports that the query's Limit was reached and Keys is
	// therefore an incomplete view of the window. A caller that needs a
	// complete set must treat this as a refusal, not as a short answer.
	Truncated bool
}

// MVCCRangeResult holds the result of an MVCC range query. Count and
// Revision are distinct: Count is the number of matched keys (see
// statemachine.MVCCRangeQuery.CountOnly for how Limit interacts with it),
// while Revision is the MVCC revision the read was performed at.
type MVCCRangeResult struct {
	KeyValues []*KeyValue
	Count     int64
	Revision  int64
}

// ---------------------------------------------------------------------------
// Import-staging lookup query types (aliases to statemachine package, for
// the same reason the MVCC query types above are: pkg/statemachine answers
// them too, on every KVStateMachine-family sm_type, and cannot import
// pkg/service back to use a type defined here).
// ---------------------------------------------------------------------------

// ImportStageMetaQuery is an alias for statemachine.ImportStageMetaQuery.
type ImportStageMetaQuery = statemachine.ImportStageMetaQuery

// ImportStageChunkQuery is an alias for statemachine.ImportStageChunkQuery.
type ImportStageChunkQuery = statemachine.ImportStageChunkQuery

// ImportStageOpenSessionsQuery is an alias for
// statemachine.ImportStageOpenSessionsQuery.
type ImportStageOpenSessionsQuery = statemachine.ImportStageOpenSessionsQuery

// ---------------------------------------------------------------------------
// Lease lookup query types
// ---------------------------------------------------------------------------

// LeaseTimeToLiveQuery is an alias for the canonical lease.LeaseTimeToLiveQuery type.
type LeaseTimeToLiveQuery = lease.LeaseTimeToLiveQuery

// LeaseKeepAliveQuery renews a lease in the answering replica's memory; see
// lease.LeaseKeepAliveQuery.
type LeaseKeepAliveQuery = lease.LeaseKeepAliveQuery

// LeaseCheckpointNowQuery asks the answering replica, if it is the lease
// primary, to checkpoint every live lease now; see lease.LeaseCheckpointNowQuery.
type LeaseCheckpointNowQuery = lease.LeaseCheckpointNowQuery

// LeasesQuery is an alias for the canonical lease.LeasesQuery type.
type LeasesQuery = lease.LeasesQuery

// ---------------------------------------------------------------------------
// Index lookup query types (aliases from pkg/index)
// ---------------------------------------------------------------------------

// IndexQueryRequest is an alias for the canonical index.IndexQueryRequest type.
type IndexQueryRequest = index.IndexQueryRequest

// IndexScanRequest is an alias for the canonical index.IndexScanRequest type.
type IndexScanRequest = index.IndexScanRequest

// IndexListRequest is an alias for the canonical index.IndexListRequest type.
type IndexListRequest = index.IndexListRequest

// IndexDefinitionRequest is an alias for the canonical index.IndexDefinitionRequest type.
type IndexDefinitionRequest = index.IndexDefinitionRequest

// ---------------------------------------------------------------------------
// Time-series lookup query types (aliases from pkg/timeseries)
// ---------------------------------------------------------------------------

// TSQueryRequest is an alias for the canonical timeseries.TSQueryRequest type.
type TSQueryRequest = timeseries.TSQueryRequest

// TSAggregateRequest is an alias for the canonical timeseries.TSAggregateRequest type.
type TSAggregateRequest = timeseries.TSAggregateRequest

// TSRichQueryRequest is an alias for the canonical timeseries.TSRichQueryRequest type.
type TSRichQueryRequest = timeseries.TSRichQueryRequest

// TSGetRetentionRequest is an alias for the canonical timeseries.TSGetRetentionRequest type.
type TSGetRetentionRequest = timeseries.TSGetRetentionRequest

// TSListMetricsRequest is an alias for the canonical timeseries.TSListMetricsRequest type.
type TSListMetricsRequest = timeseries.TSListMetricsRequest

// QueryRequest is an alias for the canonical timeseries.QueryRequest type.
type QueryRequest = timeseries.QueryRequest

// QueryResult is an alias for the canonical timeseries.QueryResult type.
type QueryResult = timeseries.QueryResult

// RetentionPolicy is an alias for the canonical timeseries.RetentionPolicy type.
type RetentionPolicy = timeseries.RetentionPolicy

// DeleteRequest is an alias for the canonical timeseries.DeleteRequest type.
type DeleteRequest = timeseries.DeleteRequest

// ---------------------------------------------------------------------------
// Shard management types
// ---------------------------------------------------------------------------

// StartShardRequest describes the parameters for starting a new Raft shard.
type StartShardRequest struct {
	// ShardID is the unique shard identifier to start.
	ShardID uint64

	// ReplicaID is this node's replica identifier within the shard.
	ReplicaID uint64

	// Members maps replicaID to Raft network address for initial
	// cluster members. Required for new clusters; empty for joins.
	Members map[uint64]string

	// Join indicates whether this node is joining an existing shard
	// rather than forming a new one.
	Join bool
}

// ShardStateResponse describes the Raft state of a single shard.
type ShardStateResponse struct {
	// ShardID is the shard's unique identifier.
	ShardID uint64

	// ConfigChangeIndex is the current Raft configuration change index.
	ConfigChangeIndex uint64

	// Term is the current Raft term.
	Term uint64

	// LeaderID is the current leader's replica ID. 0 if unknown.
	LeaderID uint64

	// HasLeader is true when a leader is known for this shard.
	HasLeader bool
}

// TopologyResponse describes the full cluster topology as seen from
// a single node.
type TopologyResponse struct {
	// NodeID is the unique host identifier.
	NodeID string

	// RaftAddress is the host's Raft network address.
	RaftAddress string

	// ShardCount is the number of shards loaded on this host.
	ShardCount int

	// Shards contains per-shard topology information.
	Shards []TopologyShardInfo
}

// TopologyShardInfo describes a single shard's topology including its
// membership and leadership state.
type TopologyShardInfo struct {
	// ShardID is the shard's unique identifier.
	ShardID uint64

	// ReplicaID is this node's replica identifier within the shard.
	ReplicaID uint64

	// IsLeader is true when this replica is the current leader.
	IsLeader bool

	// LeaderID is the current leader's replica ID. 0 if unknown.
	LeaderID uint64

	// Nodes maps replicaID to Raft network address for all known
	// cluster members.
	Nodes map[uint64]string
}

// ReplicaStatesResponse is the answering node's report of its replicas'
// applied index and state-machine hash (ReplicaStateReader).
type ReplicaStatesResponse struct {
	// NodeID is the answering host's identifier.
	NodeID string `json:"node_id"`

	// Replicas holds one entry per replica on the node, ordered by shard
	// ID. It is empty, never nil, on a node with no replicas to report.
	Replicas []ReplicaState `json:"replicas"`
}

// ReplicaState is one replica's applied index and state-machine hash. Two
// replicas of one shard at an equal AppliedIndex must report an equal Hash;
// hashes of different shards, or at different indexes, are not comparable.
type ReplicaState struct {
	// ShardID is the shard the replica belongs to.
	ShardID uint64 `json:"shard_id"`

	// ReplicaID is this node's replica identifier within the shard.
	ReplicaID uint64 `json:"replica_id"`

	// AppliedIndex is the log index the hash was taken at.
	AppliedIndex uint64 `json:"applied_index"`

	// Hash is the state machine's xxHash64 digest over its keys and values.
	Hash uint64 `json:"hash"`
}
