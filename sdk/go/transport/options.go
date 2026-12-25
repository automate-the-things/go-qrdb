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

package transport

// ---------------------------------------------------------------------------
// Write mode options
// ---------------------------------------------------------------------------

// WriteMode controls the durability guarantee for write operations.
type WriteMode uint8

const (
	// WriteModeSync waits for the write to be replicated to a quorum and
	// committed. This is the default.
	WriteModeSync WriteMode = iota

	// WriteModeWALDurable is accepted and served exactly like WriteModeSync:
	// it waits for the quorum commit, not only for the local WAL.
	WriteModeWALDurable

	// WriteModeBatched is accepted and served exactly like WriteModeSync:
	// each write is its own proposal and is not grouped with others.
	WriteModeBatched
)

// String returns the human-readable name of the write mode.
func (m WriteMode) String() string {
	switch m {
	case WriteModeSync:
		return "sync"
	case WriteModeWALDurable:
		return "wal_durable"
	case WriteModeBatched:
		return "batched"
	default:
		return "unknown"
	}
}

// IsValid reports whether the write mode is a recognized value.
func (m WriteMode) IsValid() bool {
	return m <= WriteModeBatched
}

// ParseWriteMode converts a string to a WriteMode.
// Accepted values: "sync", "wal_durable", "batched".
func ParseWriteMode(s string) (WriteMode, error) {
	switch s {
	case "sync", "":
		return WriteModeSync, nil
	case "wal_durable":
		return WriteModeWALDurable, nil
	case "batched":
		return WriteModeBatched, nil
	default:
		return 0, &InvalidWriteModeError{Mode: s}
	}
}

// writeOptions holds resolved write configuration.
type writeOptions struct {
	Mode    WriteMode
	ModeSet bool
}

// WriteOption configures a write operation.
type WriteOption func(*writeOptions)

// WithWriteMode sets the write durability mode.
func WithWriteMode(mode WriteMode) WriteOption {
	return func(o *writeOptions) {
		o.Mode = mode
		o.ModeSet = true
	}
}

// ResolveWriteOptions applies the given options and returns the resolved
// configuration. Callers should check ModeSet to determine whether a
// non-default mode was explicitly requested.
func ResolveWriteOptions(opts ...WriteOption) writeOptions {
	var o writeOptions
	for _, fn := range opts {
		fn(&o)
	}
	return o
}

// ---------------------------------------------------------------------------
// Read consistency options
// ---------------------------------------------------------------------------

// ConsistencyLevel determines the read consistency guarantee.
type ConsistencyLevel uint8

const (
	// ConsistencyStrong guarantees linearizable reads. It takes the same
	// path as ConsistencyLinearizable, at the same cost.
	ConsistencyStrong ConsistencyLevel = iota

	// ConsistencyLinearizable guarantees linearizable reads through Raft
	// ReadIndex. This is the recommended default for most applications.
	ConsistencyLinearizable

	// ConsistencyEventual allows reading from local node without Raft
	// coordination. Fastest reads (<1ms) but may return stale data if
	// node is partitioned.
	ConsistencyEventual

	// ConsistencyFollower reads from the local replica's state machine
	// after it has applied up to the commit index it knows, without a leader
	// ReadIndex round-trip. Unlike ConsistencyEventual it reflects every
	// entry this replica knew to be committed when the read began. It can
	// miss newer writes the replica has not heard of, for example during a
	// network partition, and so does not promise read-your-writes. Unlike
	// ConsistencyLinearizable it is served locally on any replica — so
	// followers can serve reads even when the leader is momentarily
	// unreachable for a ReadIndex confirmation. Recommended for replicated
	// stores that read on every node (e.g. health checks, key existence).
	ConsistencyFollower
)

// String returns the human-readable name of the consistency level.
func (l ConsistencyLevel) String() string {
	switch l {
	case ConsistencyStrong:
		return "strong"
	case ConsistencyLinearizable:
		return "linearizable"
	case ConsistencyEventual:
		return "eventual"
	case ConsistencyFollower:
		return "follower_read"
	default:
		return "unknown"
	}
}

// IsValid reports whether the consistency level is a recognized value.
func (l ConsistencyLevel) IsValid() bool {
	return l <= ConsistencyFollower
}

// ParseConsistencyLevel converts a string to a ConsistencyLevel.
// Accepted values: "strong", "linearizable" (also the empty string),
// "eventual" (alias "stale"), "follower_read".
func ParseConsistencyLevel(s string) (ConsistencyLevel, error) {
	switch s {
	case "strong":
		return ConsistencyStrong, nil
	case "linearizable", "":
		return ConsistencyLinearizable, nil
	case "eventual", "stale":
		return ConsistencyEventual, nil
	case "follower_read":
		return ConsistencyFollower, nil
	default:
		return 0, &InvalidConsistencyLevelError{Level: s}
	}
}

// readOptions holds resolved read configuration.
type readOptions struct {
	Consistency    ConsistencyLevel
	ConsistencySet bool
	TimeoutMs      int64
	AllowStale     bool
}

// ReadOption configures a read operation.
type ReadOption func(*readOptions)

// WithConsistency sets the read consistency level.
func WithConsistency(level ConsistencyLevel) ReadOption {
	return func(o *readOptions) {
		o.Consistency = level
		o.ConsistencySet = true
	}
}

// WithReadTimeout sets the maximum time in milliseconds to wait for
// the read to complete.
func WithReadTimeout(ms int64) ReadOption {
	return func(o *readOptions) {
		o.TimeoutMs = ms
	}
}

// WithAllowStale explicitly allows stale reads when ConsistencyEventual
// is in effect.
func WithAllowStale() ReadOption {
	return func(o *readOptions) {
		o.AllowStale = true
	}
}

// ResolveReadOptions applies the given options and returns the resolved
// configuration. Callers should check ConsistencySet to determine whether
// a non-default level was explicitly requested.
func ResolveReadOptions(opts ...ReadOption) readOptions {
	var o readOptions
	for _, fn := range opts {
		fn(&o)
	}
	return o
}
