// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

// Package replica keeps an asynchronous replica of a tenant database by
// continuous change shipping (SPEC row async-replica).
//
// The source is the store's revision-ordered watch stream (pkg/watch.Hub with
// a HistoryReplayer attached): a prefix watch opened WithStartRevision replays
// every change after a stored position in ascending revision order and then
// hands off to live delivery, so one stream serves both catch-up and steady
// state. A Shipper reads that stream, applies each change to the replica's
// store, persists the position it can resume from, and reports lag.
//
// A Replica refuses client writes while it is a replica: only the Shipper
// writes to the store underneath. Shipper.Promote makes it writable under a
// newer fencing epoch, kept durably in the replica store, and stops shipping
// to it; a Fence on the old source, raised to that epoch, refuses the old
// writers' writes.
package replica

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// ErrReadOnlyReplica is returned for a client write to a replica. The replica
// takes its data from the source's change stream only; a local write would
// diverge from the source and be overwritten, or survive a change the source
// never made.
var ErrReadOnlyReplica = errors.New("qrdb/replica: database is a read-only replica")

// Replica is the client view of a replica database: every read of the
// underlying store is served, every write is refused with
// ErrReadOnlyReplica until the replica is promoted (Shipper.Replica). It
// satisfies kvstore.KVStore, so it can stand wherever a database store does.
type Replica struct {
	kvstore.KVStore
	fence *Fence // nil: never writable
}

// NewReplica wraps store as a read-only replica view that never becomes
// writable: it has no fence, so a promote does not reach it. For a replica
// that will be promoted, give clients Shipper.Replica instead.
func NewReplica(store kvstore.KVStore) *Replica {
	return &Replica{KVStore: store}
}

// Put refuses until the replica is promoted: before, it is written by its
// shipper only.
func (r *Replica) Put(ctx context.Context, key string, value []byte) error {
	return r.write(func() error { return r.KVStore.Put(ctx, key, value) })
}

// Delete refuses until the replica is promoted.
func (r *Replica) Delete(ctx context.Context, key string) error {
	return r.write(func() error { return r.KVStore.Delete(ctx, key) })
}

// write runs op if the replica is promoted, holding the fence so a write is
// never interleaved with a promote.
func (r *Replica) write(op func() error) error {
	if r.fence == nil {
		return ErrReadOnlyReplica
	}
	r.fence.mu.RLock()
	defer r.fence.mu.RUnlock()
	if r.fence.epoch.Load() == 0 {
		return ErrReadOnlyReplica
	}
	return op()
}
