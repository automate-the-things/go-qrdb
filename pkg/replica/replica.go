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
// writes to the store underneath. Promotion (making a replica writable under
// a newer fencing epoch) is not part of this package yet.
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
// ErrReadOnlyReplica. It satisfies kvstore.KVStore, so it can stand wherever
// a database store does.
type Replica struct {
	kvstore.KVStore
}

// NewReplica wraps store as a read-only replica view. The shipper keeps the
// unwrapped store; clients get the Replica.
func NewReplica(store kvstore.KVStore) *Replica {
	return &Replica{KVStore: store}
}

// Put refuses: a replica is written by its shipper only.
func (r *Replica) Put(context.Context, string, []byte) error {
	return ErrReadOnlyReplica
}

// Delete refuses: a replica is written by its shipper only.
func (r *Replica) Delete(context.Context, string) error {
	return ErrReadOnlyReplica
}
