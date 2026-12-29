//go:build qrdb_embedded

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

package main

import (
	"context"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// hostAdapter wraps *quicraft.Host to satisfy the service.Host interface.
// It adds write-mode dispatch, consistency-level reads, and shard state
// queries that the bare quicraft.Host does not provide.
type hostAdapter struct {
	*quicraft.Host
}

// ProposeWithMode proposes a write with the specified durability guarantee.
// Sync mode uses full Raft consensus. WALDurable and Batched modes
// currently fall through to Sync; a batch.Aggregator can be composed
// separately for true batched writes.
func (a *hostAdapter) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	switch mode {
	case writemode.Sync:
		return a.SyncPropose(ctx, shardID, cmd)
	case writemode.WALDurable, writemode.Batched:
		// WALDurable and Batched require additional infrastructure
		// (proposer adapter, batch aggregator). For now, fall through
		// to synchronous consensus to guarantee correctness.
		return a.SyncPropose(ctx, shardID, cmd)
	default:
		return a.SyncPropose(ctx, shardID, cmd)
	}
}

// StaleRead reads from the local state machine without Raft coordination.
// This delegates directly to quicraft.Host.StaleRead.
func (a *hostAdapter) StaleRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	return a.Host.StaleRead(ctx, shardID, query)
}

// ReadWithConsistency performs a read with the specified consistency level.
// Strong uses full Raft consensus (SyncRead). Eventual uses a local stale
// read. Default falls through to Strong.
func (a *hostAdapter) ReadWithConsistency(ctx context.Context, shardID uint64, query interface{}, opts consistency.ReadOptions) (interface{}, error) {
	if opts.AllowStale {
		return a.Host.StaleRead(ctx, shardID, query)
	}
	return a.SyncRead(ctx, shardID, query)
}

// RequestSnapshot requests an asynchronous snapshot for the specified shard.
// This wraps the quicraft.Host method with a default SnapshotOption to
// satisfy the service.Host interface.
func (a *hostAdapter) RequestSnapshot(ctx context.Context, shardID uint64) (*quicraft.RequestState, error) {
	return a.Host.RequestSnapshot(ctx, shardID, quicraft.SnapshotOption{})
}

// GetShardRaftState returns the config change index and current term for
// a shard. Returns zeros when the shard membership or its term cannot be
// retrieved. The term is the host's local view (LeaderIDAndTerm), the term
// a join nonce is bound to.
func (a *hostAdapter) GetShardRaftState(shardID uint64) (configChangeIndex uint64, term uint64, err error) {
	membership, err := a.SyncGetShardMembership(context.Background(), shardID)
	if err != nil {
		return 0, 0, err
	}
	_, term, _, err = a.LeaderIDAndTerm(shardID)
	if err != nil {
		return 0, 0, err
	}
	return membership.ConfigChangeID, term, nil
}

// bootstrapHostAdapter wraps hostAdapter and redirects SyncRead to
// StaleRead. Used during auth bootstrap before the Raft ReadIndex
// pipeline is fully warmed up. This is safe because:
//   - bootstrap runs on the leader (or waits for leadership)
//   - no concurrent writers exist during startup
//   - SyncPropose still goes through Raft consensus for writes
type bootstrapHostAdapter struct {
	*hostAdapter
}

// SyncRead performs a local stale read instead of a linearizable
// ReadIndex read. During bootstrap the local state machine is
// authoritative since the node is the leader and no other writers
// have started yet.
func (b *bootstrapHostAdapter) SyncRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error) {
	return b.StaleRead(ctx, shardID, query)
}

// principalsHost is the host the desktop's service principal store is built
// on. Its adapter gates no feature, and a store of a new record form refuses a
// host that cannot tell; this one answers for that form alone.
type principalsHost struct {
	*hostAdapter
}

// FeatureEnabled reports whether every replica of a group can apply commands
// that use f, for featuregate.ServicePrincipalRecords only: any other feature
// is refused. A host with no transport is every replica of its groups. A host
// with one can have peers on an older binary, and nothing here establishes
// that it does not, so it is refused.
func (h principalsHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f == featuregate.ServicePrincipalRecords &&
		h.hostAdapter != nil && h.Host != nil && h.NodeIdentity() == ""
}

// buildServicePrincipals builds the service principal store of a desktop raft
// node over the stores node routes its other identity records through, active
// where principalsHost says so. The store node was built with stays refused:
// it asks the adapter.
func buildServicePrincipals(node *lifecycle.Node, host *hostAdapter, trail audit.AuditLogger) (lifecycle.ServicePrincipals, error) {
	shared, err := lifecycle.NewGuardedKVStoreAdapter(node.KV, node.Index, node.Transaction)
	if err != nil {
		return lifecycle.ServicePrincipals{}, err
	}
	return lifecycle.BuildServicePrincipals(node.StoreResolver, shared, principalsHost{hostAdapter: host}, trail)
}
