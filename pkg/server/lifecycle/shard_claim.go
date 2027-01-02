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

package lifecycle

import (
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/clustermig"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// newShardClaimer builds the cluster shard-ID claimer over the replicated
// system store. A store without the atomic verbs cannot make a claim every
// node agrees on, and a node without a claimer would issue IDs another node
// may hold, so the build refuses rather than wire one.
//
// On a host whose groups can hold other binaries (a service.FeatureGatedHost)
// every claim waits for featuregate.ClusterShardIDs to be active, so no raft
// database is created while any node may still allocate shard IDs on its
// own. A host that gates nothing holds only this binary, and claims at once.
func newShardClaimer(store kvstore.KVStore, host service.Host) (*shard.Claimer, error) {
	claimStore, ok := store.(shard.ClaimStore)
	if !ok {
		return nil, &ShardClaimerError{Err: kvstore.ErrAtomicWriteUnsupported}
	}
	var opts []shard.ClaimerOption
	if gated, ok := host.(service.FeatureGatedHost); ok {
		opts = append(opts, shard.WithActivation(featuregate.ClusterShardIDs, func() bool {
			return gated.FeatureEnabled(shard.ShardKV, featuregate.ClusterShardIDs)
		}))
	}
	claimer, err := shard.NewClaimer(claimStore, opts...)
	if err != nil {
		return nil, &ShardClaimerError{Err: err}
	}
	return claimer, nil
}

// isolatedTenantRequired is the tenant service's isolated-tenant admission
// (tenant.WithPerNodeBarrierKeysGate): perNodeKeys, and on a host whose
// groups can hold other binaries, cluster-shard-ids too. An isolated tenant's
// home store is a Raft group whose shard ID is claimed cluster-wide
// (newShardClaimer), so a create admitted before the feature is active would
// commit its record and then be refused at the claim, leaving an undo to
// clean up (#2624). Checked before the record is written, the create is
// refused with the same typed error and nothing to undo. A host that gates
// nothing claims at once, so only perNodeKeys applies.
func isolatedTenantRequired(host service.Host, perNodeKeys func() error) func() error {
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		return perNodeKeys
	}
	return func() error {
		if perNodeKeys != nil {
			if err := perNodeKeys(); err != nil {
				return err
			}
		}
		if !gated.FeatureEnabled(shard.ShardKV, featuregate.ClusterShardIDs) {
			return &feature.NotActiveError{Feature: featuregate.ClusterShardIDs}
		}
		return nil
	}
}

// newClusterMigStore builds the cluster-migration coordination store over the
// replicated system store. The intent record is written only conditionally,
// so two coordinators never overwrite each other's generation; a store
// without the atomic verbs is refused rather than written unconditionally.
func newClusterMigStore(store kvstore.KVStore) (*clustermig.Store, error) {
	kv, ok := store.(clustermig.KV)
	if !ok {
		return nil, &ClusterMigStoreError{Err: kvstore.ErrAtomicWriteUnsupported}
	}
	return clustermig.NewStore(kv), nil
}
