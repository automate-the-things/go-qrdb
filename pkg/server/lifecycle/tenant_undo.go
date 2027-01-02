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
	"context"
	"sort"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// tenantUndoRequired returns the activation check tenant.WithTenantUndoGate
// takes on host. A standalone node is its own whole cluster, so the feature is
// active from its first start. A clustered node waits for every member to
// advertise featuregate.TenantUndo, judged cluster-wide. A nil host, or one
// that gates no features, gets nil: the gate stays off and an undo retires
// the id as a deletion does.
func tenantUndoRequired(host service.Host) func() error {
	if host == nil {
		return nil
	}
	if standaloneHost(host) {
		return func() error { return nil }
	}
	gated, ok := host.(service.FeatureGatedHost)
	if !ok {
		return nil
	}
	return func() error {
		if gated.FeatureEnabled(0, featuregate.TenantUndo) {
			return nil
		}
		return &feature.NotActiveError{Feature: featuregate.TenantUndo}
	}
}

// undoCleanupRoster returns the serving nodes an undone id's reuse waits on,
// by the identity each acknowledges under (nodeIdentity): this node alone on
// a standalone node, else every member of the system shard's committed
// membership -- voters, observers and witnesses, the members feature
// activation counts. A nil host gets nil, which refuses every reuse as
// pending.
func undoCleanupRoster(host service.AdminHost) tenant.UndoCleanupRoster {
	if host == nil {
		return nil
	}
	if standaloneHost(host) {
		return func(context.Context) ([]string, error) { return []string{LocalNodeID}, nil }
	}
	return func(ctx context.Context) ([]string, error) {
		m, err := host.SyncGetShardMembership(ctx, shard.ShardKV)
		if err != nil {
			return nil, err
		}
		seen := make(map[string]struct{}, len(m.Nodes)+len(m.Observers)+len(m.Witnesses))
		for _, set := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
			for _, addr := range set {
				seen[addr] = struct{}{}
			}
		}
		roster := make([]string, 0, len(seen))
		for addr := range seen {
			roster = append(roster, addr)
		}
		sort.Strings(roster)
		return roster, nil
	}
}
