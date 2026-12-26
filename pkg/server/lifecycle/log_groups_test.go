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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// fakeGroupServices is a TenantHomeServices: shards maps tenant/db to the
// group's shard, a sealed key refuses with seal.ErrSealed.
type fakeGroupServices struct {
	shards  map[string]uint64
	sealed  map[string]bool
	unknown map[string]bool
	joining map[uint64]bool
	asked   []string
}

func (f *fakeGroupServices) Services(_ context.Context, tenantID, db string) (*server.DatabaseServices, error) {
	key := tenantID + "/" + db
	f.asked = append(f.asked, key)
	if f.sealed[key] {
		return nil, &server.RaftBackendError{Op: "resolve", Err: seal.ErrSealed}
	}
	if f.unknown[key] {
		return nil, &server.RaftBackendError{Op: "db-info", Err: server.ErrRaftDatabaseUnknown}
	}
	return &server.DatabaseServices{ShardID: f.shards[key]}, nil
}

func (f *fakeGroupServices) IsShardJoining(shardID uint64) bool { return f.joining[shardID] }

func (f *fakeGroupServices) HomeGroup(ctx context.Context, tenantID string) (service.Host, uint64, error) {
	svcs, err := f.Services(ctx, tenantID, database.TenantHomeName)
	if err != nil {
		return nil, 0, err
	}
	return nil, svcs.ShardID, nil
}

// groupHost is the node's host as the groups hand it out; only its identity
// is checked.
type groupHost struct{ service.Host }

func TestLogGroups_TenantHomeGroup(t *testing.T) {
	ctx := context.Background()
	g := &logGroups{host: &groupHost{}}
	var unavailable *service.BarrierStoreUnavailableError
	if _, _, err := g.TenantHomeGroup(ctx, "vault"); !errors.As(err, &unavailable) || unavailable.TenantID != "vault" {
		t.Fatalf("unattached: err = %v, want *service.BarrierStoreUnavailableError", err)
	}
	svcs := &fakeGroupServices{
		shards:  map[string]uint64{"vault/" + database.TenantHomeName: 40, "late/" + database.TenantHomeName: 41},
		sealed:  map[string]bool{"locked/" + database.TenantHomeName: true},
		joining: map[uint64]bool{41: true},
	}
	g.attach(svcs)
	host, shardID, err := g.TenantHomeGroup(ctx, "vault")
	if err != nil || shardID != 40 || host != g.host {
		t.Fatalf("TenantHomeGroup(vault) = %v, %d, %v; want the home group 40", host, shardID, err)
	}
	if _, _, err := g.TenantHomeGroup(ctx, "locked"); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("sealed: err = %v, want tenant.ErrTenantSealed", err)
	}
	var catching *TenantHomeCatchingUpError
	if _, _, err := g.TenantHomeGroup(ctx, "late"); !errors.As(err, &catching) {
		t.Fatalf("joining: err = %v, want *TenantHomeCatchingUpError", err)
	}
}
