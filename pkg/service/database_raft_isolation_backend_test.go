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

package service

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// raftIsolatedTenantID is the IsolationRaft tenant of this file's tests.
const raftIsolatedTenantID = "racme"

// quotaCallRecorder records the resource of every reservation and release.
type quotaCallRecorder struct {
	reserved []quota.Resource
	released []quota.Resource
}

func (r *quotaCallRecorder) IncrementQuotaUsage(_ context.Context, _ string, res quota.Resource, _ int64) (*tenant.TenantInfo, error) {
	r.reserved = append(r.reserved, res)
	return nil, nil
}

func (r *quotaCallRecorder) DecrementQuotaUsage(_ context.Context, _ string, res quota.Resource, _ int64) (*tenant.TenantInfo, error) {
	r.released = append(r.released, res)
	return nil, nil
}

// raftIsolatedFixture is a database service for one IsolationRaft tenant,
// with the directories a create could write to.
type raftIsolatedFixture struct {
	svc      DatabaseServicer
	mgr      *database.Manager
	quota    *quotaCallRecorder
	nodeDir  string
	dataRoot string
	ctx      context.Context
}

// newRaftIsolatedFixture builds the service of a node with the given
// database_defaults. Without a pool the tenant has no data root on this node.
func newRaftIsolatedFixture(t *testing.T, defaults database.Defaults, pool string) *raftIsolatedFixture {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	f := &raftIsolatedFixture{
		quota:    &quotaCallRecorder{},
		nodeDir:  t.TempDir(),
		dataRoot: t.TempDir(),
		ctx:      tenant.WithTenantID(context.Background(), raftIsolatedTenantID),
	}
	f.mgr = databasetest.NewManager(logger, f.nodeDir, database.WithDefaults(defaults))
	f.mgr.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = f.mgr.Close() })
	info := &tenant.TenantInfo{ID: raftIsolatedTenantID, IsolationType: tenant.IsolationRaft, VolumePool: pool}
	f.svc = NewDatabaseService(f.mgr,
		WithEntitlementChecker(&mockEntitlementChecker{}),
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: info}),
		WithTenantDataRootResolver(&fakeDataRootResolver{roots: map[string]string{raftIsolatedTenantID: f.dataRoot}}),
		WithQuotaUsageRecorder(f.quota),
		WithDatabaseLogger(logger),
	)
	return f
}

// files lists every path under the node's and the tenant's directories.
func (f *raftIsolatedFixture) files(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, dir := range []string{f.nodeDir, f.dataRoot} {
		if err := filepath.WalkDir(dir, func(path string, _ fs.DirEntry, err error) error {
			out = append(out, path)
			return err
		}); err != nil {
			t.Fatalf("list %s: %v", dir, err)
		}
	}
	return out
}

// TestCreateForTenant_RaftIsolated_KeepsNamedBackend verifies a raft-isolated
// tenant's database keeps a local backend it names: it is no Raft group, is
// metered as a database only, and lives under the tenant's own root.
func TestCreateForTenant_RaftIsolated_KeepsNamedBackend(t *testing.T) {
	for _, backend := range []database.BackendType{database.BackendPebble, database.BackendMemory} {
		t.Run(string(backend), func(t *testing.T) {
			f := newRaftIsolatedFixture(t, database.Defaults{Backend: database.BackendRaft, Replicas: 3}, "default")

			got, err := f.svc.CreateForTenant(f.ctx, database.DatabaseConfig{Name: "app", Backend: backend})
			if err != nil {
				t.Fatalf("CreateForTenant(%s): %v", backend, err)
			}
			if got.Backend != backend {
				t.Errorf("Backend = %q, want %q", got.Backend, backend)
			}
			if got.Raft != nil || got.ShardID != 0 || got.Replicas != 0 {
				t.Errorf("Raft = %+v, ShardID = %d, Replicas = %d; want none of them on a local backend", got.Raft, got.ShardID, got.Replicas)
			}
			if want := filepath.Join(f.dataRoot, "databases", "app"); got.DataDir != want {
				t.Errorf("DataDir = %q, want %q", got.DataDir, want)
			}
			if !slices.Equal(f.quota.reserved, []quota.Resource{quota.ResourceDatabases}) {
				t.Errorf("reserved quotas = %v, want only %v", f.quota.reserved, quota.ResourceDatabases)
			}
		})
	}
}

// TestDropForTenant_RaftIsolated_RemovesNamedBackendStore verifies the drop of
// a raft-isolated tenant's pebble database removes its store from the tenant's
// root and gives back only the database it was metered as.
func TestDropForTenant_RaftIsolated_RemovesNamedBackendStore(t *testing.T) {
	f := newRaftIsolatedFixture(t, database.Defaults{}, "default")
	if _, err := f.svc.CreateForTenant(f.ctx, database.DatabaseConfig{Name: "app", Backend: database.BackendPebble}); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	dir := filepath.Join(f.dataRoot, "databases", "app")
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("the created store is not under the tenant's root: %v", err)
	}

	if err := f.svc.DropForTenant(f.ctx, "app"); err != nil {
		t.Fatalf("DropForTenant: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("store directory after the drop: %v, want it removed", err)
	}
	if !slices.Equal(f.quota.released, []quota.Resource{quota.ResourceDatabases}) {
		t.Errorf("released quotas = %v, want only %v", f.quota.released, quota.ResourceDatabases)
	}
}

// TestCreateForTenant_RaftIsolated_UnnamedBackend verifies the backend of a
// raft-isolated tenant's database that names none: the node's
// database_defaults.backend, then raft, and never the run mode's default.
func TestCreateForTenant_RaftIsolated_UnnamedBackend(t *testing.T) {
	tests := []struct {
		name     string
		defaults database.Defaults
		want     database.BackendType
	}{
		{"configured pebble", database.Defaults{Backend: database.BackendPebble}, database.BackendPebble},
		{"configured raft", database.Defaults{Backend: database.BackendRaft}, database.BackendRaft},
		{"nothing configured", database.Defaults{}, database.BackendRaft},
		{"standalone run mode", database.Defaults{RunMode: database.RunModeStandalone}, database.BackendRaft},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRaftIsolatedFixture(t, tt.defaults, "default")
			got, err := f.svc.CreateForTenant(f.ctx, database.DatabaseConfig{Name: "app"})
			if err != nil {
				t.Fatalf("CreateForTenant: %v", err)
			}
			if got.Backend != tt.want {
				t.Fatalf("Backend = %q, want %q", got.Backend, tt.want)
			}
			if raft := tt.want == database.BackendRaft; raft != (got.ShardID >= shard.UserMin) {
				t.Errorf("ShardID = %d on backend %q", got.ShardID, got.Backend)
			}
		})
	}
}

// wantRaftOption asserts err refuses the named raft option on a pebble
// database.
func wantRaftOption(option string) func(*testing.T, error) {
	return func(t *testing.T, err error) {
		t.Helper()
		refused, ok := errors.AsType[*database.RaftOptionsRequireRaftBackendError](err)
		if !ok || refused.Option != option || refused.Backend != database.BackendPebble {
			t.Fatalf("error = %v (%T), want RaftOptionsRequireRaftBackendError for %q", err, err, option)
		}
	}
}

// wantIsolationConflict asserts err refuses backend for raft isolation.
func wantIsolationConflict(backend database.BackendType) func(*testing.T, error) {
	return func(t *testing.T, err error) {
		t.Helper()
		refused, ok := errors.AsType[*database.BackendIsolationConflictError](err)
		if !ok || refused.Backend != backend || refused.Isolation != string(tenant.IsolationRaft) {
			t.Fatalf("error = %v (%T), want BackendIsolationConflictError for %q", err, err, backend)
		}
	}
}

// TestCreateForTenant_RaftIsolated_RefusedCombinations verifies a combination
// the binding rules refuse returns their typed error, and leaves nothing: no
// quota is touched, no file is written and no database is recorded.
func TestCreateForTenant_RaftIsolated_RefusedCombinations(t *testing.T) {
	const pool = "default"
	tests := []struct {
		name     string
		defaults database.Defaults
		pool     string
		cfg      database.DatabaseConfig
		check    func(*testing.T, error)
	}{
		{"file", database.Defaults{}, pool,
			database.DatabaseConfig{Backend: database.BackendFile}, wantIsolationConflict(database.BackendFile)},
		{"objstore", database.Defaults{}, pool,
			database.DatabaseConfig{Backend: database.BackendObjstore}, wantIsolationConflict(database.BackendObjstore)},
		{"file by node default", database.Defaults{Backend: database.BackendFile}, pool,
			database.DatabaseConfig{}, wantIsolationConflict(database.BackendFile)},
		{"raft over file", database.Defaults{}, pool,
			database.DatabaseConfig{Backend: database.BackendRaft, Raft: &database.DatabaseRaftConfig{StateStorage: database.BackendFile}},
			wantIsolationConflict(database.BackendFile)},
		{"raft over file by node default", database.Defaults{RaftStateStorage: database.BackendFile}, pool,
			database.DatabaseConfig{}, wantIsolationConflict(database.BackendFile)},
		{"pebble with replicas", database.Defaults{}, pool,
			database.DatabaseConfig{Backend: database.BackendPebble, Replicas: 3}, wantRaftOption("replicas")},
		{"pebble with a dedicated WAL", database.Defaults{}, pool,
			database.DatabaseConfig{Backend: database.BackendPebble, DedicatedWAL: true}, wantRaftOption("dedicated_wal")},
		{"pebble with a cluster mode", database.Defaults{}, pool,
			database.DatabaseConfig{Backend: database.BackendPebble, Raft: &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal}},
			wantRaftOption("raft.clusterMode")},
		{"pebble without a tenant root", database.Defaults{}, "",
			database.DatabaseConfig{Backend: database.BackendPebble},
			func(t *testing.T, err error) {
				t.Helper()
				refused, ok := errors.AsType[*database.BindingRootUnresolvedError](err)
				if !ok || refused.TenantID != raftIsolatedTenantID {
					t.Fatalf("error = %v (%T), want BindingRootUnresolvedError for %q", err, err, raftIsolatedTenantID)
				}
			}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newRaftIsolatedFixture(t, tt.defaults, tt.pool)
			before := f.files(t)
			cfg := tt.cfg
			cfg.Name = "refused"

			_, err := f.svc.CreateForTenant(f.ctx, cfg)
			tt.check(t, err)

			if len(f.quota.reserved) != 0 || len(f.quota.released) != 0 {
				t.Errorf("quota calls of a refused create: reserved %v, released %v; want none", f.quota.reserved, f.quota.released)
			}
			if after := f.files(t); !slices.Equal(before, after) {
				t.Errorf("a refused create wrote files: %v, had %v", after, before)
			}
			if _, err := f.mgr.Get("refused"); err == nil {
				t.Error("a refused create left a catalog record")
			}
		})
	}
}
