// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestCreateForTenant_IsolationRaft_RequestedBackend pins that a raft-isolated
// tenant's isolation and a database's backend compose (docs/databases/
// architecture.md, "Tenant isolation × backend composition"): a request that
// names no backend gets the tenant's raft default, a named local backend the
// resolver allows is created as requested, and one it refuses is refused with
// its typed error -- never silently created as a raft database.
func TestCreateForTenant_IsolationRaft_RequestedBackend(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir())
	mgr.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = mgr.Close() })
	svc := NewDatabaseService(mgr,
		WithEntitlementChecker(&mockEntitlementChecker{}),
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: raftTenant(t)}),
		WithDatabaseLogger(logger),
	)
	ctx := tenant.WithTenantID(context.Background(), "rt")

	info, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "dflt"})
	if err != nil {
		t.Fatalf("CreateForTenant(no backend): %v", err)
	}
	if info.Backend != database.BackendRaft || info.Raft == nil {
		t.Fatalf("no-backend create = backend %q raft %+v, want the raft default", info.Backend, info.Raft)
	}

	info, err = svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "cache", Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("CreateForTenant(memory): %v", err)
	}
	if info.Backend != database.BackendMemory || info.Raft != nil || info.ShardID != 0 {
		t.Fatalf("memory create = backend %q raft %+v shard %d, want a memory database", info.Backend, info.Raft, info.ShardID)
	}

	for _, backend := range []database.BackendType{database.BackendFile, database.BackendObjstore} {
		_, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "named-" + string(backend), Backend: backend})
		var conflict *database.BackendIsolationConflictError
		if !errors.As(err, &conflict) {
			t.Fatalf("CreateForTenant(%s) err = %v, want *database.BackendIsolationConflictError", backend, err)
		}
		if _, gerr := mgr.GetForTenant(ctx, "named-"+string(backend)); gerr == nil {
			t.Fatalf("refused %s create left a database behind", backend)
		}
	}

	_, err = svc.CreateForTenant(ctx, database.DatabaseConfig{
		Name: "opts", Backend: database.BackendMemory, Replicas: 3,
	})
	var opts *database.RaftOptionsRequireRaftBackendError
	if !errors.As(err, &opts) {
		t.Fatalf("CreateForTenant(memory, replicas) err = %v, want *database.RaftOptionsRequireRaftBackendError", err)
	}
}

// A raft-isolated tenant's request that omits its backend gets the node's
// configured database_defaults.backend, exactly as one naming that backend
// does; the dedicated Raft group is the default only when none is configured.
func TestCreateForTenant_IsolationRaft_ConfiguredDefaultBackendApplies(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir(), database.WithDefaults(database.Defaults{Backend: database.BackendPebble}))
	mgr.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = mgr.Close() })
	svc := NewDatabaseService(mgr,
		WithEntitlementChecker(&mockEntitlementChecker{}),
		WithTenantInfoLookup(&fakeTenantInfoLookup{info: &tenant.TenantInfo{ID: "rt", IsolationType: tenant.IsolationRaft, VolumePool: "pool"}}),
		WithTenantDataRootResolver(&fakeDataRootResolver{roots: map[string]string{"rt": t.TempDir()}}),
		WithDatabaseLogger(logger),
	)
	ctx := tenant.WithTenantID(context.Background(), "rt")

	omitted, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "omitted"})
	if err != nil {
		t.Fatalf("CreateForTenant(no backend): %v", err)
	}
	named, err := svc.CreateForTenant(ctx, database.DatabaseConfig{Name: "named", Backend: database.BackendPebble})
	if err != nil {
		t.Fatalf("CreateForTenant(pebble): %v", err)
	}
	for _, info := range []*database.DatabaseInfo{omitted, named} {
		if info.Backend != database.BackendPebble || info.Raft != nil || info.ShardID != 0 {
			t.Fatalf("%s = backend %q raft %+v shard %d, want the configured pebble default", info.Name, info.Backend, info.Raft, info.ShardID)
		}
	}
}
