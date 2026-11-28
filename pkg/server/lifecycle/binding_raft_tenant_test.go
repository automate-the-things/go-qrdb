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

package lifecycle_test

import (
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// newRaftTenantManager is a Manager whose binding factory sees every tenant
// as raft-isolated, with root as the tenant's data root on this node.
func newRaftTenantManager(t *testing.T, dir string, raftMode bool, tenantEnc func(string) (*atrest.Encryptor, error), root string) *database.Manager {
	t.Helper()
	svc := &isolationTenantService{isolation: tenant.IsolationRaft}
	f := lifecycle.NewLocalBindingFactory(database.BindingNode{DataDir: dir, RaftMode: raftMode}, nil, qrdbconfig.StorageConfig{},
		lifecycle.TenantServiceBindingLookup(
			func() tenant.TenantServicer { return svc },
			func() lifecycle.TenantDataRootResolver { return staticDataRoot(root) },
		)).WithTenantEncryptors(tenantEnc)
	mgr := database.NewManager(slog.Default(), dir, database.WithBackendFactory(f))
	cat, err := database.NewKVCatalog(kvstore.NewMemoryKVStore(), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	mgr.SetCatalog(cat)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// TestLocalBindingFactory_RaftTenantLocalBackends pins that a raft-isolated
// tenant's isolation and a database's local backend compose, on a standalone
// and on a raft-mode node: a memory or pebble database gets a store of its own
// under the tenant's data root, encrypted by the tenant's barrier, and file
// and objstore are refused with BackendIsolationConflictError (OD-7).
func TestLocalBindingFactory_RaftTenantLocalBackends(t *testing.T) {
	tenantEnc := atrest.New(newUnsealedBarrier(t))
	encs := func(string) (*atrest.Encryptor, error) { return tenantEnc, nil }
	for _, raftMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("raftMode=%v", raftMode), func(t *testing.T) {
			root := t.TempDir()
			mgr := newRaftTenantManager(t, t.TempDir(), raftMode, encs, root)

			db, err := mgr.Create(database.DatabaseConfig{TenantID: bindingTenant, Name: "p", Backend: database.BackendPebble})
			if err != nil {
				t.Fatalf("Create(pebble): %v", err)
			}
			mb := materialized(t, db)
			if want := filepath.Join(root, "databases", "p"); mb.DataRoot() != want {
				t.Fatalf("pebble DataRoot() = %q, want %q", mb.DataRoot(), want)
			}
			if b := mb.Binding(); b.Backend != database.BackendPebble || b.Encryptor != database.EncryptorTenant {
				t.Fatalf("pebble binding = %+v, want pebble under the tenant encryptor", b)
			}

			db, err = mgr.Create(database.DatabaseConfig{TenantID: bindingTenant, Name: "m", Backend: database.BackendMemory})
			if err != nil {
				t.Fatalf("Create(memory): %v", err)
			}
			if b := materialized(t, db).Binding(); b.Backend != database.BackendMemory || b.Encryptor != database.EncryptorTenant {
				t.Fatalf("memory binding = %+v, want memory under the tenant encryptor", b)
			}

			for _, backend := range []database.BackendType{database.BackendFile, database.BackendObjstore} {
				_, err := mgr.Create(database.DatabaseConfig{TenantID: bindingTenant, Name: "x" + string(backend), Backend: backend})
				var conflict *database.BackendIsolationConflictError
				if !errors.As(err, &conflict) {
					t.Fatalf("Create(%s) = %v, want *database.BackendIsolationConflictError", backend, err)
				}
			}
		})
	}
}
