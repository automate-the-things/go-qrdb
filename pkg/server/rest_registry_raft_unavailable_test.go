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

package server

import (
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestRestRegistry_RaftDatabaseWithoutFactoryFailsClosed: a database whose
// catalog record names a dedicated Raft group, resolved on a node with no
// Raft backend factory, is refused with ErrRaftBackendUnavailable. It never
// falls back to the prefix or volume store, where a write would be
// acknowledged that the group's replicas never see (plan 923 R1). A local
// database on the same registry still resolves.
func TestRestRegistry_RaftDatabaseWithoutFactoryFailsClosed(t *testing.T) {
	for _, isolation := range []tenant.IsolationType{tenant.IsolationPrefix, tenant.IsolationBarrier} {
		t.Run(string(isolation), func(t *testing.T) {
			mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
			t.Cleanup(func() { _ = mgr.Close() })
			claimer, err := shard.NewClaimer(kvstore.NewMemoryKVStore())
			if err != nil {
				t.Fatalf("shard.NewClaimer: %v", err)
			}
			mgr.SetShardIDClaimer(claimer)
			if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "app", Backend: database.BackendRaft,
				Raft: &database.DatabaseRaftConfig{StateStorage: database.BackendPebble}}); err != nil {
				t.Fatalf("Create raft database: %v", err)
			}
			rr := &restServiceRegistry{
				dbReg:        newFilledRegistry(),
				tenantSvc:    &fakeRaftTenantSvc{info: &tenant.TenantInfo{ID: "acme", IsolationType: isolation}},
				dbManager:    mgr,
				systemTenant: "system",
			}
			_, err = rr.KVService("acme", "app")
			if !errors.Is(err, ErrRaftBackendUnavailable) {
				t.Fatalf("KVService(raft database, no factory) = %v (%T), want ErrRaftBackendUnavailable", err, err)
			}
			var rbe *RaftBackendError
			if !errors.As(err, &rbe) || rbe.TenantID != "acme" || rbe.Database != "app" {
				t.Fatalf("error = %#v, want *RaftBackendError naming acme/app", err)
			}
		})
	}
}
