// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// countingObjstoreOpener serves every objstore database from a memory store
// and counts the opens, so a test sees whether a refused create reached the
// store at all.
type countingObjstoreOpener struct {
	mu    sync.Mutex
	opens int
}

func (o *countingObjstoreOpener) Open(database.ObjstoreStore) (storage.Storage, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.opens++
	return memory.NewStorage(), nil
}

func (o *countingObjstoreOpener) Destroy(context.Context, database.ObjstoreStore) error {
	return nil
}

func (o *countingObjstoreOpener) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.opens
}

// newObjstoreTenantService builds a DatabaseService over a Manager that
// serves objstore databases, for a tenant of the given isolation, with a
// quota checker that counts its calls.
func newObjstoreTenantService(t *testing.T, isolation tenant.IsolationType, defaults database.Defaults) (*DatabaseService, *database.Manager, *countingObjstoreOpener, *int) {
	t.Helper()
	opener := &countingObjstoreOpener{}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, t.TempDir(),
		database.WithObjstoreOpener(opener), database.WithDefaults(defaults))
	t.Cleanup(func() { _ = mgr.Close() })
	var quotaChecks int
	var mu sync.Mutex
	checker := &mockDatabaseQuotaChecker{checkFn: func(context.Context, string, quota.Resource) error {
		mu.Lock()
		defer mu.Unlock()
		quotaChecks++
		return nil
	}}
	lookup := &fakeTenantInfoLookup{info: &tenant.TenantInfo{ID: "acme", IsolationType: isolation}}
	svc, ok := NewDatabaseService(mgr, WithTenantInfoLookup(lookup), WithQuotaChecker(checker)).(*DatabaseService)
	if !ok {
		t.Fatal("NewDatabaseService() did not return *DatabaseService")
	}
	return svc, mgr, opener, &quotaChecks
}

// TestDatabaseService_CreateForTenant_ObjstoreIsolationRefused pins plan
// #1862 Q4 (rulings 1897, 1954): an objstore database is refused for a
// volume- or raft-isolated tenant, whose databases are all served from the
// tenant's own store, with *database.BackendIsolationConflictError,
// before any quota check, store open or catalog write.
func TestDatabaseService_CreateForTenant_ObjstoreIsolationRefused(t *testing.T) {
	for _, isolation := range []tenant.IsolationType{tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(isolation), func(t *testing.T) {
			svc, mgr, opener, quotaChecks := newObjstoreTenantService(t, isolation, database.Defaults{})
			ctx := tenant.WithTenantID(context.Background(), "acme")
			cfg := testDBConfig("objs-db")
			cfg.Backend = database.BackendObjstore

			_, err := svc.CreateForTenant(ctx, cfg)
			var conflict *database.BackendIsolationConflictError
			if !errors.As(err, &conflict) {
				t.Fatalf("CreateForTenant(%s tenant, objstore) error = %v (%T), want *database.BackendIsolationConflictError", isolation, err, err)
			}
			if conflict.Backend != database.BackendObjstore || conflict.Isolation != string(isolation) || conflict.Name != "objs-db" {
				t.Errorf("conflict = %+v, want objstore / %s / objs-db", conflict, isolation)
			}
			// OD-7 (ruling 1888 QR-9e): both reasons for a tenant with a
			// root; the node-key seal for a barrier tenant.
			wantReason := database.BackendIsolationKeyNamesVisibleDataOutsideRoot
			if isolation == tenant.IsolationBarrier {
				wantReason = database.BackendIsolationNotSealedUnderTenantKey
			}
			if conflict.Reason != wantReason {
				t.Errorf("conflict.Reason = %q, want %q", conflict.Reason, wantReason)
			}
			if *quotaChecks != 0 {
				t.Errorf("quota checked %d times before the refusal, want 0", *quotaChecks)
			}
			if n := opener.count(); n != 0 {
				t.Errorf("store opened %d times, want 0", n)
			}
			if _, getErr := mgr.Get("objs-db"); getErr == nil {
				t.Error("the refused database was left in the catalog")
			}
		})
	}
}

// TestDatabaseService_CreateForTenant_ObjstoreDefaultRefused: a backend the
// node's database_defaults supply meets the same refusal as a named one.
func TestDatabaseService_CreateForTenant_ObjstoreDefaultRefused(t *testing.T) {
	svc, mgr, opener, _ := newObjstoreTenantService(t, tenant.IsolationVolume,
		database.Defaults{Backend: database.BackendObjstore})
	ctx := tenant.WithTenantID(context.Background(), "acme")
	cfg := testDBConfig("objs-default")
	cfg.Backend = ""

	_, err := svc.CreateForTenant(ctx, cfg)
	var conflict *database.BackendIsolationConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("CreateForTenant(defaulted objstore) error = %v (%T), want *database.BackendIsolationConflictError", err, err)
	}
	if opener.count() != 0 {
		t.Error("the refused create opened a store")
	}
	if _, getErr := mgr.Get("objs-default"); getErr == nil {
		t.Error("the refused database was left in the catalog")
	}
}

// TestDatabaseService_CreateForTenant_ObjstoreIsolatedTenantAccepted: a
// barrier-isolated tenant, and the system tenant's isolation as recorded
// today (prefix, or none recorded), creates an objstore database through the
// node's opener (plan #1862 Q4, rulings 1897 and 1954).
func TestDatabaseService_CreateForTenant_ObjstoreIsolatedTenantAccepted(t *testing.T) {
	for _, isolation := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationPrefix, ""} {
		t.Run("isolation="+string(isolation), func(t *testing.T) {
			svc, mgr, opener, _ := newObjstoreTenantService(t, isolation, database.Defaults{})
			ctx := tenant.WithTenantID(context.Background(), "acme")
			cfg := testDBConfig("objs-ok")
			cfg.Backend = database.BackendObjstore

			if _, err := svc.CreateForTenant(ctx, cfg); err != nil {
				t.Fatalf("CreateForTenant(%q tenant, objstore) error = %v", isolation, err)
			}
			if opener.count() != 1 {
				t.Errorf("store opened %d times, want 1", opener.count())
			}
			if _, err := mgr.GetOwned("objs-ok", "acme"); err != nil {
				t.Errorf("GetOwned after create: %v", err)
			}
		})
	}
}
