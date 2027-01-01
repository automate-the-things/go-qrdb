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
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestLocalHome_IndexLimit: a standalone home's index service enforces the
// node's index.max_indexes: a new name past the cap fails with
// *IndexLimitError.
func TestLocalHome_IndexLimit(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{
		Backend:    database.BackendPebble,
		DataDir:    t.TempDir(),
		MaxIndexes: 1,
		Registry:   f.reg,
	})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes: %v", err)
	}
	t.Cleanup(func() { _ = homes.Close() })
	idx := openHome(t, homes, f.addTenant(t, "acme")).Services().Index
	if err := idx.CreateIndex(ctx, "first", "f", service.IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex(first): %v", err)
	}
	var limit *service.IndexLimitError
	if err := idx.CreateIndex(ctx, "second", "g", service.IndexConfig{}); !errors.As(err, &limit) {
		t.Fatalf("CreateIndex past the cap = %v; want *IndexLimitError", err)
	}
}

// TestLocalHome_IndexCheckRefusesUnencodableDefinition: the home's index
// check refuses, at registration, a definition the index-create command
// cannot carry (a field name past its uint16 wire length), so an admitted
// home store never queues a declaration that would fail every later
// operation.
func TestLocalHome_IndexCheckRefusesUnencodableDefinition(t *testing.T) {
	f := encryptedHomeFixture(t)
	homes := f.newHomesOn(t, database.BackendMemory)
	long := string(make([]byte, 70000))
	err := homes.checkHomeIndexes("users", []kvstore.EntityIndex{{FieldName: "Email", JSONFieldName: long}})
	var reg *kvstore.IndexRegistrationError
	if !errors.As(err, &reg) {
		t.Fatalf("checkHomeIndexes(field of %d bytes) = %v, want *kvstore.IndexRegistrationError", len(long), err)
	}
	if err := homes.checkHomeIndexes("users", []kvstore.EntityIndex{{FieldName: "Email", JSONFieldName: "email"}}); err != nil {
		t.Fatalf("checkHomeIndexes(valid) = %v", err)
	}
}

// A unique index declared over values a home already holds twice is
// refused by the real adapter as a permanent refusal, so the tenant's
// declarations drop it instead of failing every later operation on the
// home -- including the delete that would clear the duplicate.
func TestLocalHome_UniqueIndexOverDuplicatesIsAPermanentRefusal(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store()
	for _, key := range []string{"member/1", "member/2"} {
		if err := store.Put(ctx, key, []byte(`{"email":"a@example.com"}`)); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}
	err := store.RegisterEntityIndexes("member", emailIndex)
	var refused *tenant.HomeIndexRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("RegisterEntityIndexes over duplicates = %v, want a *tenant.HomeIndexRefusedError", err)
	}
}

// TestAttachLocalTenantHomes_HomeHonorsMaxIndexes: a standalone home's index
// service refuses an index past the node's index.max_indexes, as the node's
// own and a raft home's do.
func TestAttachLocalTenantHomes_HomeHonorsMaxIndexes(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	n := &Node{StoreResolver: &homeRouterResolver{}, homeBackend: database.BackendMemory, homeMaxIndexes: 1}
	if !AttachLocalTenantHomes(n, f.reg, nil) {
		t.Fatal("AttachLocalTenantHomes refused")
	}
	t.Cleanup(func() { _ = n.localHomes.Close() })
	h, err := n.localHomes.openUnleased(f.addTenant(t, "acme"))
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if err := h.Services().Index.CreateIndex(ctx, "a", "f", service.IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex at the limit: %v", err)
	}
	err = h.Services().Index.CreateIndex(ctx, "b", "f", service.IndexConfig{})
	var le *service.IndexLimitError
	if !errors.As(err, &le) || le.Max != 1 {
		t.Fatalf("CreateIndex past the limit = %v, want *service.IndexLimitError{Max: 1}", err)
	}
}
