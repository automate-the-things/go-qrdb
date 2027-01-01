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

package idpmap

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

func TestRoleRevoker_DeletesMappingsOfRole(t *testing.T) {
	f := newFixture(t)
	doomed, kept := f.role(t, "", "dev"), f.role(t, "", "ops")
	for _, value := range []string{"a", "b"} {
		for _, id := range []string{doomed.ID, kept.ID} {
			q := request(id)
			q.Value = value
			if _, err := f.store.CreateMapping(f.ctx, q); err != nil {
				t.Fatalf("CreateMapping: %v", err)
			}
		}
	}

	// A failed sweep leaves the role Deleting, and a retry finishes it.
	f.kv.onBatch = func([]kvstore.Guard, []kvstore.KV) error { return errInjected }
	if err := f.roles.DeleteRole(f.ctx, doomed.ID); !errors.Is(err, errInjected) {
		t.Fatalf("DeleteRole = %v, want the injected failure", err)
	}
	f.kv.onBatch = nil
	f.kv.onScan = func(string) error { return errInjected }
	if err := f.roles.DeleteRole(f.ctx, doomed.ID); !errors.Is(err, errInjected) {
		t.Fatalf("DeleteRole = %v, want the injected failure", err)
	}
	f.kv.onScan = nil
	if err := f.roles.DeleteRole(f.ctx, doomed.ID); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}

	list, err := f.store.ListMappings(f.ctx, &ListMappingsRequest{TenantID: testTenant})
	if err != nil || list.Total != 2 {
		t.Fatalf("ListMappings = %+v, %v, want the two of the other role", list, err)
	}
	for _, m := range list.Mappings {
		if m.RoleID != kept.ID {
			t.Errorf("mapping of the deleted role is left: %+v", m)
		}
	}
	if n := len(f.kv.mappingKeys()); n != 6 {
		t.Errorf("%d keys left, want the 6 of two mappings", n)
	}
	revoked := 0
	for _, ev := range f.log.Snapshot() {
		if ev.Action == "delete" && ev.Attributes["reason"] == "role_deleted" && ev.Attributes["roleID"] == doomed.ID {
			revoked++
		}
	}
	if revoked != 2 {
		t.Errorf("%d audited deletes, want 2", revoked)
	}
}

func TestRoutingRoleRevoker_DeletesInTheTenantsStore(t *testing.T) {
	acme, globex := newMemKV(), newMemKV()
	resolver := mapResolver{"acme": acme, "globex": globex}
	svc, err := NewRoutingService(resolver, WithRoleLookup(liveInEveryTenant()))
	if err != nil {
		t.Fatalf("NewRoutingService: %v", err)
	}
	q := request("shared-role-id")
	q.TenantID = ""
	for _, id := range []string{"acme", "globex"} {
		if _, err := svc.CreateMapping(in(id), q); err != nil {
			t.Fatalf("CreateMapping(%s): %v", id, err)
		}
	}
	log := audit.NewRingBuffer(10)
	revoker, err := NewRoutingRoleRevoker(resolver, WithAuditLogger(log))
	if err != nil {
		t.Fatalf("NewRoutingRoleRevoker: %v", err)
	}
	for _, want := range []int{1, 0} { // the second call finds nothing
		if n, err := revoker.RevokeRole(in("acme"), "acme", "shared-role-id"); n != want || err != nil {
			t.Fatalf("RevokeRole = %d, %v, want %d", n, err, want)
		}
	}
	if len(acme.mappingKeys()) != 0 || len(globex.mappingKeys()) != 3 {
		t.Errorf("keys: acme %v, globex %v", acme.mappingKeys(), globex.mappingKeys())
	}
	if n := len(log.Snapshot()); n != 1 {
		t.Errorf("%d audit events, want 1", n)
	}
	if _, err := NewRoleRevoker(nil); err == nil {
		t.Error("NewRoleRevoker(nil) gave no error")
	}
}
