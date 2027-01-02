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

package lifecycle_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// On a standalone node the composed tenant service undoes a create so that
// the same id can be created again: the gate is active and the roster is this
// node, which acknowledged its cleanup at the undo.
func TestBuildServices_UndoneTenantIDIsReusableOnAStandaloneNode(t *testing.T) {
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	node, _ := buildRoutedIAMNodeOn(t, host)

	ctx := context.Background()
	const id = "undone-tenant"
	if _, err := node.Tenant.CreateTenant(ctx, id, "Undone Tenant", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	undoer, ok := node.Tenant.(tenant.CreateUndoer)
	if !ok {
		t.Fatalf("tenant service %T does not undo a create", node.Tenant)
	}
	if err := undoer.UndoCreateTenant(ctx, id); err != nil {
		t.Fatalf("UndoCreateTenant: %v", err)
	}
	if _, err := node.Tenant.CreateTenant(ctx, id, "Undone Tenant", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant after the undo = %v, want the id reused", err)
	}
}

// A deletion still retires the id for good with the feature active.
func TestBuildServices_DeletedTenantIDStaysRetiredOnAStandaloneNode(t *testing.T) {
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	node, _ := buildRoutedIAMNodeOn(t, host)

	ctx := context.Background()
	const id = "deleted-tenant"
	if _, err := node.Tenant.CreateTenant(ctx, id, "Deleted Tenant", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := node.Tenant.DeleteTenant(ctx, id); err != nil {
		t.Fatalf("DeleteTenant: %v", err)
	}
	var deleted *tenant.TenantDeletedError
	if _, err := node.Tenant.CreateTenant(ctx, id, "Deleted Tenant", tenant.IsolationPrefix, tenanttest.FirstAdmin()); !errors.As(err, &deleted) {
		t.Fatalf("CreateTenant after a deletion = %v, want *tenant.TenantDeletedError", err)
	}
}
