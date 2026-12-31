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

// Package tenanttest holds test helpers for callers of
// tenant.TenantServicer.CreateTenant and for its test doubles.
package tenanttest

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// FirstAdmin is the first-admin option a test passes to CreateTenant when
// the test is not about the first admin. CreateTenant refuses a create that
// names no first admin (tenant.FirstAdminRequiredError); this binder binds
// no principal and succeeds, so the test exercises what it is about. A test
// of the first-admin contract passes its own binder.
func FirstAdmin() tenant.CreateTenantOption {
	return tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(context.Context, *tenant.TenantInfo) error {
		return nil
	}))
}

// Bind is what a CreateTenant test double runs once it has "committed"
// info, so the double keeps tenant.TenantService's first-admin contract: a
// create that names no first admin is refused with
// *tenant.FirstAdminRequiredError; the binder runs on ctx re-bound to the
// tenant; a binder error undoes the create through undo (when not nil) and
// returns *tenant.FirstAdminBindError. A held create
// (tenant.WithCreateSuspended) sets info's status to tenant.StatusSuspended
// once the binder succeeds, and is refused with
// *tenant.CreateSuspendedNeedsFirstAdminError when it names no first admin.
func Bind(ctx context.Context, info *tenant.TenantInfo, undo func(context.Context, string) error, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	binder := tenant.FirstAdminOf(opts...)
	held := tenant.CreateSuspendedOf(opts...)
	if binder == nil {
		if held {
			return nil, &tenant.CreateSuspendedNeedsFirstAdminError{TenantID: info.ID}
		}
		if tenant.FirstAdminExempt(ctx, info.ID) {
			return info, nil
		}
		return nil, &tenant.FirstAdminRequiredError{TenantID: info.ID}
	}
	if err := binder.BindFirstAdmin(tenant.WithTenantID(ctx, info.ID), info); err != nil {
		var undoErr error
		if undo != nil {
			undoErr = undo(context.WithoutCancel(ctx), info.ID)
		}
		return nil, &tenant.FirstAdminBindError{TenantID: info.ID, Cause: err, UndoErr: undoErr}
	}
	if held {
		info.Status = tenant.StatusSuspended
	}
	return info, nil
}
