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

package tenant

import (
	"context"
	"log/slog"
	"time"
)

// firstAdminUndoTimeout bounds the undo of a create whose first-admin binder
// failed. The undo runs detached from the caller's deadline, so a request
// that timed out still undoes its create, and bounded on its own.
const firstAdminUndoTimeout = 30 * time.Second

// FirstAdminBinder binds a new tenant's first Admin principal. CreateTenant
// runs it once the tenant record has committed, on the caller's context
// re-bound to the new tenant (WithTenantID); the authenticated identity is
// kept, so audit records still name the real caller.
//
// A binder error undoes the create: CreateTenant calls its own
// UndoCreateTenant, which retires the id as for any undone create, and
// returns a *FirstAdminBindError. A binder that writes records of its own
// removes them before it returns its error; CreateTenant undoes only the
// tenant record and what CreateTenant itself provisioned.
type FirstAdminBinder interface {
	BindFirstAdmin(ctx context.Context, info *TenantInfo) error
}

// FirstAdminBinderFunc adapts a function to a FirstAdminBinder.
type FirstAdminBinderFunc func(ctx context.Context, info *TenantInfo) error

// BindFirstAdmin implements FirstAdminBinder.
func (f FirstAdminBinderFunc) BindFirstAdmin(ctx context.Context, info *TenantInfo) error {
	return f(ctx, info)
}

// WithFirstAdmin names the binder CreateTenant runs to bind the new tenant's
// first Admin principal. A nil binder is ignored.
//
// A TenantServicer that decorates another forwards its options unchanged,
// so the binder reaches the service that commits the record.
func WithFirstAdmin(b FirstAdminBinder) CreateTenantOption {
	return func(c *createTenantConfig) {
		if b != nil {
			c.firstAdmin = b
		}
	}
}

// FirstAdminOf returns the binder opts carry (WithFirstAdmin), or nil when
// they carry none. It is for a TenantServicer implemented outside this
// package, which must run the binder exactly as CreateTenant does.
func FirstAdminOf(opts ...CreateTenantOption) FirstAdminBinder {
	return resolveCreateTenantOptions(opts).firstAdmin
}

// FirstAdminExempt reports whether a create of id on ctx may name no first
// admin: only an internal call (WithInternalCall) for an id the platform
// reserves. Today that is the system tenant, which first boot creates and
// whose admin it mints in the same call. WithInternalCall is exported, so
// the marker alone exempts nothing: an internal call for an id that is not
// reserved still needs a binder.
func FirstAdminExempt(ctx context.Context, id string) bool {
	return isInternalCall(ctx) && reservedTenantIDReason(id) != nil
}

// requireFirstAdmin refuses a create of id that names no first-admin binder,
// unless FirstAdminExempt holds. It runs before the reserved-id check, the
// undo gate and any provisioning, so a refused create writes nothing.
func requireFirstAdmin(ctx context.Context, id string, binder FirstAdminBinder) error {
	if binder != nil || FirstAdminExempt(ctx, id) {
		return nil
	}
	return &FirstAdminRequiredError{TenantID: id}
}

// bindFirstAdmin runs binder for the committed tenant info, which CreateTenant
// committed StatusProvisioning (initialStatus). On the binder's success it
// moves the record to StatusActive through activate and updates info to the
// activated record, before CreateTenant returns. On a binder error, or an
// activation error (*TenantActivationError), it undoes the create through
// undo, on a context detached from the caller's deadline and bounded by
// firstAdminUndoTimeout, and returns a *FirstAdminBindError carrying both
// errors. A nil binder binds nothing: requireFirstAdmin already refused the
// create unless it is exempt, and an exempt create committed StatusActive.
//
// The binder writes into the provisioning tenant from inside the service,
// not through the auth middleware, so the provisioning status refuses none
// of its writes.
func bindFirstAdmin(ctx context.Context, logger *slog.Logger, binder FirstAdminBinder, info *TenantInfo, undo func(context.Context, string) error, activate func(context.Context, string) (*TenantInfo, error)) error {
	if binder == nil {
		return nil
	}
	bindErr := binder.BindFirstAdmin(WithTenantID(ctx, info.ID), info)
	if bindErr == nil {
		active, actErr := activate(ctx, info.ID)
		if actErr == nil {
			*info = *active
			return nil
		}
		bindErr = &TenantActivationError{TenantID: info.ID, Err: actErr}
	}
	undoCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), firstAdminUndoTimeout)
	defer cancel()
	undoErr := undo(undoCtx, info.ID)
	if undoErr != nil {
		logger.Error("tenant create: binding its first admin failed and undoing the create failed",
			slog.String("tenant_id", info.ID), slog.Any("cause", bindErr), slog.Any("error", undoErr))
	} else {
		logger.Warn("tenant create undone: binding its first admin failed",
			slog.String("tenant_id", info.ID), slog.Any("cause", bindErr))
	}
	return &FirstAdminBindError{TenantID: info.ID, Cause: bindErr, UndoErr: undoErr}
}
