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
	"errors"
	"fmt"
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
// ActivationFailureHandler is implemented by a FirstAdminBinder that wrote
// more than the first admin into the provisioning tenant (a tenant import
// restores its databases there). When the activation after a successful
// bind fails, bindFirstAdmin calls ActivationFailed before it undoes the
// create, on the undo's detached context: the cleanup runs while the
// failed create still holds the id, never after the undo has freed it for
// another create. Its error is reported in the FirstAdminBindError's
// UndoErr as an *ActivationCleanupError; the undo still runs.
type ActivationFailureHandler interface {
	ActivationFailed(ctx context.Context, info *TenantInfo, cause error) error
}

// ActivationCleanupError reports that an ActivationFailureHandler's cleanup
// failed after a tenant's activation failed.
type ActivationCleanupError struct {
	TenantID string
	Err      error
}

func (e *ActivationCleanupError) Error() string {
	return fmt.Sprintf("tenant %q: cleanup after a failed activation: %v", e.TenantID, e.Err)
}

func (e *ActivationCleanupError) Unwrap() error { return e.Err }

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
	// The cleanup and the undo are each bounded on their own, both detached
	// from a caller that may have given up: a cleanup that runs long (an
	// import's handler drops restored databases on its own, longer budget)
	// must not leave the undo an expired context and the id occupied.
	var cleanupErr error
	var act *TenantActivationError
	if h, ok := binder.(ActivationFailureHandler); ok && errors.As(bindErr, &act) {
		// The binder's own writes are removed while this create still
		// holds the id: after the undo below the id may be reused, and a
		// cleanup then would act on the new tenant.
		cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), firstAdminUndoTimeout)
		cleanupErr = h.ActivationFailed(WithTenantID(cleanupCtx, info.ID), info, bindErr)
		cancelCleanup()
		if cleanupErr != nil {
			logger.Error("tenant create: cleaning up after a failed activation failed",
				slog.String("tenant_id", info.ID), slog.Any("cause", bindErr), slog.Any("error", cleanupErr))
		}
	}
	undoCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), firstAdminUndoTimeout)
	defer cancel()
	undoErr := undo(undoCtx, info.ID)
	if cleanupErr != nil {
		undoErr = errors.Join(&ActivationCleanupError{TenantID: info.ID, Err: cleanupErr}, undoErr)
	}
	if undoErr != nil {
		logger.Error("tenant create: binding its first admin failed and undoing the create failed",
			slog.String("tenant_id", info.ID), slog.Any("cause", bindErr), slog.Any("error", undoErr))
	} else {
		logger.Warn("tenant create undone: binding its first admin failed",
			slog.String("tenant_id", info.ID), slog.Any("cause", bindErr))
	}
	return &FirstAdminBindError{TenantID: info.ID, Cause: bindErr, UndoErr: undoErr}
}
