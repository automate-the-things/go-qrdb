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
	"encoding/json"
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

// WithCreateOwner stamps the new tenant's record with owner, a token only the
// calling subsystem uses (read back by CreateOwnerReader), so that it can
// later tell a tenant it created from one another caller did. It also lets
// that subsystem finish its own interrupted create: a CreateTenant that meets
// a prefix tenant's record still StatusProvisioning under the same owner runs
// the first-admin binder on that record and activates it, where any other
// existing record is refused with ErrTenantAlreadyExists. The binder must
// therefore tolerate what an interrupted run of itself left. The caller
// serialises creates under one owner. An empty owner stamps nothing.
func WithCreateOwner(owner string) CreateTenantOption {
	return func(c *createTenantConfig) { c.owner = owner }
}

// CreateOwnerOf returns the owner opts carry (WithCreateOwner), or "" when
// they carry none.
func CreateOwnerOf(opts ...CreateTenantOption) string {
	return resolveCreateTenantOptions(opts).owner
}

// CreateOwnerReader reads back what WithCreateOwner stamped. This package's
// tenant services implement it; TenantServicer does not carry it.
type CreateOwnerReader interface {
	// GetTenantWithOwner is GetTenant that also returns the tenant's create
	// owner, empty when its create named none. Both come from one read.
	GetTenantWithOwner(ctx context.Context, tenantID string) (info *TenantInfo, owner string, err error)
}

var (
	_ CreateOwnerReader = (*TenantService)(nil)
	_ CreateOwnerReader = (*kvTenantService)(nil)
)

// GetTenantWithOwner implements CreateOwnerReader.
func (s *TenantService) GetTenantWithOwner(ctx context.Context, tenantID string) (*TenantInfo, string, error) {
	data, info, err := s.GetTenantRecord(ctx, tenantID)
	if err != nil {
		return nil, "", err
	}
	return withRecordOwner(data, info)
}

// GetTenantWithOwner implements CreateOwnerReader.
func (s *kvTenantService) GetTenantWithOwner(ctx context.Context, tenantID string) (*TenantInfo, string, error) {
	if tenantID == "" {
		return nil, "", ErrEmptyTenantID
	}
	data, info, err := s.readTenantRecord(ctx, tenantID)
	if err != nil {
		return nil, "", err
	}
	return withRecordOwner(data, info)
}

func withRecordOwner(data []byte, info *TenantInfo) (*TenantInfo, string, error) {
	owner, err := recordOwner(data)
	if err != nil {
		return nil, "", err
	}
	return info, owner, nil
}

// ownedRecord is a tenant record as stored: the info and, in the same value,
// the create owner. One value is written and removed as one, so a record
// never lacks its owner and an owner never outlives its record. The owner is
// kept out of TenantInfo because that is what callers are shown.
type ownedRecord struct {
	*TenantInfo
	CreateOwner string `json:"create_owner,omitempty"`
}

// encodeRecord returns the bytes stored for info. Every write of a tenant
// record goes through it, so none drops the owner.
func encodeRecord(info *TenantInfo, owner string) ([]byte, error) {
	return json.Marshal(ownedRecord{TenantInfo: info, CreateOwner: owner})
}

// recordOwner returns the create owner in a stored tenant record, empty when
// its create named none.
func recordOwner(data []byte) (string, error) {
	var stored struct {
		CreateOwner string `json:"create_owner"`
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		return "", &StoreError{Op: "unmarshal", Err: err}
	}
	return stored.CreateOwner, nil
}

// resumeCreate answers a create of id that found the record data. It finishes
// the caller's own interrupted create (WithCreateOwner) and refuses every
// other with ErrTenantAlreadyExists. Only a prefix tenant is resumed: a
// dedicated one also has barrier state this does not re-provision. A bind
// that fails undoes the create, as it does for a new one.
func resumeCreate(ctx context.Context, logger *slog.Logger, cfg createTenantConfig, id string, data []byte, undo func(context.Context, string) error, activate func(context.Context, string) (*TenantInfo, error)) (*TenantInfo, error) {
	if cfg.owner == "" || cfg.firstAdmin == nil {
		return nil, ErrTenantAlreadyExists
	}
	var info TenantInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, &StoreError{Op: "unmarshal", Err: err}
	}
	owner, err := recordOwner(data)
	if err != nil {
		return nil, err
	}
	if owner != cfg.owner || info.Status != StatusProvisioning || info.EffectiveIsolationType() != IsolationPrefix {
		return nil, ErrTenantAlreadyExists
	}
	logger.Info("resuming an interrupted tenant create", slog.String("tenant_id", id))
	if err := bindFirstAdmin(ctx, logger, cfg.firstAdmin, &info, undo, activate); err != nil {
		return nil, err
	}
	return &info, nil
}
