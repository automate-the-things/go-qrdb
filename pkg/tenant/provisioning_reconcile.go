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
	"log/slog"
	"time"
)

// ProvisioningReconcileAge is how long a tenant record may stay
// StatusProvisioning before ReconcileProvisioning undoes it. A create binds
// its first admin in one call, well inside this bound, so a record older
// than it belongs to a create that never finished (the node stopped between
// the commit and the bind). A younger record may be a create still in
// flight and is left alone.
const ProvisioningReconcileAge = 10 * time.Minute

// initialStatus is the status CreateTenant commits a new record in: a create
// that binds a first admin commits StatusProvisioning, which auth refuses
// until the binder succeeds; the exempt create (no binder) commits
// StatusActive.
func initialStatus(binder FirstAdminBinder) Status {
	if binder == nil {
		return StatusActive
	}
	return StatusProvisioning
}

// createEndStatus is the status a create that binds a first admin ends in:
// StatusSuspended when it is held (WithCreateSuspended), else StatusActive.
func createEndStatus(held bool) Status {
	if held {
		return StatusSuspended
	}
	return StatusActive
}

// endProvisioning returns the record mutation that ends a create: it moves a
// StatusProvisioning record straight to end. A record in any other status is
// refused with *StatusTransitionError: it is not the create's to end
// (ReconcileProvisioning undid it, or it was never provisioning).
func endProvisioning(end Status) tenantRecordMutation {
	return func(info *TenantInfo) (func(error), error) {
		if info.Status != StatusProvisioning {
			return nil, &StatusTransitionError{TenantID: info.ID, From: info.Status, To: end}
		}
		info.Status = end
		return nil, nil
	}
}

// endCreate returns the step that moves a tenant's record from
// StatusProvisioning to end in one swap, committed against the record it
// read (swapRecord).
func (s *TenantService) endCreate(end Status) func(context.Context, string) (*TenantInfo, error) {
	return func(ctx context.Context, tenantID string) (*TenantInfo, error) {
		return s.swapRecord(ctx, tenantID, endProvisioning(end))
	}
}

// endCreate returns the step that moves a tenant's record from
// StatusProvisioning to end in one swap. See TenantService.endCreate.
func (s *kvTenantService) endCreate(end Status) func(context.Context, string) (*TenantInfo, error) {
	return func(ctx context.Context, tenantID string) (*TenantInfo, error) {
		return s.swapRecord(ctx, tenantID, endProvisioning(end))
	}
}

// TenantActivationError is the Cause of a *FirstAdminBindError when the
// binder succeeded but the record could not be moved from
// StatusProvisioning to StatusActive, or to StatusSuspended for a held
// create (WithCreateSuspended). The create is undone as for a binder
// failure.
type TenantActivationError struct {
	// TenantID is the tenant whose create could not be ended.
	TenantID string

	// Err is the store's or the transition's error.
	Err error
}

// Error implements error.
func (e *TenantActivationError) Error() string {
	return "tenant: end the create of tenant " + e.TenantID + " after binding its first admin: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *TenantActivationError) Unwrap() error { return e.Err }

// ProvisioningReconcileError reports the ids ReconcileProvisioning could not
// undo. The pass goes on past each one, so the error carries them all.
type ProvisioningReconcileError struct {
	// Failed maps each tenant id to the error its undo returned.
	Failed map[string]error
}

// Error implements error.
func (e *ProvisioningReconcileError) Error() string {
	errs := make([]error, 0, len(e.Failed))
	for id, err := range e.Failed {
		errs = append(errs, errors.New(id+": "+err.Error()))
	}
	return "tenant: undo unfinished creates: " + errors.Join(errs...).Error()
}

// provisioningRecords is what each tenant service contributes to
// reconcileProvisioning.
type provisioningRecords interface {
	tenantRecordReader

	ListTenants(ctx context.Context) ([]TenantInfo, error)

	// undoSelected undoes the create whose stored record is exactly record,
	// and returns errTenantRecordChanged, with the tenant left whole, when it
	// is another by now.
	undoSelected(ctx context.Context, tenantID string, record []byte) error
}

var (
	_ provisioningRecords = (*TenantService)(nil)
	_ provisioningRecords = (*kvTenantService)(nil)
)

// unfinishedCreate reports whether info is the record of a create that never
// finished: still StatusProvisioning ProvisioningReconcileAge after it was
// created.
func unfinishedCreate(info *TenantInfo, now time.Time) bool {
	return info.Status == StatusProvisioning && now.Sub(info.CreatedAt) >= ProvisioningReconcileAge
}

// undoUnfinished reads tenantID's record and, when it is still that of an
// unfinished create, undoes the create through undoSelected with the bytes it
// read. It reports false when there is nothing to undo: the create ended, or
// the tenant is gone, since the list or since this read.
func undoUnfinished(ctx context.Context, r provisioningRecords, tenantID string, now time.Time) (undone bool, err error) {
	record, info, err := r.readTenantRecord(ctx, tenantID)
	if errors.Is(err, ErrTenantNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !unfinishedCreate(info, now) {
		return false, nil
	}
	err = r.undoSelected(ctx, tenantID, record)
	if errors.Is(err, errTenantRecordChanged) {
		return false, nil
	}
	return err == nil, err
}

// reconcileProvisioning undoes every tenant r lists whose record is still
// StatusProvisioning and was created at least ProvisioningReconcileAge before
// now (the same undo a failed bind runs, so the id is retired as for any
// undone create). Each undo is of the record it was selected by: a create
// that ends before its undo commits keeps its tenant. On a store without a
// guarded batch only one that ends before the undo's read of the record is
// sure to; see TenantService.retire. It returns the ids it undid; a failed
// undo is collected in *ProvisioningReconcileError and the pass goes on. A
// tenant that carries a provision fence is such a failure: the undo refuses
// it with *ProvisionCleanupRefusedError and it is reported, not removed.
func reconcileProvisioning(ctx context.Context, logger *slog.Logger, r provisioningRecords, now time.Time) ([]string, error) {
	infos, err := r.ListTenants(ctx)
	if err != nil {
		return nil, err
	}
	var undone []string
	var failed map[string]error
	for i := range infos {
		info := &infos[i]
		if !unfinishedCreate(info, now) {
			continue
		}
		done, err := undoUnfinished(ctx, r, info.ID, now)
		if err != nil {
			if failed == nil {
				failed = make(map[string]error)
			}
			failed[info.ID] = err
			logger.Error("tenant reconcile: undoing a create whose first admin was never bound failed",
				slog.String("tenant_id", info.ID), slog.Any("error", err))
			continue
		}
		if !done {
			logger.Info("tenant reconcile: the record of an unfinished create changed or was removed before its undo; the undo changed nothing",
				slog.String("tenant_id", info.ID))
			continue
		}
		logger.Warn("tenant reconcile: undid a create whose first admin was never bound",
			slog.String("tenant_id", info.ID), slog.Time("created_at", info.CreatedAt))
		undone = append(undone, info.ID)
	}
	if failed != nil {
		return undone, &ProvisioningReconcileError{Failed: failed}
	}
	return undone, nil
}

// ReconcileProvisioning undoes every create whose first admin was never
// bound: a record still StatusProvisioning ProvisioningReconcileAge after
// its creation. It runs at the start of ReconcileDeletedTenants, so at boot
// and on every pass of that reconcile. It returns the ids it undid.
func (s *TenantService) ReconcileProvisioning(ctx context.Context) ([]string, error) {
	return reconcileProvisioning(ctx, s.logger, s, time.Now().UTC())
}

// ReconcileProvisioning undoes every create whose first admin was never
// bound. See TenantService.ReconcileProvisioning.
func (s *kvTenantService) ReconcileProvisioning(ctx context.Context) ([]string, error) {
	return reconcileProvisioning(ctx, s.logger, s, time.Now().UTC())
}

// reconcileProvisioningFirst runs ReconcileProvisioning ahead of the residue
// pass of ReconcileDeletedTenants, so the residue of a create it undoes is
// reclaimed in the same pass. Its failure is logged, not returned: the
// residue pass does not depend on it, and the next pass retries it.
func reconcileProvisioningFirst(ctx context.Context, logger *slog.Logger, run func(context.Context) ([]string, error)) {
	if _, err := run(ctx); err != nil {
		logger.Warn("tenant reconcile: unfinished creates left to the next pass", slog.Any("error", err))
	}
}
