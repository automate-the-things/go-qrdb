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

package tenant

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// ProvisioningReconcileAge is how long a tenant record may stay
// StatusProvisioning before ReconcileProvisioning undoes it. A create binds
// its first admin in one call, well inside this bound, so a record older
// than it belongs to a create that never finished (the node stopped between
// the commit and the bind). A younger record may be a create still in
// flight and is left alone.
const ProvisioningReconcileAge = 10 * time.Minute

// ProvisioningImportReconcileAge is how long a StatusProvisioning tenant
// that already owns databases is left alone. Only an import creates
// databases under a tenant before its activation, and an import runs for up
// to its own bound (service.TenantImportTimeout plus its undo), well past
// ProvisioningReconcileAge; a record older than this belongs to an import
// the node stopped in the middle of, whose undo never ran.
const ProvisioningImportReconcileAge = time.Hour

// ProvisioningDatabaseDropper drops a database an unfinished import created
// under a tenant that was never activated, so ReconcileProvisioning can undo
// the tenant record (which refuses while databases remain).
//
// ProvisioningImplicitDatabases names the databases the tenant holds content
// in without a catalog record (its implicit default database, and the
// shared SQL databases): an import restoring only those leaves no catalog
// record, so the reconcile asks for them to recognise it as an import.
type ProvisioningDatabaseDropper interface {
	DropProvisioningDatabase(ctx context.Context, tenantID, name string) error
	ProvisioningImplicitDatabases(ctx context.Context, tenantID string) ([]string, error)
}

// ProvisioningDropWiring is implemented by the tenant services that take a
// ProvisioningDatabaseDropper; qrdbd installs the tenant transfer store.
type ProvisioningDropWiring interface {
	SetProvisioningDatabaseDropper(d ProvisioningDatabaseDropper)
}

// errProvisioningImportInFlight marks a provisioning tenant whose databases
// may belong to an import still running: reconcile skips it this pass.
var errProvisioningImportInFlight = errors.New("tenant: provisioning tenant's import may still be running")

// provisioningRecordSwap commits a mutation against a tenant's record (the
// service's swapRecord): reconcile claims an unfinished create through it.
type provisioningRecordSwap func(ctx context.Context, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error)

// provisioningClaim is one reconcile pass's hold on the provisioning record
// it read. Each renew commits a no-op swap that requires the record to be
// that same incarnation (its CreatedAt), still StatusProvisioning, and,
// after the first renewal, unchanged since this pass's last one (its
// UpdatedAt, which every swap moves). Another pass's renewal, an import's
// activation, or a new tenant on the released id each fail the next renew,
// and the pass skips the tenant (errProvisioningImportInFlight): it never
// drops a database or undoes a record it did not hold. Without a swap
// (a store with no guarded swap wired) the pass runs unclaimed, as before.
type provisioningClaim struct {
	swap    provisioningRecordSwap
	id      string
	created time.Time
	held    time.Time
}

// renew re-takes the claim; see provisioningClaim.
func (c *provisioningClaim) renew(ctx context.Context) error {
	if c.swap == nil {
		return nil
	}
	info, err := c.swap(ctx, c.id, func(info *TenantInfo) (func(error), error) {
		if info.Status != StatusProvisioning || !info.CreatedAt.Equal(c.created) ||
			(!c.held.IsZero() && !info.UpdatedAt.Equal(c.held)) {
			return nil, errProvisioningImportInFlight
		}
		return nil, nil
	})
	if errors.Is(err, ErrTenantNotFound) {
		return errProvisioningImportInFlight
	}
	if err != nil {
		return err
	}
	c.held = info.UpdatedAt
	return nil
}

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

// activateProvisioned is the record mutation that ends a create: it moves a
// StatusProvisioning record to StatusActive. A record in any other status
// is refused with *StatusTransitionError: it is not the create's to
// activate (ReconcileProvisioning undid it, or it was never provisioning).
func activateProvisioned(info *TenantInfo) (func(error), error) {
	if info.Status != StatusProvisioning {
		return nil, &StatusTransitionError{TenantID: info.ID, From: info.Status, To: StatusActive}
	}
	info.Status = StatusActive
	return nil, nil
}

// activate moves tenantID's record from StatusProvisioning to StatusActive,
// committed against the record it read (swapRecord).
func (s *TenantService) activate(ctx context.Context, tenantID string) (*TenantInfo, error) {
	return s.swapRecord(ctx, tenantID, activateProvisioned)
}

// activate moves tenantID's record from StatusProvisioning to StatusActive.
// See TenantService.activate.
func (s *kvTenantService) activate(ctx context.Context, tenantID string) (*TenantInfo, error) {
	return s.swapRecord(ctx, tenantID, activateProvisioned)
}

// TenantActivationError is the Cause of a *FirstAdminBindError when the
// binder succeeded but the record could not be moved from
// StatusProvisioning to StatusActive. The create is undone as for a binder
// failure.
type TenantActivationError struct {
	// TenantID is the tenant whose activation failed.
	TenantID string

	// Err is the store's or the transition's error.
	Err error
}

// Error implements error.
func (e *TenantActivationError) Error() string {
	return "tenant: activate tenant " + e.TenantID + " after binding its first admin: " + e.Err.Error()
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

// reconcileProvisioning undoes every tenant record list returns that is
// still StatusProvisioning and was created at least ProvisioningReconcileAge
// before now, through undo (the service's UndoCreateTenant, the same undo a
// failed bind runs, so the id is retired as for any undone create). It
// returns the ids it undid; a failed undo is collected in
// *ProvisioningReconcileError and the pass goes on.
func reconcileProvisioning(ctx context.Context, logger *slog.Logger, list func(context.Context) ([]TenantInfo, error), undo func(context.Context, string) error, now time.Time) ([]string, time.Time, error) {
	infos, err := list(ctx)
	if err != nil {
		return nil, time.Time{}, err
	}
	// next is when the earliest record this pass skipped comes of age.
	var next time.Time
	later := func(at time.Time) {
		if next.IsZero() || at.Before(next) {
			next = at
		}
	}
	var undone []string
	var failed map[string]error
	for i := range infos {
		info := &infos[i]
		if info.Status != StatusProvisioning {
			continue
		}
		if now.Sub(info.CreatedAt) < ProvisioningReconcileAge {
			later(info.CreatedAt.Add(ProvisioningReconcileAge))
			continue
		}
		if err := undo(ctx, info.ID); err != nil {
			if errors.Is(err, errProvisioningImportInFlight) {
				later(info.CreatedAt.Add(ProvisioningImportReconcileAge))
				continue
			}
			if failed == nil {
				failed = make(map[string]error)
			}
			failed[info.ID] = err
			logger.Error("tenant reconcile: undoing a create whose first admin was never bound failed",
				slog.String("tenant_id", info.ID), slog.Any("error", err))
			continue
		}
		logger.Warn("tenant reconcile: undid a create whose first admin was never bound",
			slog.String("tenant_id", info.ID), slog.Time("created_at", info.CreatedAt))
		undone = append(undone, info.ID)
	}
	if failed != nil {
		return undone, next, &ProvisioningReconcileError{Failed: failed}
	}
	return undone, next, nil
}

// ReconcileProvisioning undoes every create whose first admin was never
// bound: a record still StatusProvisioning ProvisioningReconcileAge after
// its creation. It runs at the start of ReconcileDeletedTenants, so at boot
// and on every pass of that reconcile. It returns the ids it undid.
//
// A record the pass skips (a create or an import that may still be running)
// schedules another pass for when it comes of age, so an interrupted create
// is undone then even if nothing else triggers a pass (provisioningRetry).
func (s *TenantService) ReconcileProvisioning(ctx context.Context) ([]string, error) {
	now := time.Now().UTC()
	undone, next, err := s.reconcileProvisioningWith(ctx, s.logger, s.ListTenants, s.UndoCreateTenant, now, s.swapRecord)
	s.provisioningRetry.arm(s.logger, next, now, s.ReconcileProvisioning)
	return undone, err
}

// ReconcileProvisioning undoes every create whose first admin was never
// bound. See TenantService.ReconcileProvisioning.
func (s *kvTenantService) ReconcileProvisioning(ctx context.Context) ([]string, error) {
	now := time.Now().UTC()
	undone, next, err := s.reconcileProvisioningWith(ctx, s.logger, s.ListTenants, s.UndoCreateTenant, now, s.swapRecord)
	s.provisioningRetry.arm(s.logger, next, now, s.ReconcileProvisioning)
	return undone, err
}

// SetProvisioningDatabaseDropper implements ProvisioningDropWiring.
func (t *teardownSeams) SetProvisioningDatabaseDropper(d ProvisioningDatabaseDropper) {
	t.provisioningDropper = d
}

// reconcileProvisioningWith runs reconcileProvisioning with an undo that
// first clears what an unfinished import left: a provisioning tenant that
// owns databases is skipped while its import may still be running, and
// once older than ProvisioningImportReconcileAge its databases are dropped
// before the record is undone. Without a lister or dropper the undo runs as
// before (and refuses a tenant whose databases remain).
func (t *teardownSeams) reconcileProvisioningWith(ctx context.Context, logger *slog.Logger,
	list func(context.Context) ([]TenantInfo, error), undo func(context.Context, string) error, now time.Time,
	swap provisioningRecordSwap,
) ([]string, time.Time, error) {
	listed := make(map[string]TenantInfo)
	seen := func(ctx context.Context) ([]TenantInfo, error) {
		infos, err := list(ctx)
		for i := range infos {
			listed[infos[i].ID] = infos[i]
		}
		return infos, err
	}
	clearThenUndo := func(ctx context.Context, id string) error {
		claim := provisioningClaim{swap: swap, id: id, created: listed[id].CreatedAt}
		if err := claim.renew(ctx); err != nil {
			return err
		}
		if t.databases == nil {
			return undo(ctx, id)
		}
		names, err := t.databases.TenantDatabases(ctx, id)
		if err != nil {
			return err
		}
		// An import restoring only implicit databases owns no catalog
		// record; the content it wrote marks it as an import all the same,
		// so it gets the import's age and its content is cleared.
		if t.provisioningDropper != nil {
			implicit, err := t.provisioningDropper.ProvisioningImplicitDatabases(ctx, id)
			if err != nil {
				return err
			}
			for _, name := range implicit {
				if !slices.Contains(names, name) {
					names = append(names, name)
				}
			}
		}
		if len(names) == 0 {
			if err := claim.renew(ctx); err != nil {
				return err
			}
			return undo(ctx, id)
		}
		if now.Sub(listed[id].CreatedAt) < ProvisioningImportReconcileAge {
			return errProvisioningImportInFlight
		}
		if t.provisioningDropper != nil {
			for _, name := range names {
				// Each drop is preceded by a renewal of the claim, so a pass
				// that another finished and whose id a new tenant has taken
				// since stops before it drops that tenant's database.
				if err := claim.renew(ctx); err != nil {
					return err
				}
				if err := t.provisioningDropper.DropProvisioningDatabase(ctx, id, name); err != nil {
					return err
				}
			}
			logger.Warn("tenant reconcile: dropped the databases of an import that never finished",
				slog.String("tenant_id", id), slog.Any("databases", names))
		}
		if err := claim.renew(ctx); err != nil {
			return err
		}
		return undo(ctx, id)
	}
	return reconcileProvisioning(ctx, logger, seen, clearThenUndo, now)
}

// provisioningRetry re-runs the provisioning reconcile when the earliest
// record a pass skipped comes of age. Without it a record skipped at boot
// (an import interrupted shortly before a restart) waits for a pass that
// nothing may trigger: the tombstone watch sees no event for it.
type provisioningRetry struct {
	mu    sync.Mutex
	timer *time.Timer
	at    time.Time
}

// arm schedules run for at (zero: nothing to wait for), unless a pass is
// already scheduled no later. The pass runs on a background context; its
// failure is logged, and a record it skips again re-arms the retry.
func (r *provisioningRetry) arm(logger *slog.Logger, at, now time.Time, run func(context.Context) ([]string, error)) {
	if at.IsZero() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.timer != nil && !r.at.After(at) {
		return
	}
	if r.timer != nil {
		r.timer.Stop()
	}
	r.at = at
	// A second's slack puts the pass strictly past the record's age.
	r.timer = time.AfterFunc(at.Sub(now)+time.Second, func() {
		r.mu.Lock()
		r.timer, r.at = nil, time.Time{}
		r.mu.Unlock()
		reconcileProvisioningFirst(context.Background(), logger, run)
	})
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
