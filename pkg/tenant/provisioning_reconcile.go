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
	"errors"
	"log/slog"
	"runtime"
	"sync"
	"time"
	"weak"
)

// ProvisioningReconcileAge is how long a tenant record may stay
// StatusProvisioning before ReconcileProvisioning undoes it. A create binds
// its first admin in one call, well inside this bound, so a record older
// than it belongs to a create that never finished (the node stopped between
// the commit and the bind). A younger record may be a create still in
// flight and is left alone.
//
// A create that holds a provision fence may take longer, so its age does not
// tell. It counts as abandoned once a reconciler has itself seen its fence
// and its beat stand still for this long.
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

// reconcileProvisioning undoes every tenant record list returns that is
// still StatusProvisioning and was created at least ProvisioningReconcileAge
// before now, through undo (the service's UndoCreateTenant, the same undo a
// failed bind runs, so the id is retired as for any undone create). It
// returns the ids it undid; a failed undo is collected in
// *ProvisioningReconcileError and the pass goes on. A tenant that carries a
// provision fence is such a failure: undo refuses it with
// *ProvisionCleanupRefusedError and it is reported, not removed.
func reconcileProvisioning(ctx context.Context, logger *slog.Logger, list func(context.Context) ([]TenantInfo, error), undo func(context.Context, string) error, now time.Time) ([]string, error) {
	infos, err := list(ctx)
	if err != nil {
		return nil, err
	}
	var undone []string
	var failed map[string]error
	for i := range infos {
		info := &infos[i]
		if info.Status != StatusProvisioning || now.Sub(info.CreatedAt) < ProvisioningReconcileAge {
			continue
		}
		if err := undo(ctx, info.ID); err != nil {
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
		return undone, &ProvisioningReconcileError{Failed: failed}
	}
	return undone, nil
}

// provisionSighting is what a reconcile pass saw of a tenant's fenced create,
// and when a pass of this node first saw exactly that. since carries this
// node's monotonic clock: no time another node wrote is compared.
type provisionSighting struct {
	fence, beat string
	since       time.Time
}

// provisionWatch remembers, by tenant id, the provisionSighting of every
// fenced create the reconcile passes of one tenant service are waiting for.
type provisionWatch struct{ seen sync.Map }

// provisionWatches holds each tenant service's provisionWatch under a weak
// pointer to the service, so that it does not keep the service alive.
var provisionWatches sync.Map

// provisionWatchOf returns the provisionWatch of svc, the same one for each
// pass. It goes when svc does.
func provisionWatchOf[S any](svc *S) *provisionWatch {
	key := weak.Make(svc)
	fresh := &provisionWatch{}
	held, _ := provisionWatches.LoadOrStore(key, fresh)
	if watch, ok := held.(*provisionWatch); ok && watch != fresh {
		return watch
	}
	runtime.AddCleanup(svc, func(key weak.Pointer[S]) { provisionWatches.Delete(key) }, key)
	return fresh
}

// tenants lists the tenants through list and forgets every create that is no
// longer provisioning. A list that fails forgets them all: while the store
// does not answer, a live create cannot advance its beat either.
func (w *provisionWatch) tenants(ctx context.Context, list func(context.Context) ([]TenantInfo, error)) ([]TenantInfo, error) {
	infos, err := list(ctx)
	if err != nil {
		w.seen.Clear()
		return nil, err
	}
	provisioning := make(map[any]bool)
	for i := range infos {
		if infos[i].Status == StatusProvisioning {
			provisioning[infos[i].ID] = true
		}
	}
	w.seen.Range(func(id, _ any) bool {
		if !provisioning[id] {
			w.seen.Delete(id)
		}
		return true
	})
	return infos, nil
}

// abandoned returns the exact bytes of tenantID's provision fence when a
// create holds it and this node has seen both the fence and the beat
// unchanged for ProvisioningReconcileAge, else nil. A read that fails starts
// the wait again, for the reason tenants gives.
func (w *provisionWatch) abandoned(ctx context.Context, read tombstoneReader, tenantID string) ([]byte, error) {
	data, err := readProvisionFence(ctx, read, tenantID)
	if err != nil {
		w.seen.Delete(tenantID)
		return nil, err
	}
	var fence provisionFence
	if data != nil {
		if err := json.Unmarshal(data, &fence); err != nil {
			return nil, &StoreError{Op: "provision-fence-unmarshal", Err: err}
		}
	}
	if fence.Holder != provisionHolderImport {
		w.seen.Delete(tenantID)
		return nil, nil
	}
	beat, err := read(ctx, provisionBeatKey(tenantID))
	if err != nil && !isAbsent(err) {
		w.seen.Delete(tenantID)
		return nil, newStoreError("provision-beat-get", err)
	}
	now := provisionSighting{fence: string(data), beat: string(beat), since: time.Now()}
	seen, _ := w.seen.Load(tenantID)
	if last, ok := seen.(provisionSighting); ok && last.fence == now.fence && last.beat == now.beat {
		if now.since.Sub(last.since) < ProvisioningReconcileAge {
			return nil, nil
		}
		return data, nil
	}
	w.seen.Store(tenantID, now)
	return nil, nil
}

// reconcile is reconcileProvisioning with an eye on the creates undo refuses
// because they hold a provision fence. One that is abandoned loses its fence
// to a cleanup claim, from exactly the bytes that were seen standing still:
// whatever that create still sends is refused from then on, and a create
// that activated or was taken over in between keeps what it has. The tenant
// is left as it is and reported as refused either way.
func (w *provisionWatch) reconcile(ctx context.Context, logger *slog.Logger, store any, read tombstoneReader, list func(context.Context) ([]TenantInfo, error), undo func(context.Context, string) error) ([]string, error) {
	watched := func(ctx context.Context) ([]TenantInfo, error) { return w.tenants(ctx, list) }
	claiming := func(ctx context.Context, tenantID string) error {
		err := undo(ctx, tenantID)
		if _, fenced := errors.AsType[*ProvisionCleanupRefusedError](err); !fenced {
			return err
		}
		judged, jerr := w.abandoned(ctx, read, tenantID)
		if jerr != nil || judged == nil {
			return errors.Join(err, jerr)
		}
		if _, terr := takeOverProvision(ctx, store, read, tenantID, judged); terr != nil {
			return errors.Join(err, terr)
		}
		w.seen.Delete(tenantID)
		logger.Warn("tenant reconcile: took the provision fence of an abandoned create; nothing of the tenant was removed",
			slog.String("tenant_id", tenantID))
		return err
	}
	return reconcileProvisioning(ctx, logger, watched, claiming, time.Now().UTC())
}

// ReconcileProvisioning undoes every create whose first admin was never
// bound: a record still StatusProvisioning ProvisioningReconcileAge after
// its creation. It runs at the start of ReconcileDeletedTenants, so at boot
// and on every pass of that reconcile. It returns the ids it undid.
//
// A create that holds a provision fence is not undone. Once this service has
// seen it make no progress for ProvisioningReconcileAge it takes the fence
// over, which ends the create and removes nothing.
func (s *TenantService) ReconcileProvisioning(ctx context.Context) ([]string, error) {
	return provisionWatchOf(s).reconcile(ctx, s.logger, s.store, s.store.Get, s.ListTenants, s.UndoCreateTenant)
}

// ReconcileProvisioning undoes every create whose first admin was never
// bound. See TenantService.ReconcileProvisioning.
func (s *kvTenantService) ReconcileProvisioning(ctx context.Context) ([]string, error) {
	return provisionWatchOf(s).reconcile(ctx, s.logger, s.store, s.store.Get, s.ListTenants, s.UndoCreateTenant)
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
