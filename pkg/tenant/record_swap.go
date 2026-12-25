// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// maxTenantUpdateAttempts bounds how many times a tenant record write re-reads
// the record after losing its compare-and-swap to another writer. Each lost
// attempt means some other write of the same tenant committed, so the bound
// is reached only under sustained contention on one record; the request
// context bounds the retry as well.
const maxTenantUpdateAttempts = 8

// tenantRecordSwapper is the replicated compare-and-swap every tenant record
// write commits through: kvstore.AtomicKVStore's, or a seal backend's guarded
// swap.
type tenantRecordSwapper interface {
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
}

// tenantRecordReader is what each tenant service contributes to
// swapTenantRecord.
type tenantRecordReader interface {
	// readTenantRecord returns the stored bytes of tenantID's record and
	// their decoding.
	readTenantRecord(ctx context.Context, tenantID string) ([]byte, *TenantInfo, error)
}

// tenantRecordUpdater is what each tenant service contributes to
// updateTenantRecord.
type tenantRecordUpdater interface {
	tenantRecordReader

	// checkTenantUpdate runs the service's own checks of patch against info,
	// the record the update commits over.
	checkTenantUpdate(ctx context.Context, info *TenantInfo, patch TenantPatch) error

	beginStatusChange(ctx context.Context, tenantID string, from, to Status) (func(error), error)

	// fencePlacementChange moves tenantID's identity fence after an update
	// moved it off a placement that takes identity claims.
	fencePlacementChange(ctx context.Context, tenantID string) error
}

// tenantRecordMutation applies one write to info, the tenant record as
// committed, and returns the settle function of what it began alongside the
// write (a status audit), which swapTenantRecord calls with the attempt's
// outcome. A nil settle means it began nothing. A mutation runs once per
// attempt, each time on a freshly read record.
type tenantRecordMutation func(info *TenantInfo) (settle func(error), err error)

// swapTenantRecord applies mutate to tenantID's record and commits it against
// the record it read. Every check a mutation makes runs against that same
// record, so a write built on a stale read can never commit: its swap loses,
// and it re-reads and re-applies the mutation to what was committed in
// between. A write that does not set the status therefore keeps a concurrent
// suspension.
//
// A lost attempt settles what its mutation began with *ConcurrentUpdateError,
// since that write was not committed. A store without compare-and-swap
// (swapper nil, or a swap answering seal.ErrGuardedSwapUnsupported) is
// refused with ErrTenantUpdateNotAtomic: a blind write in its place is the
// defect this closes.
func swapTenantRecord(ctx context.Context, r tenantRecordReader, swapper tenantRecordSwapper, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error) {
	if swapper == nil {
		return nil, ErrTenantUpdateNotAtomic
	}
	key := metadataPrefix + tenantID
	for attempt := 1; attempt <= maxTenantUpdateAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		read, info, err := r.readTenantRecord(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		inherited := inheritQuotas(r, info)
		settle, err := mutate(info)
		if err != nil {
			return nil, err
		}
		inherited.release(info)
		if settle == nil {
			settle = func(error) {}
		}
		info.UpdatedAt = time.Now().UTC()

		next, err := json.Marshal(info)
		if err != nil {
			serr := &StoreError{Op: "marshal", Err: err}
			settle(serr)
			return nil, serr
		}
		handled, swapped, err := fencedSwap(ctx, swapper, key, read, next)
		if !handled {
			swapped, err = swapper.CompareAndSwap(ctx, key, read, next)
		}
		if errors.Is(err, ErrTighteningLeaseExpired) || errors.Is(err, ErrTighteningNotAtomic) {
			settle(err)
			return nil, err
		}
		if errors.Is(err, seal.ErrGuardedSwapUnsupported) {
			settle(ErrTenantUpdateNotAtomic)
			return nil, ErrTenantUpdateNotAtomic
		}
		if err != nil {
			settle(err)
			return nil, &StoreError{Op: "put", Err: err}
		}
		if swapped {
			settle(nil)
			return info, nil
		}
		settle(&ConcurrentUpdateError{TenantID: tenantID, Attempts: attempt})
	}
	return nil, &ConcurrentUpdateError{TenantID: tenantID, Attempts: maxTenantUpdateAttempts}
}

// updateTenantRecord applies patch to tenantID's record through
// swapTenantRecord. The service's checks and the status transition run
// against the record the update commits over, so a status change is refused
// when the committed status no longer permits it, and only a patch that sets
// the status begins a status audit.
func updateTenantRecord(ctx context.Context, u tenantRecordUpdater, swapper tenantRecordSwapper, tenantID string, patch TenantPatch) (*TenantInfo, error) {
	// leavesClaims is set by the attempt that reaches the store when the
	// patch moves the tenant from a placement that takes identity claims to
	// one that takes none. Each attempt recomputes it from the record it
	// read.
	leavesClaims := false
	info, err := swapTenantRecord(ctx, u, swapper, tenantID, func(info *TenantInfo) (func(error), error) {
		leavesClaims = false
		if err := u.checkTenantUpdate(ctx, info, patch); err != nil {
			return nil, err
		}
		if err := requireTighteningFence(ctx, info, patch); err != nil {
			return nil, err
		}
		fromStatus := info.Status
		fromIsolation := info.EffectiveIsolationType()
		if err := applyStatus(info, patch); err != nil {
			return nil, err
		}
		if patch.IsolationType != "" {
			info.IsolationType = patch.IsolationType
		}
		if patch.IsolationPolicy != "" {
			info.IsolationPolicy = patch.IsolationPolicy
		}
		if patch.Name != "" {
			info.Name = patch.Name
		}
		applyDescriptive(info, patch)
		applyRegistrationMode(info, patch.RegistrationMode)
		settle, err := u.beginStatusChange(ctx, tenantID, fromStatus, info.Status)
		if err != nil {
			return nil, err
		}
		leavesClaims = !IAMBehindTenantBarrier(fromIsolation) && IAMBehindTenantBarrier(info.EffectiveIsolationType())
		return settle, nil
	})
	if leavesClaims {
		// After the commit, and also after a commit error that may have
		// landed: a create that read the fence under the old placement
		// passed its placement check before this commit, so moving the
		// fence now refuses its batch (fencePlacementChange).
		if ferr := u.fencePlacementChange(ctx, tenantID); ferr != nil {
			return nil, errors.Join(err, ferr)
		}
	}
	return info, err
}

// replaceQuotas and replaceEntitlements are UpdateQuotas' and
// UpdateEntitlements' writes.
func replaceQuotas(quotas *quota.Quotas) tenantRecordMutation {
	return func(info *TenantInfo) (func(error), error) {
		info.Quotas = keepUsage(quotas, info.Quotas)
		return nil, nil
	}
}

// keepUsage returns a copy of limits carrying the current usage counters of
// stored. An update sets limits only: the counters are the record's own
// accounting (a sqlite-vfs database slot, a database, a raft group), so a
// request that names limits must not reset them. Done inside the record
// swap, it keeps usage that another writer changed between read and write.
func keepUsage(limits, stored *quota.Quotas) *quota.Quotas {
	if limits == nil || stored == nil {
		return limits
	}
	next := *limits
	next.CurrentDatabases = stored.CurrentDatabases
	next.CurrentRaftGroups = stored.CurrentRaftGroups
	next.CurrentTotalReplicas = stored.CurrentTotalReplicas
	next.CurrentCollections = stored.CurrentCollections
	next.CurrentKeys = stored.CurrentKeys
	next.CurrentStorageBytes = stored.CurrentStorageBytes
	next.CurrentDatabaseSizeBytes = stored.CurrentDatabaseSizeBytes
	next.CurrentUsers = stored.CurrentUsers
	next.CurrentRoles = stored.CurrentRoles
	next.CurrentCertificates = stored.CurrentCertificates
	next.CurrentBackups = stored.CurrentBackups
	next.CurrentVectorDims = stored.CurrentVectorDims
	next.CurrentTSMetrics = stored.CurrentTSMetrics
	next.CurrentDedicatedWALGroups = stored.CurrentDedicatedWALGroups
	next.CurrentSQLiteDatabases = stored.CurrentSQLiteDatabases
	next.CurrentSystemBarrierBytes = stored.CurrentSystemBarrierBytes
	return &next
}

// inheritedQuotaSource is what a tenant service whose records without quotas
// of their own inherit operator-configured default limits contributes to
// swapTenantRecord.
type inheritedQuotaSource interface {
	// inheritedQuotas returns a fresh copy of the limits a record without
	// quotas of its own is held to, with every usage counter at zero, or nil
	// when there are none (all limits at the system default).
	inheritedQuotas() *quota.Quotas
}

// inheritedQuotas implements inheritedQuotaSource: the limits are the
// default quotas TenantService.Quotas reports for a tenant with none.
func (s *TenantService) inheritedQuotas() *quota.Quotas {
	if s.defaultQuotas == nil {
		return nil
	}
	return keepUsage(s.defaultQuotas, &quota.Quotas{})
}

// inheritance is the inherited quota a mutation was handed, as handed.
type inheritance struct {
	handed *quota.Quotas
	as     quota.Quotas
}

// inheritQuotas hands a record with no quotas of its own the limits it
// inherits, so that a usage write checks the limit in force and stores its
// counter beside that limit: a counter stored beside zero limits would make
// TenantService.Quotas report the zero limits from then on, and the
// inherited cap would never bind again. It returns nil when the record has
// quotas of its own or r has no inherited limits.
func inheritQuotas(r tenantRecordReader, info *TenantInfo) *inheritance {
	if info.Quotas != nil {
		return nil
	}
	src, ok := r.(inheritedQuotaSource)
	if !ok {
		return nil
	}
	handed := src.inheritedQuotas()
	if handed == nil {
		return nil
	}
	info.Quotas = handed
	return &inheritance{handed: handed, as: *handed}
}

// release takes the inherited quota back off info when the mutation left it
// as it was handed, so a write that recorded no usage (a status or name
// change, a release of usage the record never held) keeps the record
// inheriting. A quota the mutation replaced (UpdateQuotas) or moved a
// counter of stays.
func (in *inheritance) release(info *TenantInfo) {
	if in == nil {
		return
	}
	if info.Quotas == in.handed && *in.handed == in.as {
		info.Quotas = nil
	}
}

func replaceEntitlements(entitlements *quota.Entitlements) tenantRecordMutation {
	return func(info *TenantInfo) (func(error), error) {
		info.Entitlements = entitlements
		return nil, nil
	}
}

// incrementUsage is IncrementQuotaUsage's write: the limit is checked
// against the committed usage, so two concurrent increments can never both
// pass a limit only one of them fits under.
func incrementUsage(tenantID string, resource quota.Resource, delta int64) tenantRecordMutation {
	return func(info *TenantInfo) (func(error), error) {
		if info.Quotas == nil {
			info.Quotas = &quota.Quotas{}
		}
		current, err := info.Quotas.CurrentUsage(resource)
		if err != nil {
			return nil, &StoreError{Op: "increment-quota", Err: err}
		}
		limit, err := info.Quotas.Limit(resource)
		if err != nil {
			return nil, &StoreError{Op: "increment-quota", Err: err}
		}
		if limit > 0 && current+delta > limit {
			return nil, &QuotaExceededError{
				TenantID: tenantID,
				Resource: resource.String(),
				Current:  current,
				Delta:    delta,
				Limit:    limit,
			}
		}
		if err := info.Quotas.SetCurrentUsage(resource, current+delta); err != nil {
			return nil, &StoreError{Op: "increment-quota", Err: err}
		}
		return nil, nil
	}
}

// decrementUsage is DecrementQuotaUsage's write; usage floors at zero.
func decrementUsage(resource quota.Resource, delta int64) tenantRecordMutation {
	return func(info *TenantInfo) (func(error), error) {
		if info.Quotas == nil {
			info.Quotas = &quota.Quotas{}
		}
		current, err := info.Quotas.CurrentUsage(resource)
		if err != nil {
			return nil, &StoreError{Op: "decrement-quota", Err: err}
		}
		if err := info.Quotas.SetCurrentUsage(resource, max(current-delta, 0)); err != nil {
			return nil, &StoreError{Op: "decrement-quota", Err: err}
		}
		return nil, nil
	}
}

// setUsage is SetQuotaUsage's write.
func setUsage(resource quota.Resource, value int64) tenantRecordMutation {
	return func(info *TenantInfo) (func(error), error) {
		if info.Quotas == nil {
			info.Quotas = &quota.Quotas{}
		}
		if err := info.Quotas.SetCurrentUsage(resource, value); err != nil {
			return nil, &StoreError{Op: "set-quota-usage", Err: err}
		}
		return nil, nil
	}
}

// errUsageMoved ends a raiseUsage whose counter changed since it was read.
var errUsageMoved = errors.New("tenant: quota usage changed since it was read")

// raiseUsage sets the counter from the value it was read at to the counted
// one, and refuses with errUsageMoved when the committed counter is no longer
// that value: a create or a delete moved it, so the count may be stale.
func raiseUsage(resource quota.Resource, from, to int64) tenantRecordMutation {
	set := setUsage(resource, to)
	return func(info *TenantInfo) (func(error), error) {
		var current int64
		if info.Quotas != nil {
			var err error
			if current, err = info.Quotas.CurrentUsage(resource); err != nil {
				return nil, &StoreError{Op: "count-quota-usage", Err: err}
			}
		}
		if current != from {
			return nil, errUsageMoved
		}
		return set(info)
	}
}

// usageRecord is the part of a tenant service countUsage needs.
type usageRecord interface {
	GetQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource) (int64, error)
	swapRecord(ctx context.Context, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error)
}

// countUsage is CountQuotaUsage's write. The counter is read before the
// count, so an object deleted after it was counted has moved the counter by
// the time the count is written, and the count is taken again.
func countUsage(ctx context.Context, r usageRecord, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error {
	for attempt := 1; attempt <= maxTenantUpdateAttempts; attempt++ {
		recorded, err := r.GetQuotaUsage(ctx, tenantID, resource)
		if err != nil {
			return err
		}
		existing, err := count(ctx)
		if err != nil {
			return &StoreError{Op: "count-quota-usage", Err: err}
		}
		if existing <= recorded {
			return nil
		}
		_, err = r.swapRecord(ctx, tenantID, raiseUsage(resource, recorded, existing))
		if !errors.Is(err, errUsageMoved) {
			return err
		}
	}
	return &ConcurrentUpdateError{TenantID: tenantID, Attempts: maxTenantUpdateAttempts}
}
