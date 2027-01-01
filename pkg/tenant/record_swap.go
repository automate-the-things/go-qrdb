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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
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

// storedTenant is a tenant record as it is stored: the tenant, and what only
// this package's usage accounting reads of it.
type storedTenant struct {
	*TenantInfo

	RolesWithoutOwner bool `json:"roles_without_owner,omitempty"`
}

func encodeTenantRecord(info *TenantInfo) ([]byte, error) {
	return json.Marshal(storedTenant{TenantInfo: info, RolesWithoutOwner: info.rolesWithoutOwner})
}

func decodeTenantRecord(data []byte) (*TenantInfo, error) {
	stored := storedTenant{TenantInfo: &TenantInfo{}}
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, err
	}
	stored.rolesWithoutOwner = stored.RolesWithoutOwner
	return stored.TenantInfo, nil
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
//
// A ctx that ends before an attempt is reported as *kvstore.NotAppliedError:
// every attempt before it lost its swap.
func swapTenantRecord(ctx context.Context, r tenantRecordReader, swapper tenantRecordSwapper, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error) {
	if swapper == nil {
		return nil, ErrTenantUpdateNotAtomic
	}
	key := metadataPrefix + tenantID
	for attempt := 1; attempt <= maxTenantUpdateAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, &kvstore.NotAppliedError{Err: err}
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

		next, err := encodeTenantRecord(info)
		if err != nil {
			serr := &StoreError{Op: "marshal", Err: err}
			settle(serr)
			return nil, serr
		}
		swapped, err := swapper.CompareAndSwap(ctx, key, read, next)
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

// errUsageMoved ends a recordCount whose counter changed since it was read.
var errUsageMoved = errors.New("tenant: quota usage changed since it was read")

// recordedUsage returns the usage counter info holds for resource.
func recordedUsage(info *TenantInfo, resource quota.Resource) (int64, error) {
	if info.Quotas == nil {
		return 0, nil
	}
	usage, err := info.Quotas.CurrentUsage(resource)
	if err != nil {
		return 0, &StoreError{Op: "count-quota-usage", Err: err}
	}
	return usage, nil
}

// mayCountOwner reports whether info's usage of resource may still hold a slot
// for the built-in Owner: nothing notes yet that it does not.
func mayCountOwner(info *TenantInfo, resource quota.Resource) bool {
	return resource == quota.ResourceRoles && !info.rolesWithoutOwner
}

// recordCount moves the counter from the value it was read at to the one the
// count calls for, and refuses with errUsageMoved when the committed counter
// is no longer that value: a create or a delete moved it, so the count may be
// stale. countsOwner is mayCountOwner of the record as read, which the first
// count to commit ends.
func recordCount(resource quota.Resource, from, to int64, countsOwner bool) tenantRecordMutation {
	return func(info *TenantInfo) (func(error), error) {
		current, err := recordedUsage(info, resource)
		if err != nil {
			return nil, err
		}
		if current != from || mayCountOwner(info, resource) != countsOwner {
			return nil, errUsageMoved
		}
		if countsOwner {
			info.rolesWithoutOwner = true
		}
		if to == from {
			return nil, nil
		}
		return setUsage(resource, to)(info)
	}
}

// usageRecord is the part of a tenant service countUsage needs.
type usageRecord interface {
	tenantRecordReader
	swapRecord(ctx context.Context, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error)
}

// countUsage is CountQuotaUsage's write. The counter is read before the
// count, so an object deleted after it was counted has moved the counter by
// the time the count is written, and the count is taken again.
//
// Role counts once included the built-in Owner. The first count of a record
// that may come from then lowers a counter above what exists by that one slot,
// in the write that notes it on the record: any further units above the count
// are the reservations of creates in flight, and stay.
func countUsage(ctx context.Context, r usageRecord, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	for attempt := 1; attempt <= maxTenantUpdateAttempts; attempt++ {
		_, info, err := r.readTenantRecord(ctx, tenantID)
		if err != nil {
			return err
		}
		recorded, err := recordedUsage(info, resource)
		if err != nil {
			return err
		}
		existing, err := count(ctx)
		if err != nil {
			return &StoreError{Op: "count-quota-usage", Err: err}
		}
		usage, countsOwner := max(recorded, existing), mayCountOwner(info, resource)
		if countsOwner && recorded > existing {
			usage = recorded - 1
		}
		if usage == recorded && !countsOwner {
			return nil
		}
		_, err = r.swapRecord(ctx, tenantID, recordCount(resource, recorded, usage, countsOwner))
		if !errors.Is(err, errUsageMoved) {
			return err
		}
	}
	return &ConcurrentUpdateError{TenantID: tenantID, Attempts: maxTenantUpdateAttempts}
}
