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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// ErrBarrierNotEnabled is returned when a barrier operation is attempted
// but the seal subsystem is not configured.
var ErrBarrierNotEnabled = errors.New("tenant: barrier not enabled (seal subsystem disabled)")

// ErrBarrierIsolationUnavailable is returned when barrier isolation is
// requested for a tenant while the seal subsystem is disabled. The no-seal
// KV-backed tenant service has no barrier registry, so it cannot register or
// initialize a per-tenant barrier. Accepting the request would silently
// persist a barrier-isolated tenant whose barrier never exists, causing the
// store resolver to fail later when it tries to resolve the (absent) barrier.
// This fails closed instead: barrier isolation requires the seal subsystem.
var ErrBarrierIsolationUnavailable = errors.New("tenant: barrier isolation requires the seal subsystem (disabled)")

// kvTenantService implements TenantServicer using a kvstore.KVStore backend.
// It is used when the seal subsystem is not enabled and provides full tenant
// CRUD with no-op barrier operations (TenantBarrierInit, TenantBarrierUnseal
// return ErrBarrierNotEnabled). CreateTenant still requires a first admin;
// the REST and gRPC transports create only through tenant onboarding, which a
// node with the seal subsystem off lacks (no cluster CA), so on such a node
// they answer 501 to a create and serve read, delete and update only, an
// update to barrier isolation excepted (ErrBarrierIsolationUnavailable).
type kvTenantService struct {
	store kvstore.KVStore

	// teardownSeams carries DeleteTenant's optional dependencies. The no-seal
	// service needs them for the same reason the barrier-backed one does:
	// every tenant it serves is prefix-isolated, and a prefix tenant's data
	// is the case that stays READABLE after a delete (go-qrdb#413).
	teardownSeams

	// isolationChangeGuard carries UpdateTenant's data probe; see
	// isolation_change.go.
	isolationChangeGuard

	// statusAuditHook carries UpdateTenant's status-change auditor; see
	// status_audit.go.
	statusAuditHook

	// tenantUndoGate decides whether an undone create may release its id;
	// see SetTenantUndoGate.
	tenantUndoGate
	// planRecord holds the deployment's dimensions; see SetPlanRecord.
	planRecord
	// isolationFloorGate decides whether the cluster isolation floor may
	// change; see WithIsolationFloorGate.
	isolationFloorGate

	// undoNode is this node's identity in its undo cleanup acknowledgements;
	// see SetUndoCleanupRoster.
	undoNode string

	// undoAckHolds withholds this node's acknowledgement of an undone id
	// while a teardown of it is in flight here; see TenantService's.
	undoAckHolds undoAckHolds

	logger *slog.Logger
}

// Compile-time interface check.
var _ TenantServicer = (*kvTenantService)(nil)

// NewKVTenantService creates a TenantServicer backed by a kvstore.KVStore.
// Used when the seal subsystem is disabled. Barrier operations return
// ErrBarrierNotEnabled.
func NewKVTenantService(store kvstore.KVStore, logger *slog.Logger) (TenantServicer, error) {
	if store == nil {
		return nil, ErrNilStore
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &kvTenantService{store: store, logger: logger}, nil
}

// CreateTenant creates a new tenant and persists its metadata to the KV store.
// When isolationType is empty, IsolationPrefix is used (barrier isolation is
// opt-in). This service runs without a seal barrier, so every tenant is
// effectively prefix-isolated; barrier operations return ErrBarrierNotEnabled.
//
// An explicit IsolationBarrier request is rejected with
// ErrBarrierIsolationUnavailable: the no-seal service has no barrier registry
// and cannot honor barrier isolation. Failing closed here prevents persisting
// a barrier-isolated tenant whose barrier never exists.
func (s *kvTenantService) CreateTenant(ctx context.Context, id, name string, isolationType IsolationType, opts ...CreateTenantOption) (*TenantInfo, error) {
	// Only the first-admin binder and the held create apply here: the no-seal
	// service has no barrier, volume pool or isolation policy to honour.
	cfg := resolveCreateTenantOptions(opts)
	if id == "" {
		return nil, ErrEmptyTenantID
	}
	if name == "" {
		return nil, ErrEmptyTenantName
	}
	if err := requireFirstAdmin(ctx, id, cfg.firstAdmin, cfg.createSuspended); err != nil {
		return nil, err
	}
	if err := validateNewTenantID(ctx, s.store, id); err != nil {
		return nil, err
	}
	// The commit below must be atomic against the tombstone; see
	// TenantService.CreateTenant.
	fenced, err := fencedCreatorOf(s.store)
	if err != nil {
		return nil, err
	}
	// A deleted id is retired, not released. kvstore.KVStore reports an
	// absent key as (nil, nil) rather than an error, which checkTombstone
	// handles; see tombstone.go. A fast refusal only -- the fenced commit
	// decides.
	if err := checkTombstone(ctx, s.store.Get, id, s.undoActive()); err != nil {
		return nil, err
	}
	if isolationType == "" {
		isolationType = IsolationPrefix
	}
	if isolationType == IsolationBarrier || isolationType == IsolationRaft {
		// Both require a seal barrier registry (raft additionally needs a
		// dedicated DataRoot + per-database shard). The no-seal service cannot
		// honor either, so fail closed rather than persist an unusable tenant.
		return nil, ErrBarrierIsolationUnavailable
	}
	key := metadataPrefix + id
	existing, err := s.store.Get(ctx, key)
	if err != nil {
		return nil, &StoreError{Op: "check-exists", Err: err}
	}
	if existing != nil {
		return nil, ErrTenantAlreadyExists
	}

	now := time.Now().UTC()
	info := &TenantInfo{
		ID:            id,
		Name:          name,
		IsolationType: isolationType,
		CreatedAt:     now,
		Status:        initialStatus(cfg.firstAdmin),
		UpdatedAt:     now,
	}

	data, err := json.Marshal(info)
	if err != nil {
		return nil, &StoreError{Op: "marshal", Err: err}
	}

	if err := commitCreate(ctx, fenced, s.store.Get, id, data, s.undoRelease(s.store)); err != nil {
		return nil, err
	}

	s.logger.Info("tenant created",
		slog.String("tenant_id", id),
		slog.String("name", name),
		slog.String("isolation_type", string(isolationType)))

	if err := bindFirstAdmin(ctx, s.logger, cfg.firstAdmin, info, s.UndoCreateTenant, s.endCreate(createEndStatus(cfg.createSuspended))); err != nil {
		return nil, err
	}

	return info, nil
}

// UpdateTenant applies a partial update to an existing tenant. Non-empty
// patch fields replace the corresponding stored value. When
// patch.IsolationType differs, the caller is expected to have verified the
// tenant has no data before calling this method.
//
// Upgrading a tenant to IsolationBarrier is rejected with
// ErrBarrierIsolationUnavailable for the same reason CreateTenant rejects it:
// the no-seal service has no barrier registry to back the isolation.
func (s *kvTenantService) UpdateTenant(ctx context.Context, tenantID string, patch TenantPatch) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if patch.IsolationType == IsolationBarrier {
		return nil, ErrBarrierIsolationUnavailable
	}
	if err := validateDescriptive(patch); err != nil {
		return nil, err
	}
	if err := validateRegistrationMode(tenantID, patch.RegistrationMode); err != nil {
		return nil, err
	}

	swapper, _ := s.store.(tenantRecordSwapper)
	info, err := updateTenantRecord(ctx, s, swapper, tenantID, patch)
	if err != nil {
		return nil, err
	}
	s.markNotEnforced(info)

	s.logger.Info("tenant updated", slog.String("tenant_id", tenantID))

	return info, nil
}

// GetTenant retrieves tenant metadata by ID from the KV store.
func (s *kvTenantService) GetTenant(ctx context.Context, tenantID string) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	_, info, err := s.readTenantRecord(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	s.markNotEnforced(info)
	return info, nil
}

// readTenantRecord returns the stored bytes of tenantID's record and their
// decoding: the bytes are what UpdateTenant commits against. See
// tenantRecordUpdater.
func (s *kvTenantService) readTenantRecord(ctx context.Context, tenantID string) ([]byte, *TenantInfo, error) {
	data, err := s.store.Get(ctx, metadataPrefix+tenantID)
	if err != nil {
		return nil, nil, newStoreError("get", err)
	}
	if data == nil {
		return nil, nil, ErrTenantNotFound
	}
	var info TenantInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, nil, &StoreError{Op: "unmarshal", Err: err}
	}
	return data, &info, nil
}

// checkTenantUpdate runs UpdateTenant's isolation checks of patch against
// info. See tenantRecordUpdater.
func (s *kvTenantService) checkTenantUpdate(ctx context.Context, info *TenantInfo, patch TenantPatch) error {
	if err := s.checkIsolationChange(ctx, info, patch); err != nil {
		return err
	}
	return checkIsolationPolicyChangeFor(info, patch)
}

// swapRecord commits mutate against tenantID's record. See swapTenantRecord.
func (s *kvTenantService) swapRecord(ctx context.Context, tenantID string, mutate tenantRecordMutation) (*TenantInfo, error) {
	swapper, _ := s.store.(tenantRecordSwapper)
	info, err := swapTenantRecord(ctx, s, swapper, tenantID, mutate)
	if err != nil {
		return nil, err
	}
	s.markNotEnforced(info)
	return info, nil
}

// recordSwapper implements reservationRecords.
func (s *kvTenantService) recordSwapper() tenantRecordSwapper {
	swapper, _ := s.store.(tenantRecordSwapper)
	return swapper
}

// recordKeys implements reservationRecords.
func (s *kvTenantService) recordKeys(ctx context.Context) ([]string, error) {
	return s.store.List(ctx, metadataPrefix)
}

// ListTenants returns metadata for all tenants stored under the metadata prefix.
func (s *kvTenantService) ListTenants(ctx context.Context) ([]TenantInfo, error) {
	keys, err := s.store.List(ctx, metadataPrefix)
	if err != nil {
		return nil, &StoreError{Op: "list", Err: err}
	}

	tenants := make([]TenantInfo, 0, len(keys))
	for _, key := range keys {
		data, err := s.store.Get(ctx, key)
		if err != nil {
			return nil, &StoreError{Op: "get", Err: err}
		}
		if data == nil {
			// Entry disappeared between list and get — skip.
			continue
		}

		var info TenantInfo
		if err := json.Unmarshal(data, &info); err != nil {
			s.logger.Warn("skipping corrupt tenant metadata",
				slog.String("key", key),
				slog.String("error", err.Error()))
			continue
		}
		s.markNotEnforced(&info)
		tenants = append(tenants, info)
	}

	return tenants, nil
}

// DeleteTenant removes tenant metadata from the KV store.
func (s *kvTenantService) DeleteTenant(ctx context.Context, tenantID string) error {
	return s.deleteTenant(ctx, tenantID, newTombstone)
}

// deleteTenant is DeleteTenant with the fence's tombstone built by mint. See
// TenantService.deleteTenant.
func (s *kvTenantService) deleteTenant(ctx context.Context, tenantID string, mint tombstoneMinter) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	// A reserved id is not deletable, before any read and before any commit.
	// The no-seal service needs this exactly as much as the barrier-backed
	// one: it has no barrier and no reclaimer to refuse on its behalf, so
	// without this guard "system" was the easiest tenant in the deployment to
	// destroy. See validateDeletableTenantID.
	if err := validateDeletableTenantID(tenantID); err != nil {
		return err
	}
	// The acknowledgement fence every destructive teardown holds; see
	// holdTeardown.
	defer holdTeardown(ctx, &s.undoAckHolds, s, s.logger, tenantID)()

	key := metadataPrefix + tenantID
	data, err := s.store.Get(ctx, key)
	if err != nil {
		return &StoreError{Op: "get", Err: err}
	}
	if data == nil {
		// A teardown interrupted on the far side of the fence: the metadata
		// is gone but the id is tombstoned, so resume rather than reporting
		// not-found. Mirrors TenantService.DeleteTenant.
		if _, tombstoned, tErr := s.deletedAt(ctx, tenantID); tErr == nil && tombstoned {
			return s.finishTeardown(ctx, tenantID)
		}
		return ErrTenantNotFound
	}
	var info TenantInfo
	if uerr := json.Unmarshal(data, &info); uerr != nil {
		// A record that will not decode still names a tenant that must be
		// retired; the tombstone carries the id and nothing else.
		info = TenantInfo{ID: tenantID}
	}

	// 1. Bottom-up refusal, 2. tombstone, 3. metadata delete, 4. reclaim.
	// There is no barrier step here: this service exists precisely
	// because the seal subsystem is off. The ordering and the reasoning behind
	// it -- fence first, destroy afterwards -- are documented on
	// TenantService.DeleteTenant, and they hold here for the reason the
	// teardown seams are shared at all: a node must behave identically whether
	// or not the seal subsystem is enabled.
	tomb := mint(&info, time.Now().UTC())
	if s.databases != nil {
		names, lErr := s.databases.TenantDatabases(ctx, tenantID)
		if lErr != nil && !undoWithoutHome(s.logger, &info, tomb, lErr) {
			return &DatabaseListError{TenantID: tenantID, Err: lErr}
		}
		if len(names) > 0 {
			return &TenantHasDatabasesError{TenantID: tenantID, Databases: names}
		}
	}

	// 2 and 3. The fence. Neither write destroys anything, so a failure in
	//          either leaves the tenant intact.
	ts, err := s.stampDeletion(ctx, tenantID, tomb)
	if err != nil {
		return err
	}
	if err := putTombstone(ctx, s.store, tenantID, ts); err != nil {
		return err
	}
	if err := s.store.Delete(ctx, key); err != nil {
		return &StoreError{Op: "delete", Err: err}
	}

	s.logger.Info("tenant retired", slog.String("tenant_id", tenantID))

	// 4.
	return s.finishTeardown(ctx, tenantID)
}

// finishTeardown runs the step past the fence: reclaim the keyspace, which
// also removes the tenant's DEK keyring record. It is what a re-issued delete
// resumes, and it is idempotent so resuming completes rather than wedges.
//
// See TenantService.finishTeardown, whose barrier step is the only thing this
// one lacks.
func (s *kvTenantService) finishTeardown(ctx context.Context, tenantID string) error {
	if destroy, err := guardTeardown(ctx, s.store, s.logger, tenantID); !destroy {
		return err
	}
	// See TenantService.finishTeardown step 3a.
	if err := s.revokeCredentials(ctx, tenantID); err != nil {
		return err
	}
	if err := s.reclaim(ctx, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: err}
	}
	// See TenantService.finishTeardown step 5a.
	if err := s.releaseIdentities(ctx, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: err}
	}
	// See TenantService.finishTeardown steps 6 and 7.
	if err := markTornDown(ctx, s.store, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: err}
	}
	if err := s.auditDeleted(ctx, s.store, tenantID); err != nil {
		return &TeardownError{TenantID: tenantID, Err: err}
	}
	s.logger.Info("tenant deleted", slog.String("tenant_id", tenantID))
	return nil
}

// reclaim runs the configured KeyspaceReclaimer over the tenant. See
// TenantService.reclaim.
func (s *kvTenantService) reclaim(ctx context.Context, tenantID string) error {
	if s.reclaimer == nil {
		return nil
	}
	if err := s.reclaimer.ReclaimTenantKeyspace(ctx, tenantID); err != nil {
		return &KeyspaceReclaimError{TenantID: tenantID, Err: err}
	}
	return nil
}

// UpdateQuotas updates the resource quotas for an existing tenant.
func (s *kvTenantService) UpdateQuotas(ctx context.Context, tenantID string, quotas *quota.Quotas) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if quotas == nil {
		return nil, ErrNilQuotas
	}
	if err := s.admitQuotaLayers(quotas); err != nil {
		return nil, err
	}

	info, err := s.swapRecord(ctx, tenantID, replaceQuotas(quotas))
	if err != nil {
		return nil, err
	}

	s.logger.Info("tenant quotas updated", slog.String("tenant_id", tenantID))

	return info, nil
}

// UpdateEntitlements updates the feature entitlements for an existing tenant.
func (s *kvTenantService) UpdateEntitlements(ctx context.Context, tenantID string, entitlements *quota.Entitlements) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if entitlements == nil {
		return nil, ErrNilEntitlements
	}
	if err := s.admitEntitlementLayers(entitlements); err != nil {
		return nil, err
	}

	info, err := s.swapRecord(ctx, tenantID, replaceEntitlements(entitlements))
	if err != nil {
		return nil, err
	}

	s.logger.Info("tenant entitlements updated", slog.String("tenant_id", tenantID))

	return info, nil
}

// Quotas returns the limits the tenant is held to (ResolveQuotas). Implements
// quota.QuotaProvider, without which the node enforces no database quota.
func (s *kvTenantService) Quotas(ctx context.Context, tenantID string) (*quota.Quotas, error) {
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return s.ResolveQuotas(info), nil
}

// ResolveQuotas implements deploymentQuotas. A node without a seal reads no
// tenant.default_quotas: a limit the tenant's record leaves out is unlimited
// there, and system_barrier_quota, which has no barrier to use, is 0.
func (s *kvTenantService) ResolveQuotas(info *TenantInfo) *quota.Quotas {
	return quota.ResolveQuotas(ownQuotas(info), &quota.Quotas{
		MaxDatabases:          new(int64(-1)),
		MaxRaftGroups:         new(int64(-1)),
		MaxReplicasPerGroup:   new(int64(-1)),
		MaxTotalReplicas:      new(int64(-1)),
		MaxCollections:        new(int64(-1)),
		MaxKeys:               new(int64(-1)),
		MaxStorageBytes:       new(int64(-1)),
		MaxDatabaseSizeBytes:  new(int64(-1)),
		MaxUsers:              new(int64(-1)),
		MaxRoles:              new(int64(-1)),
		MaxCertificates:       new(int64(-1)),
		MaxBackups:            new(int64(-1)),
		MaxVectorDims:         new(int64(-1)),
		MaxTSMetrics:          new(int64(-1)),
		MaxDedicatedWALGroups: new(int64(-1)),
		MaxSQLiteDatabases:    new(int64(-1)),
		SystemBarrierQuota:    new(int64(0)),
	})
}

// CheckIsolation returns nil if the tenant is entitled to the given isolation
// mode, or a *quota.EntitlementError otherwise. The system tenant is implicitly
// entitled to every mode. The no-seal KV service configures no operator
// defaults, so nil entitlements fall back to the conservative built-in
// defaults (prefix-only). Implements quota.EntitlementChecker.
func (s *kvTenantService) CheckIsolation(ctx context.Context, tenantID, mode string) error {
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	ents, err := s.effectiveEntitlements(ctx, tenantID)
	if err != nil {
		return err
	}
	if ents.AllowsIsolation(mode) {
		return nil
	}
	return &quota.EntitlementError{TenantID: tenantID, Mode: mode}
}

// CheckFeature returns nil if the tenant is entitled to the named feature, or a
// *quota.EntitlementError otherwise. The system tenant is implicitly entitled
// to every feature. Implements quota.EntitlementChecker.
func (s *kvTenantService) CheckFeature(ctx context.Context, tenantID, feature string) error {
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	ents, err := s.effectiveEntitlements(ctx, tenantID)
	if err != nil {
		return err
	}
	if ents.AllowsFeature(feature) {
		return nil
	}
	return &quota.EntitlementError{TenantID: tenantID, Feature: feature}
}

// CheckBarrierMode returns nil if the tenant may use the given barrier sealing
// strategy. The shared system-barrier option (seal.StrategySystemBarrier) is
// gated by the tenant's SystemBarrierQuota (0 ⇒ unavailable); every other
// (dedicated) mode is gated by AllowedBarrierModes. The system tenant is exempt.
func (s *kvTenantService) CheckBarrierMode(ctx context.Context, tenantID string, mode seal.StrategyID) error {
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	if mode == seal.StrategySystemBarrier {
		info, err := s.GetTenant(ctx, tenantID)
		if err != nil {
			return err
		}
		if s.ResolveQuotas(info).AllowsSystemBarrier() {
			return nil
		}
		return &quota.EntitlementError{TenantID: tenantID, Feature: "barrier_mode:" + string(mode)}
	}
	ents, err := s.effectiveEntitlements(ctx, tenantID)
	if err != nil {
		return err
	}
	if ents.AllowsBarrierMode(string(mode)) {
		return nil
	}
	return &quota.EntitlementError{TenantID: tenantID, Feature: "barrier_mode:" + string(mode)}
}

// effectiveEntitlements returns the tenant's own entitlements when set,
// otherwise the conservative built-in defaults (prefix-only).
func (s *kvTenantService) effectiveEntitlements(ctx context.Context, tenantID string) (*quota.Entitlements, error) {
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if info.Entitlements != nil {
		return info.Entitlements, nil
	}
	return quota.DefaultEntitlements(), nil
}

// IncrementQuotaUsage increments the current-usage counter for the given
// resource by delta and persists the change. Returns QuotaExceededError
// when the resulting usage would exceed the configured limit.
func (s *kvTenantService) IncrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if delta <= 0 {
		return nil, &StoreError{Op: "increment-quota", Err: errors.New("delta must be positive")}
	}
	info, err := s.swapRecord(ctx, tenantID, incrementUsage(s.ResolveQuotas, tenantID, resource, delta))
	if err != nil {
		return nil, err
	}
	s.logger.Debug("quota usage incremented",
		slog.String("tenant_id", tenantID),
		slog.String("resource", resource.String()),
		slog.Int64("delta", delta))
	return info, nil
}

// DecrementQuotaUsage decrements the current-usage counter for the given
// resource by delta. The counter is clamped to zero.
func (s *kvTenantService) DecrementQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, delta int64) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if delta <= 0 {
		return nil, &StoreError{Op: "decrement-quota", Err: errors.New("delta must be positive")}
	}
	info, err := s.swapRecord(ctx, tenantID, decrementUsage(resource, delta))
	if err != nil {
		return nil, err
	}
	s.logger.Debug("quota usage decremented",
		slog.String("tenant_id", tenantID),
		slog.String("resource", resource.String()),
		slog.Int64("delta", delta))
	return info, nil
}

// SetQuotaUsage overwrites the current-usage counter for the given resource to
// the supplied absolute value and persists the change without enforcing the
// configured limit. It is used by the storage-quota reconciler to correct drift
// from the in-memory accumulator. Negative values are clamped to zero.
func (s *kvTenantService) SetQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, value int64) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if value < 0 {
		value = 0
	}
	info, err := s.swapRecord(ctx, tenantID, setUsage(resource, value))
	if err != nil {
		return nil, err
	}
	s.logger.Debug("quota usage set",
		slog.String("tenant_id", tenantID),
		slog.String("resource", resource.String()),
		slog.Int64("value", value))
	return info, nil
}

// CountQuotaUsage raises the current-usage counter for the given resource to
// the number of objects count finds, when the counter is below it. It never
// lowers the counter, which may hold the reservation of a create in flight,
// and it does not enforce the limit. A metered create calls it before its
// reservation, so an object that predates the metering is counted.
func (s *kvTenantService) CountQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource, count func(context.Context) (int64, error)) error {
	return countUsage(ctx, s, tenantID, resource, count)
}

// GetQuotaUsage returns the current-usage value for the given resource and
// tenant without modifying any state.
func (s *kvTenantService) GetQuotaUsage(ctx context.Context, tenantID string, resource quota.Resource) (int64, error) {
	if tenantID == "" {
		return 0, ErrEmptyTenantID
	}
	info, err := s.GetTenant(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	if info.Quotas == nil {
		return 0, nil
	}
	usage, qErr := info.Quotas.CurrentUsage(resource)
	if qErr != nil {
		return 0, &StoreError{Op: "get-quota-usage", Err: qErr}
	}
	return usage, nil
}

// TenantBarrierInit returns ErrBarrierNotEnabled. The seal subsystem is not
// configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierInit(_ context.Context, _ string, _ []byte, _, _ int) (*TenantBarrierInitResult, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierInitWithStrategy returns ErrBarrierNotEnabled. The seal
// subsystem is not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierInitWithStrategy(_ context.Context, _ string, _ []byte, _, _ int, _ seal.StrategyID, _ *TenantBarrierShamirRoster, _ ...TenantBarrierInitOption) (*TenantBarrierInitResult, error) {
	return nil, ErrBarrierNotEnabled
}

func (s *kvTenantService) TenantBarrierInitBegin(_ context.Context, _ *TenantBarrierInitBeginRequest) (*TenantBarrierInitBeginResult, error) {
	return nil, ErrBarrierNotEnabled
}

func (s *kvTenantService) TenantBarrierInitComplete(_ context.Context, _ *TenantBarrierInitCompleteRequest) (*TenantBarrierInitResult, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierUnseal returns ErrBarrierNotEnabled. The seal subsystem is not
// configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierUnseal(_ context.Context, _ string, _ []byte) error {
	return ErrBarrierNotEnabled
}

// TenantBarrierSeal returns ErrBarrierNotEnabled. The seal subsystem is not
// configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierSeal(_ context.Context, _ string) error {
	return ErrBarrierNotEnabled
}

// TenantBarrierStatus returns ErrBarrierNotEnabled. The seal subsystem is not
// configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierStatus(_ context.Context, _ string) (*TenantBarrierStatus, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierOfficerRegister returns ErrBarrierNotEnabled. The seal
// subsystem is not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierOfficerRegister(_ context.Context, _ string, _ *ceremony.RegisterOfficerRequest) (*ceremony.RegisterOfficerResult, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierOfficerList returns ErrBarrierNotEnabled. The seal subsystem
// is not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierOfficerList(_ context.Context, _ string) ([]*ceremony.OfficerStatus, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierShareClaimBegin returns ErrBarrierNotEnabled. The seal
// subsystem is not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierShareClaimBegin(_ context.Context, _, _, _ string) (*ceremony.ChallengeResponse, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierShareClaimComplete returns ErrBarrierNotEnabled. The seal
// subsystem is not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierShareClaimComplete(_ context.Context, _, _, _ string, _ []byte, _ string) (*ceremony.ShareClaimResult, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierQuorumBegin returns ErrBarrierNotEnabled. The seal subsystem is
// not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierQuorumBegin(_ context.Context, _ string, _ seal.QuorumOp, _, _ string) (*ceremony.QuorumChallenge, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierQuorumSubmit returns ErrBarrierNotEnabled. The seal subsystem
// is not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierQuorumSubmit(_ context.Context, _ string, _ *seal.HolderSubmission) (*seal.QuorumOutcome, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierRekeyStart returns ErrBarrierNotEnabled. The seal subsystem is
// not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierRekeyStart(_ context.Context, _ string, _ int, _ seal.FactorPolicy) (*seal.QuorumRoundInfo, error) {
	return nil, ErrBarrierNotEnabled
}

// TenantBarrierOfficerRevoke returns ErrBarrierNotEnabled. The seal subsystem
// is not configured when this service implementation is in use.
func (s *kvTenantService) TenantBarrierOfficerRevoke(_ context.Context, _, _ string, _ int) (*seal.QuorumRoundInfo, error) {
	return nil, ErrBarrierNotEnabled
}
