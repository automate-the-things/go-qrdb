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
	"fmt"
)

// TenantRecord returns the stored bytes of tenantID's catalog record, or nil
// when the catalog holds none. A standalone backup's tenant unit carries
// these bytes so a restore makes the tenant a tenant of the target node
// again (#1777).
func (s *TenantService) TenantRecord(ctx context.Context, tenantID string) ([]byte, error) {
	return tenantRecordBytes(ctx, s, tenantID)
}

// RestoreTenantRecord writes record back as tenantID's catalog record. A
// catalog that already holds a record for tenantID keeps it (a boot
// restore's system unit brought it back), and the call returns nil: a caller
// that must know whose record the catalog holds reads it back with
// TenantRecord. An id with a tombstone is refused with *TenantDeletedError.
//
// record comes from a backup, so it is held to what CreateTenant would have
// written: it names tenantID, an id a tenant may have, and an isolation
// type, isolation policy and status this node knows.
func (s *TenantService) RestoreTenantRecord(ctx context.Context, tenantID string, record []byte) error {
	if _, err := checkRestoredRecord(ctx, tenantID, record); err != nil {
		return err
	}
	return restoreTenantRecord(ctx, s, s.store, s.store.Get, tenantID, record)
}

// RemoveTenantRecord removes tenantID's catalog record while it is still
// record. A standalone restore that wrote the record for a tenant it
// created, and then failed, takes the record back so the failed restore
// leaves no tenant in the catalog (#1777). A catalog without the record is
// not an error. A catalog that holds a different one keeps it, and the call
// is refused with ErrConcurrentUpdate: that record is another writer's.
func (s *TenantService) RemoveTenantRecord(ctx context.Context, tenantID string, record []byte) error {
	return removeTenantRecord(ctx, s, s.store, tenantID, record)
}

// TenantRecord: see TenantService.TenantRecord.
func (s *kvTenantService) TenantRecord(ctx context.Context, tenantID string) ([]byte, error) {
	return tenantRecordBytes(ctx, s, tenantID)
}

// RestoreTenantRecord: see TenantService.RestoreTenantRecord. A tenant whose
// records live behind its own barrier is refused with
// ErrBarrierIsolationUnavailable: the no-seal service has no barrier to
// serve it from.
func (s *kvTenantService) RestoreTenantRecord(ctx context.Context, tenantID string, record []byte) error {
	info, err := checkRestoredRecord(ctx, tenantID, record)
	if err != nil {
		return err
	}
	if IAMBehindTenantBarrier(info.IsolationType) {
		return ErrBarrierIsolationUnavailable
	}
	return restoreTenantRecord(ctx, s, s.store, s.store.Get, tenantID, record)
}

// RemoveTenantRecord: see TenantService.RemoveTenantRecord.
func (s *kvTenantService) RemoveTenantRecord(ctx context.Context, tenantID string, record []byte) error {
	return removeTenantRecord(ctx, s, s.store, tenantID, record)
}

func tenantRecordBytes(ctx context.Context, r tenantRecordReader, tenantID string) ([]byte, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	data, _, err := r.readTenantRecord(ctx, tenantID)
	if errors.Is(err, ErrTenantNotFound) {
		return nil, nil
	}
	return data, err
}

// checkRestoredRecord decodes record and refuses one this node could not
// have written for tenantID. An unknown isolation type matters most: the
// store resolver would route its tenant's identity records to the shared
// store.
func checkRestoredRecord(ctx context.Context, tenantID string, record []byte) (*TenantInfo, error) {
	if tenantID == "" {
		return nil, ErrEmptyTenantID
	}
	if err := validateReservedTenantID(ctx, tenantID); err != nil {
		return nil, err
	}
	var info TenantInfo
	if err := json.Unmarshal(record, &info); err != nil {
		return nil, &StoreError{Op: "unmarshal", Err: err}
	}
	if info.ID != tenantID {
		return nil, &StoreError{Op: "restore", Err: fmt.Errorf("record names tenant %q, not %q", info.ID, tenantID)}
	}
	if info.IsolationType != IsolationPrefix && !IAMBehindTenantBarrier(info.IsolationType) {
		return nil, &StoreError{Op: "restore", Err: fmt.Errorf("record of tenant %q has unknown isolation type %q", tenantID, info.IsolationType)}
	}
	if info.IsolationPolicy != "" && !info.IsolationPolicy.Valid() {
		return nil, &InvalidIsolationPolicyError{Value: string(info.IsolationPolicy)}
	}
	if !info.Status.Valid() {
		return nil, &InvalidStatusError{Value: info.Status, Allowed: knownStatuses()}
	}
	return &info, nil
}

func restoreTenantRecord(ctx context.Context, r tenantRecordReader, store any, read tombstoneReader, tenantID string, record []byte) error {
	fenced, err := fencedCreatorOf(store)
	if err != nil {
		return err
	}
	err = commitCreate(ctx, fenced, read, tenantID, record, nil)
	if !errors.Is(err, ErrTenantAlreadyExists) {
		return err
	}
	// The catalog keeps the record it holds, so that one must be there and
	// readable: a write that removed it, or its tombstone, since the commit
	// would otherwise leave no tenant and report a restored one.
	if _, _, err := r.readTenantRecord(ctx, tenantID); err != nil {
		return fmt.Errorf("tenant: restore of %q: read the record the catalog holds: %w", tenantID, err)
	}
	return nil
}

// tenantRecordDeleter is the replicated compare-and-delete a restored tenant
// record is taken back through.
type tenantRecordDeleter interface {
	CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error)
}

func removeTenantRecord(ctx context.Context, r tenantRecordReader, store any, tenantID string, record []byte) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	deleter, ok := store.(tenantRecordDeleter)
	if !ok {
		return ErrTenantUpdateNotAtomic
	}
	deleted, err := deleter.CompareAndDelete(ctx, metadataPrefix+tenantID, record)
	if err != nil {
		return &StoreError{Op: "delete", Err: err}
	}
	if deleted {
		return nil
	}
	_, _, err = r.readTenantRecord(ctx, tenantID)
	if errors.Is(err, ErrTenantNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return &ConcurrentUpdateError{TenantID: tenantID, Attempts: 1}
}
