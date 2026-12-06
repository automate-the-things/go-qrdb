package tenant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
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
// restore's system unit brought it back); a retired id stays retired.
func (s *TenantService) RestoreTenantRecord(ctx context.Context, tenantID string, record []byte) error {
	return restoreTenantRecord(ctx, s.store, s.store.Get, tenantID, record)
}

// TenantRecord: see TenantService.TenantRecord.
func (s *kvTenantService) TenantRecord(ctx context.Context, tenantID string) ([]byte, error) {
	return tenantRecordBytes(ctx, s, tenantID)
}

// RestoreTenantRecord: see TenantService.RestoreTenantRecord.
func (s *kvTenantService) RestoreTenantRecord(ctx context.Context, tenantID string, record []byte) error {
	return restoreTenantRecord(ctx, s.store, s.store.Get, tenantID, record)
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

func restoreTenantRecord(ctx context.Context, store any, read tombstoneReader, tenantID string, record []byte) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	var info TenantInfo
	if err := json.Unmarshal(record, &info); err != nil {
		return &StoreError{Op: "unmarshal", Err: err}
	}
	if info.ID != tenantID {
		return &StoreError{Op: "restore", Err: fmt.Errorf("record names tenant %q, not %q", info.ID, tenantID)}
	}
	fenced, err := fencedCreatorOf(store)
	if err != nil {
		return err
	}
	err = commitCreate(ctx, fenced, read, tenantID, record, nil)
	if errors.Is(err, ErrTenantAlreadyExists) {
		return nil
	}
	return err
}

// RemoveTenantRecord removes tenantID's catalog record. A standalone restore
// that wrote the record for a tenant it created, and then failed, takes the
// record back so the failed restore leaves no tenant in the catalog (#1777).
// A catalog without the record is not an error.
func (s *TenantService) RemoveTenantRecord(ctx context.Context, tenantID string) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	if err := s.store.Delete(ctx, metadataPrefix+tenantID); err != nil && !errors.Is(err, seal.ErrSecretNotFound) {
		return &StoreError{Op: "delete", Err: err}
	}
	return nil
}

// RemoveTenantRecord: see TenantService.RemoveTenantRecord.
func (s *kvTenantService) RemoveTenantRecord(ctx context.Context, tenantID string) error {
	if tenantID == "" {
		return ErrEmptyTenantID
	}
	if err := s.store.Delete(ctx, metadataPrefix+tenantID); err != nil {
		return &StoreError{Op: "delete", Err: err}
	}
	return nil
}
