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

package servicetest

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// KVService is an in-memory service.KVServicer for transport tests. A test
// seeds and reads Store directly, and sets one of the error fields to make the
// matching operations fail. Set the fields before the service is in use; hold
// Mu around Store once requests may run at the same time.
type KVService struct {
	Mu    sync.RWMutex
	Store map[string][]byte

	PutErr    error // Put, PutIfAbsent, PutWithMode, PutEntity
	GetErr    error // Get and the reads made through it
	DeleteErr error // Delete, DeleteWithMode, DeleteEntity
	ListErr   error // List and the listings made through it
	ScanErr   error // Scan, ScanStale, ScanWithConsistency

	// OnGetWithConsistency, when set, sees the options of each
	// GetWithConsistency before it is served.
	OnGetWithConsistency func(consistency.ReadOptions)

	// ordered makes List sort its keys and a put store a copy of the value.
	ordered bool
}

// Compile-time check that the fake satisfies the seam.
var _ service.KVServicer = (*KVService)(nil)

// NewKVService returns an empty KVService. List returns the keys in no
// particular order and Store holds the very slices that were put.
func NewKVService() *KVService {
	return &KVService{Store: make(map[string][]byte)}
}

// NewOrderedKVService returns an empty KVService whose List is sorted and whose
// Store holds copies of the values that were put.
func NewOrderedKVService() *KVService {
	return &KVService{Store: make(map[string][]byte), ordered: true}
}

// Put implements service.KVServicer.
func (m *KVService) Put(_ context.Context, key string, value []byte) error {
	if m.PutErr != nil {
		return m.PutErr
	}
	m.Mu.Lock()
	defer m.Mu.Unlock()
	m.Store[key] = m.held(value)
	return nil
}

// PutIfAbsent implements service.KVServicer.
func (m *KVService) PutIfAbsent(_ context.Context, key string, value []byte) (bool, error) {
	if m.PutErr != nil {
		return false, m.PutErr
	}
	m.Mu.Lock()
	defer m.Mu.Unlock()
	if _, exists := m.Store[key]; exists {
		return false, nil
	}
	m.Store[key] = m.held(value)
	return true, nil
}

// CompareAndDelete implements service.KVServicer.
func (m *KVService) CompareAndDelete(_ context.Context, key string, expected []byte) (bool, error) {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	current, ok := m.Store[key]
	if !ok {
		return false, nil
	}
	if !bytes.Equal(current, expected) {
		return false, nil
	}
	delete(m.Store, key)
	return true, nil
}

// CompareAndSwap implements service.KVServicer.
func (m *KVService) CompareAndSwap(_ context.Context, key string, expected, next []byte) (bool, error) {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	current, ok := m.Store[key]
	if !ok || !bytes.Equal(current, expected) {
		return false, nil
	}
	m.Store[key] = next
	return true, nil
}

// Get implements service.KVServicer.
func (m *KVService) Get(_ context.Context, key string) ([]byte, error) {
	if m.GetErr != nil {
		return nil, m.GetErr
	}
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	v, ok := m.Store[key]
	if !ok {
		return nil, &service.KeyNotFoundError{Key: key}
	}
	return v, nil
}

// Delete implements service.KVServicer.
func (m *KVService) Delete(_ context.Context, key string) error {
	if m.DeleteErr != nil {
		return m.DeleteErr
	}
	m.Mu.Lock()
	defer m.Mu.Unlock()
	delete(m.Store, key)
	return nil
}

// List implements service.KVServicer.
func (m *KVService) List(_ context.Context, prefix string) ([]string, error) {
	if m.ListErr != nil {
		return nil, m.ListErr
	}
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	var keys []string
	for k := range m.Store {
		if prefix == "" || strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	if m.ordered {
		slices.Sort(keys)
	}
	return keys, nil
}

// ListAll implements service.KVServicer.
func (m *KVService) ListAll(ctx context.Context, prefix string) ([]string, error) {
	return m.List(ctx, prefix)
}

// Scan implements service.KVServicer.
func (m *KVService) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	if m.ScanErr != nil {
		return nil, m.ScanErr
	}
	m.Mu.RLock()
	defer m.Mu.RUnlock()
	result := make(map[string][]byte)
	for k, v := range m.Store {
		if prefix == "" || strings.HasPrefix(k, prefix) {
			result[k] = v
		}
	}
	return result, nil
}

// PutEntity implements service.KVServicer.
func (m *KVService) PutEntity(ctx context.Context, req *service.PutEntityRequest) (*service.PutEntityResponse, error) {
	key := string(req.EntityType) + "/" + req.ID
	if err := m.Put(ctx, key, req.Data); err != nil {
		return nil, err
	}
	return &service.PutEntityResponse{Version: 1, Revision: 1}, nil
}

// GetEntity implements service.KVServicer.
func (m *KVService) GetEntity(ctx context.Context, req *service.GetEntityRequest) (*service.GetEntityResponse, error) {
	key := string(req.EntityType) + "/" + req.ID
	data, err := m.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return &service.GetEntityResponse{Data: data, Version: 1, Revision: 1}, nil
}

// DeleteEntity implements service.KVServicer.
func (m *KVService) DeleteEntity(ctx context.Context, req *service.DeleteEntityRequest) (*service.DeleteEntityResponse, error) {
	key := string(req.EntityType) + "/" + req.ID
	if err := m.Delete(ctx, key); err != nil {
		return nil, err
	}
	return &service.DeleteEntityResponse{Deleted: true, Revision: 1}, nil
}

// ListEntities implements service.KVServicer.
func (m *KVService) ListEntities(ctx context.Context, req *service.ListEntitiesRequest) (*service.ListEntitiesResponse, error) {
	prefix := string(req.EntityType) + "/"
	keys, err := m.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	stripped := make([]string, 0, len(keys))
	for _, k := range keys {
		stripped = append(stripped, strings.TrimPrefix(k, prefix))
	}
	return &service.ListEntitiesResponse{Keys: stripped, TotalCount: int64(len(stripped))}, nil
}

// GetStale implements service.KVServicer.
func (m *KVService) GetStale(ctx context.Context, key string) ([]byte, error) {
	return m.Get(ctx, key)
}

// ListStale implements service.KVServicer.
func (m *KVService) ListStale(ctx context.Context, prefix string) ([]string, error) {
	return m.List(ctx, prefix)
}

// ScanStale implements service.KVServicer.
func (m *KVService) ScanStale(ctx context.Context, prefix string) (map[string][]byte, error) {
	return m.Scan(ctx, prefix)
}

// PutWithMode implements service.KVServicer.
func (m *KVService) PutWithMode(ctx context.Context, key string, value []byte, _ writemode.Mode) error {
	return m.Put(ctx, key, value)
}

// DeleteWithMode implements service.KVServicer.
func (m *KVService) DeleteWithMode(ctx context.Context, key string, _ writemode.Mode) error {
	return m.Delete(ctx, key)
}

// GetWithConsistency implements service.KVServicer.
func (m *KVService) GetWithConsistency(ctx context.Context, key string, opts consistency.ReadOptions) ([]byte, error) {
	if m.OnGetWithConsistency != nil {
		m.OnGetWithConsistency(opts)
	}
	return m.Get(ctx, key)
}

// ListWithConsistency implements service.KVServicer.
func (m *KVService) ListWithConsistency(ctx context.Context, prefix string, _ consistency.ReadOptions) ([]string, error) {
	return m.List(ctx, prefix)
}

// ScanWithConsistency implements service.KVServicer.
func (m *KVService) ScanWithConsistency(ctx context.Context, prefix string, _ consistency.ReadOptions) (map[string][]byte, error) {
	return m.Scan(ctx, prefix)
}

// ExistsWithConsistency implements service.KVServicer.
func (m *KVService) ExistsWithConsistency(ctx context.Context, key string, _ consistency.ReadOptions) (bool, error) {
	_, err := m.Get(ctx, key)
	if err != nil {
		return false, nil
	}
	return true, nil
}

// held is what a put keeps of value; see the ordered field.
func (m *KVService) held(value []byte) []byte {
	if m.ordered {
		return append([]byte(nil), value...)
	}
	return value
}
