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

package capabilitygate

import (
	"context"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// The refusing services hold no inner service of their family's interface, so
// a method added to one of the interfaces fails to compile here instead of
// passing the gate.
var (
	_ service.KVServicer     = (*refusedKV)(nil)
	_ service.MVCCKVServicer = (*refusedMVCC)(nil)
	_ service.PrefixMover    = (*refusedMVCC)(nil)
	_ service.WatchServicer  = (*refusedWatch)(nil)
	_ service.LeaseServicer  = (*refusedLease)(nil)
	_ service.LockServicer   = (*refusedLock)(nil)
)

// refusedKV refuses the key-value half of the MVCC service.
type refusedKV struct{ err error }

// Put refuses the call.
func (r *refusedKV) Put(_ context.Context, _ string, _ []byte) error {
	return r.err
}

// PutIfAbsent refuses the call.
func (r *refusedKV) PutIfAbsent(_ context.Context, _ string, _ []byte) (bool, error) {
	return false, r.err
}

// CompareAndDelete refuses the call.
func (r *refusedKV) CompareAndDelete(_ context.Context, _ string, _ []byte) (bool, error) {
	return false, r.err
}

// CompareAndSwap refuses the call.
func (r *refusedKV) CompareAndSwap(_ context.Context, _ string, _, _ []byte) (bool, error) {
	return false, r.err
}

// Get refuses the call.
func (r *refusedKV) Get(_ context.Context, _ string) ([]byte, error) {
	return nil, r.err
}

// Delete refuses the call.
func (r *refusedKV) Delete(_ context.Context, _ string) error {
	return r.err
}

// List refuses the call.
func (r *refusedKV) List(_ context.Context, _ string) ([]string, error) {
	return nil, r.err
}

// ListAll refuses the call.
func (r *refusedKV) ListAll(_ context.Context, _ string) ([]string, error) {
	return nil, r.err
}

// Scan refuses the call.
func (r *refusedKV) Scan(_ context.Context, _ string) (map[string][]byte, error) {
	return nil, r.err
}

// GetStale refuses the call.
func (r *refusedKV) GetStale(_ context.Context, _ string) ([]byte, error) {
	return nil, r.err
}

// ListStale refuses the call.
func (r *refusedKV) ListStale(_ context.Context, _ string) ([]string, error) {
	return nil, r.err
}

// ScanStale refuses the call.
func (r *refusedKV) ScanStale(_ context.Context, _ string) (map[string][]byte, error) {
	return nil, r.err
}

// PutWithMode refuses the call.
func (r *refusedKV) PutWithMode(_ context.Context, _ string, _ []byte, _ writemode.Mode) error {
	return r.err
}

// DeleteWithMode refuses the call.
func (r *refusedKV) DeleteWithMode(_ context.Context, _ string, _ writemode.Mode) error {
	return r.err
}

// GetWithConsistency refuses the call.
func (r *refusedKV) GetWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) ([]byte, error) {
	return nil, r.err
}

// ListWithConsistency refuses the call.
func (r *refusedKV) ListWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) ([]string, error) {
	return nil, r.err
}

// ScanWithConsistency refuses the call.
func (r *refusedKV) ScanWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (map[string][]byte, error) {
	return nil, r.err
}

// ExistsWithConsistency refuses the call.
func (r *refusedKV) ExistsWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (bool, error) {
	return false, r.err
}

// PutEntity refuses the call.
func (r *refusedKV) PutEntity(_ context.Context, _ *service.PutEntityRequest) (*service.PutEntityResponse, error) {
	return nil, r.err
}

// GetEntity refuses the call.
func (r *refusedKV) GetEntity(_ context.Context, _ *service.GetEntityRequest) (*service.GetEntityResponse, error) {
	return nil, r.err
}

// DeleteEntity refuses the call.
func (r *refusedKV) DeleteEntity(_ context.Context, _ *service.DeleteEntityRequest) (*service.DeleteEntityResponse, error) {
	return nil, r.err
}

// ListEntities refuses the call.
func (r *refusedKV) ListEntities(_ context.Context, _ *service.ListEntitiesRequest) (*service.ListEntitiesResponse, error) {
	return nil, r.err
}

// refusedMVCC refuses the whole MVCC service, the prefix move included.
type refusedMVCC struct{ refusedKV }

// PutWithLease refuses the call.
func (r *refusedMVCC) PutWithLease(_ context.Context, _ string, _ []byte, _ int64) (*service.KeyValue, error) {
	return nil, r.err
}

// PutWithLeaseAndMode refuses the call.
func (r *refusedMVCC) PutWithLeaseAndMode(_ context.Context, _ string, _ []byte, _ int64, _ writemode.Mode) (*service.KeyValue, error) {
	return nil, r.err
}

// GetRevision refuses the call.
func (r *refusedMVCC) GetRevision(_ context.Context, _ string) (*service.KeyValue, error) {
	return nil, r.err
}

// GetRevisionWithConsistency refuses the call.
func (r *refusedMVCC) GetRevisionWithConsistency(_ context.Context, _ string, _ consistency.ReadOptions) (*service.KeyValue, error) {
	return nil, r.err
}

// GetAtRevision refuses the call.
func (r *refusedMVCC) GetAtRevision(_ context.Context, _ string, _ int64) (*service.KeyValue, error) {
	return nil, r.err
}

// GetAtRevisionWithConsistency refuses the call.
func (r *refusedMVCC) GetAtRevisionWithConsistency(_ context.Context, _ string, _ int64, _ consistency.ReadOptions) (*service.KeyValue, error) {
	return nil, r.err
}

// Range refuses the call.
func (r *refusedMVCC) Range(_ context.Context, _, _ []byte, _ ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return nil, 0, 0, r.err
}

// RangeWithConsistency refuses the call.
func (r *refusedMVCC) RangeWithConsistency(_ context.Context, _, _ []byte, _ consistency.ReadOptions, _ ...service.RangeOption) ([]*service.KeyValue, int64, int64, error) {
	return nil, 0, 0, r.err
}

// Compact refuses the call.
func (r *refusedMVCC) Compact(_ context.Context, _ int64) error {
	return r.err
}

// CurrentRevision refuses the call.
func (r *refusedMVCC) CurrentRevision(_ context.Context) (int64, error) {
	return 0, r.err
}

// RestoreToRevision refuses the call.
func (r *refusedMVCC) RestoreToRevision(_ context.Context, _ *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	return nil, r.err
}

// MovePrefix refuses the call.
func (r *refusedMVCC) MovePrefix(_ context.Context, _ *service.MovePrefixRequest) (int64, error) {
	return 0, r.err
}

// refusedWatch refuses the watch service.
type refusedWatch struct{ err error }

// Watch refuses the call.
func (r *refusedWatch) Watch(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
	return nil, r.err
}

// WatchPrefix refuses the call.
func (r *refusedWatch) WatchPrefix(_ context.Context, _ string, _ ...watch.WatchOption) (watch.Watcher, error) {
	return nil, r.err
}

// WatchEntity refuses the call.
func (r *refusedWatch) WatchEntity(_ context.Context, _ *service.WatchEntityRequest) (<-chan service.WatchEntityEvent, error) {
	return nil, r.err
}

// WatchEntityType refuses the call.
func (r *refusedWatch) WatchEntityType(_ context.Context, _ *service.WatchEntityTypeRequest) (<-chan service.WatchEntityEvent, error) {
	return nil, r.err
}

// refusedLease refuses the lease service.
type refusedLease struct{ err error }

// Grant refuses the call.
func (r *refusedLease) Grant(_ context.Context, _ int64) (*lease.Lease, error) {
	return nil, r.err
}

// Revoke refuses the call.
func (r *refusedLease) Revoke(_ context.Context, _ int64) error {
	return r.err
}

// KeepAlive refuses the call.
func (r *refusedLease) KeepAlive(_ context.Context, _ int64) (*lease.Lease, error) {
	return nil, r.err
}

// TimeToLive refuses the call.
func (r *refusedLease) TimeToLive(_ context.Context, _ int64) (*lease.Lease, error) {
	return nil, r.err
}

// Leases refuses the call.
func (r *refusedLease) Leases(_ context.Context) ([]*lease.Lease, error) {
	return nil, r.err
}

// refusedLock refuses the lock service. inner is the service it stands in
// front of, which NodeLock returns.
type refusedLock struct {
	err   error
	inner service.LockServicer
}

// Lock refuses the call.
func (r *refusedLock) Lock(_ context.Context, _, _ string, _ time.Duration, _ bool) (*lock.Lock, error) {
	return nil, r.err
}

// TryLock refuses the call.
func (r *refusedLock) TryLock(_ context.Context, _, _ string, _ time.Duration, _ bool) (*lock.Lock, error) {
	return nil, r.err
}

// Unlock refuses the call.
func (r *refusedLock) Unlock(_ context.Context, _ string, _ int64) error {
	return r.err
}

// Extend refuses the call.
func (r *refusedLock) Extend(_ context.Context, _ string, _ int64) (*lock.Lock, error) {
	return nil, r.err
}

// Status refuses the call.
func (r *refusedLock) Status(_ context.Context, _ string) (*lock.Lock, error) {
	return nil, r.err
}

// List refuses the call.
func (r *refusedLock) List(_ context.Context, _ string) ([]*lock.Lock, error) {
	return nil, r.err
}
