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

//go:build qrdb_etcd

package etcd

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// Mock MVCCKVServicer
// ---------------------------------------------------------------------------

type mockMVCCKVServicer struct {
	service.MVCCKVServicer

	getRevisionFn     func(ctx context.Context, key string) (*kv.KeyValue, error)
	putWithLeaseFn    func(ctx context.Context, key string, value []byte, leaseID int64) (*kv.KeyValue, error)
	deleteFn          func(ctx context.Context, key string) error
	rangeFn           func(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error)
	rangeConsistentFn func(ctx context.Context, start, end []byte, ropts consistency.ReadOptions, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error)
	compactFn         func(ctx context.Context, revision int64) error
	currentRevisionFn func(ctx context.Context) (int64, error)
}

func (m *mockMVCCKVServicer) GetRevision(ctx context.Context, key string) (*kv.KeyValue, error) {
	if m.getRevisionFn != nil {
		return m.getRevisionFn(ctx, key)
	}
	return nil, errors.New("key not found")
}

func (m *mockMVCCKVServicer) PutWithLease(ctx context.Context, key string, value []byte, leaseID int64) (*kv.KeyValue, error) {
	if m.putWithLeaseFn != nil {
		return m.putWithLeaseFn(ctx, key, value, leaseID)
	}
	return nil, errors.New("not implemented")
}

func (m *mockMVCCKVServicer) Delete(ctx context.Context, key string) error {
	if m.deleteFn != nil {
		return m.deleteFn(ctx, key)
	}
	return nil
}

func (m *mockMVCCKVServicer) Range(ctx context.Context, start, end []byte, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	if m.rangeFn != nil {
		return m.rangeFn(ctx, start, end, opts...)
	}
	return nil, 0, 0, nil
}

func (m *mockMVCCKVServicer) RangeWithConsistency(ctx context.Context, start, end []byte, ropts consistency.ReadOptions, opts ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
	if m.rangeConsistentFn != nil {
		return m.rangeConsistentFn(ctx, start, end, ropts, opts...)
	}
	return nil, 0, 0, nil
}

func (m *mockMVCCKVServicer) Compact(ctx context.Context, revision int64) error {
	if m.compactFn != nil {
		return m.compactFn(ctx, revision)
	}
	return nil
}

func (m *mockMVCCKVServicer) CurrentRevision(ctx context.Context) (int64, error) {
	if m.currentRevisionFn != nil {
		return m.currentRevisionFn(ctx)
	}
	return 1, nil
}
