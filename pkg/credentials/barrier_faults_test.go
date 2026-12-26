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

package credentials

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// errInjectedFault is the storage failure faultBackend returns for an armed
// key.
var errInjectedFault = errors.New("credentials test: injected storage fault")

// faultBackend is an in-memory seal.StorageBackend whose Put, Delete, List
// and CompareAndSwap fail for the one key suffix they are armed with, so a
// test can fail a single step of a multi-key barrier operation while every
// other step succeeds. A CompareAndSwap on the loseCAS suffix also reports
// a lost race, without writing, while casLosses is above zero.
type faultBackend struct {
	*seal.MemoryBackend
	failGet atomic.Pointer[string]
	// stallGet, when set, holds each Get of a key with this suffix until
	// the caller's context ends.
	stallGet   atomic.Pointer[string]
	failPut    atomic.Pointer[string]
	failDelete atomic.Pointer[string]
	failList   atomic.Pointer[string]
	failCAS    atomic.Pointer[string]
	loseCAS    atomic.Pointer[string]
	casLosses  atomic.Int32
	// onDelete, when set before the operation under test, runs after each
	// successful Delete with the deleted key.
	onDelete func(key string)
	// onPut, when set before the operation under test, runs after each
	// successful Put with the written key.
	onPut func(key string)
	// onCAS, when set before the operation under test, runs before each
	// CompareAndSwap that is not failed or lost, with its context and key.
	onCAS func(ctx context.Context, key string)
	// onGet, when set before the operation under test, runs after each
	// Get that is not failed, with its context and key.
	onGet func(ctx context.Context, key string)
	// onBatch, when set before the operation under test, runs first in
	// each PutAllIfAllUnchanged, before the batch is decided, with its
	// writes.
	onBatch func(writes []kvstore.KV)
}

var _ seal.StorageBackend = (*faultBackend)(nil)

// Get fails with errInjectedFault when key ends with the armed Get suffix,
// and holds until the caller's context ends when it ends with the stalled
// Get suffix.
func (f *faultBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if s := f.failGet.Load(); s != nil && strings.HasSuffix(key, *s) {
		return nil, errInjectedFault
	}
	if s := f.stallGet.Load(); s != nil && strings.HasSuffix(key, *s) {
		// A store that never answers: the read ends only with its context.
		<-ctx.Done()
		return nil, ctx.Err()
	}
	value, err := f.MemoryBackend.Get(ctx, key)
	if f.onGet != nil {
		f.onGet(ctx, key)
	}
	return value, err
}

func (f *faultBackend) Put(ctx context.Context, key string, data []byte) error {
	if s := f.failPut.Load(); s != nil && strings.HasSuffix(key, *s) {
		return errInjectedFault
	}
	if err := f.MemoryBackend.Put(ctx, key, data); err != nil {
		return err
	}
	if f.onPut != nil {
		f.onPut(key)
	}
	return nil
}

// Delete fails with errInjectedFault when key ends with the armed Delete
// suffix.
func (f *faultBackend) Delete(ctx context.Context, key string) error {
	if s := f.failDelete.Load(); s != nil && strings.HasSuffix(key, *s) {
		return errInjectedFault
	}
	if err := f.MemoryBackend.Delete(ctx, key); err != nil {
		return err
	}
	if f.onDelete != nil {
		f.onDelete(key)
	}
	return nil
}

// List fails with errInjectedFault when prefix ends with the armed List
// suffix.
func (f *faultBackend) List(ctx context.Context, prefix string) ([]string, error) {
	if s := f.failList.Load(); s != nil && strings.HasSuffix(prefix, *s) {
		return nil, errInjectedFault
	}
	return f.MemoryBackend.List(ctx, prefix)
}

// CompareAndSwap fails with errInjectedFault when key ends with the armed
// CompareAndSwap suffix, and reports a lost race, without writing, when key
// ends with the loseCAS suffix and a loss is still owed.
func (f *faultBackend) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if s := f.failCAS.Load(); s != nil && strings.HasSuffix(key, *s) {
		return false, errInjectedFault
	}
	if s := f.loseCAS.Load(); s != nil && strings.HasSuffix(key, *s) && f.casLosses.Add(-1) >= 0 {
		return false, nil
	}
	if f.onCAS != nil {
		f.onCAS(ctx, key)
	}
	return f.MemoryBackend.CompareAndSwap(ctx, key, expected, next)
}

// PutIfAbsent fails like CompareAndSwap: both are the conditional writes.
func (f *faultBackend) PutIfAbsent(ctx context.Context, key string, data []byte) (bool, error) {
	if s := f.failCAS.Load(); s != nil && strings.HasSuffix(key, *s) {
		return false, errInjectedFault
	}
	return f.MemoryBackend.PutIfAbsent(ctx, key, data)
}

// PutAllIfAllUnchanged is one conditional write of several keys, all or
// nothing. It fails with errInjectedFault, having written nothing, when a
// written key ends with the armed Put or CompareAndSwap suffix, or a deleted
// key with the armed Delete or CompareAndSwap suffix, and reports a refused
// batch, without writing, when one ends with the loseCAS suffix and a loss
// is still owed. onBatch and then onCAS, once for each written key, run
// first, before the batch is decided; onPut for each key and onDelete for
// each deleted key run after it applied.
func (f *faultBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if f.onBatch != nil {
		f.onBatch(writes)
	}
	if f.onCAS != nil {
		for _, w := range writes {
			f.onCAS(ctx, w.Key)
		}
	}
	for _, w := range writes {
		// A delete in the batch fails like a lone delete of its key.
		armed := []*atomic.Pointer[string]{&f.failPut, &f.failCAS}
		if w.Delete {
			armed = []*atomic.Pointer[string]{&f.failDelete, &f.failCAS}
		}
		for _, p := range armed {
			if s := p.Load(); s != nil && strings.HasSuffix(w.Key, *s) {
				return false, errInjectedFault
			}
		}
	}
	for _, w := range writes {
		if s := f.loseCAS.Load(); s != nil && strings.HasSuffix(w.Key, *s) && f.casLosses.Add(-1) >= 0 {
			return false, nil
		}
	}
	applied, err := f.MemoryBackend.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil || !applied {
		return applied, err
	}
	if f.onPut != nil {
		for _, w := range writes {
			f.onPut(w.Key)
		}
	}
	if f.onDelete != nil {
		for _, w := range writes {
			if w.Delete {
				f.onDelete(w.Key)
			}
		}
	}
	return true, nil
}

// newFaultBarrierService builds a barrier-strategy service over a
// faultBackend, initialized and unsealed, with no fault armed.
func newFaultBarrierService(t *testing.T) (*CredentialService, *faultBackend) {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("test-master-password"))
	require.NoError(t, err)
	backend := &faultBackend{MemoryBackend: seal.NewMemoryBackend()}
	barrier, err := seal.NewStorageBarrier(testLogger(), backend, seal.BarrierConfig{RootKeyPath: "test/root-key"}, strategy)
	require.NoError(t, err)
	require.NoError(t, barrier.Initialize(ctx, seal.MustCredentials(ctx, []byte("test-password-123"))))
	t.Cleanup(func() { _ = barrier.Close() })
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, barrier, testLogger())
	require.NoError(t, err)
	return svc, backend
}

// seedGraceVersion stores v1 under name and rotates to v2 with a grace
// period, leaving v1 as a historical version key indexed by the meta sidecar.
func seedGraceVersion(t *testing.T, svc *CredentialService, name string) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, svc.StoreCredential(ctx, name, []byte("v1")))
	_, err := svc.RotateCredential(ctx, name, RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	require.NoError(t, err)
}

func arm(p *atomic.Pointer[string], suffix string) {
	p.Store(&suffix)
}

// TestBarrierFault_RotateWriteFailures: a barrier rotation writes the
// retained version, the current value and the metadata in one commit, and a
// failure of any of them surfaces as that commit's typed failure carrying
// the storage cause, with nothing written.
func TestBarrierFault_RotateWriteFailures(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		fault func(*faultBackend)
		op    string
	}{
		{name: "grace version", fault: func(b *faultBackend) { arm(&b.failPut, versionKey("k", 1)) }, op: "commit rotation"},
		{name: "current", fault: func(b *faultBackend) { arm(&b.failPut, credentialPrefix+"k") }, op: "commit rotation"},
		{name: "meta", fault: func(b *faultBackend) { arm(&b.failCAS, metaKey("k")) }, op: "commit rotation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, backend := newFaultBarrierService(t)
			require.NoError(t, svc.StoreCredential(ctx, "k", []byte("v1")))
			// The store wrote version 1's metadata record.
			metaBefore, err := svc.store.Get(ctx, metaKey("k"))
			require.NoError(t, err)
			tc.fault(backend)

			_, err = svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
			requireOperationError(t, err, tc.op)
			assert.ErrorIs(t, err, errInjectedFault)

			got, err := svc.store.Get(ctx, credentialPrefix+"k")
			require.NoError(t, err)
			assert.Equal(t, "v1", string(got), "a failed commit leaves the current value")
			_, err = svc.store.Get(ctx, versionKey("k", 1))
			assert.ErrorIs(t, err, seal.ErrSecretNotFound, "a failed commit retains no version")
			metaAfter, err := svc.store.Get(ctx, metaKey("k"))
			require.NoError(t, err)
			assert.Equal(t, string(metaBefore), string(metaAfter), "a failed commit writes no metadata")
		})
	}
}

// TestBarrierFault_GCDeleteFailure: a GC that cannot delete an expired
// version key fails its one batch, the deletes with the meta write, and
// leaves the meta sidecar indexing the version, so a later GC retries the
// reap.
func TestBarrierFault_GCDeleteFailure(t *testing.T) {
	ctx := context.Background()
	svc, backend := newFaultBarrierService(t)
	seedGraceVersion(t, svc, "k")
	expireBarrierGrace(t, svc, "k")
	arm(&backend.failDelete, versionKey("k", 1))

	reaped, err := svc.GCExpiredVersions(ctx, "k")
	requireOperationError(t, err, "write meta")
	assert.ErrorIs(t, err, errInjectedFault)
	assert.Zero(t, reaped)

	meta, err := svc.loadBarrierMeta(ctx, "k")
	require.NoError(t, err)
	require.Len(t, meta.History, 1, "the unreaped version must stay indexed")

	backend.failDelete.Store(nil)
	reaped, err = svc.GCExpiredVersions(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, 1, reaped)
}

// TestBarrierFault_DeleteFailures: a barrier delete that cannot remove a
// version key or the current value fails with the step that failed, and
// DeleteCredential reports it rather than success.
func TestBarrierFault_DeleteFailures(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		suffix string
		op     string
	}{
		// Every record goes in one batch: a failed version delete
		// fails the batch.
		{name: "version", suffix: versionKey("k", 1), op: "delete current"},
		{name: "current", suffix: credentialPrefix + "k", op: "delete current"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, backend := newFaultBarrierService(t)
			seedGraceVersion(t, svc, "k")
			arm(&backend.failDelete, tc.suffix)

			err := svc.DeleteCredential(ctx, "k")
			requireOperationError(t, err, tc.op)
			assert.ErrorIs(t, err, errInjectedFault)

			// The batch is all or nothing: the failed delete removed
			// no record, so the credential is still whole.
			disarmAll(backend)
			for key, want := range map[string]string{credentialPrefix + "k": "v2", versionKey("k", 1): "v1"} {
				got, err := svc.store.Get(ctx, key)
				require.NoError(t, err, "%s was deleted by a failed delete", key)
				assert.Equal(t, want, string(got), key)
			}
			_, err = svc.store.Get(ctx, metaKey("k"))
			require.NoError(t, err, "a failed delete keeps the metadata")
		})
	}
}

// TestRetrieveCredentialVersion_Barrier_CurrentValueMissing: the meta
// sidecar names a current version whose value key is gone; asking for that
// version by number is not-found, not an empty value.
func TestRetrieveCredentialVersion_Barrier_CurrentValueMissing(t *testing.T) {
	ctx := context.Background()
	svc, backend := newFaultBarrierService(t)
	seedGraceVersion(t, svc, "k")
	require.NoError(t, backend.MemoryBackend.Delete(ctx, credentialPrefix+"k"))

	_, err := svc.RetrieveCredentialVersionBuffer(ctx, "k", 2)
	assert.ErrorIs(t, err, ErrCredentialNotFound)
}

// TestCredentialService_InvalidStrategyMutations: a service whose strategy
// is not one it implements refuses store and delete.
func TestCredentialService_InvalidStrategyMutations(t *testing.T) {
	ctx := context.Background()
	svc := newManualService(t)
	svc.strategy = "bogus"

	assert.ErrorIs(t, svc.StoreCredential(ctx, "k", []byte("v")), ErrInvalidStrategy)
	assert.ErrorIs(t, svc.DeleteCredential(ctx, "k"), ErrInvalidStrategy)
}

// TestGCExpiredVersions_ManualReapsLastVersion: reaping a manual
// credential's only grace version drops its now-empty version map.
func TestGCExpiredVersions_ManualReapsLastVersion(t *testing.T) {
	ctx := context.Background()
	svc := newManualService(t)
	require.NoError(t, svc.StoreCredential(ctx, "k", []byte("v1")))
	_, err := svc.RotateCredential(ctx, "k", RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
	require.NoError(t, err)
	expireGrace(svc, "k")

	reaped, err := svc.GCExpiredVersions(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, 1, reaped)
	svc.mu.RLock()
	_, kept := svc.manualVersions["k"]
	svc.mu.RUnlock()
	assert.False(t, kept, "an emptied version map must be dropped")
}
