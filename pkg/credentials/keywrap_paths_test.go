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
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

var errKeyringFault = errors.New("keyring store fault")

// keyringFaultStore fails or drops chosen operations on chosen keys.
type keyringFaultStore struct {
	Store
	failGet map[string]bool
	failPIA map[string]bool
	dropPIA map[string]bool // PutIfAbsent reports not written and writes nothing
	// loseBatch makes every guarded batch report a guard that did not hold.
	loseBatch bool
}

func newKeyringFaultStore() *keyringFaultStore {
	return &keyringFaultStore{
		Store:   seal.NewMemoryBackend(),
		failGet: map[string]bool{},
		failPIA: map[string]bool{},
		dropPIA: map[string]bool{},
	}
}

func (f *keyringFaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if f.failGet[key] {
		return nil, errKeyringFault
	}
	return f.Store.Get(ctx, key)
}

func (f *keyringFaultStore) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(f.Store) }

func (f *keyringFaultStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if f.loseBatch {
		return false, nil
	}
	return f.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

func (f *keyringFaultStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if f.failPIA[key] {
		return false, errKeyringFault
	}
	if f.dropPIA[key] {
		return false, nil
	}
	return f.Store.PutIfAbsent(ctx, key, value)
}

// shortKeyWrapper unwraps to a key no AES cipher accepts.
type shortKeyWrapper struct{}

func (shortKeyWrapper) Name() string { return "short" }
func (shortKeyWrapper) WrapKey(_ context.Context, k []byte) ([]byte, error) {
	return bytes.Clone(k), nil
}
func (shortKeyWrapper) UnwrapKey(context.Context, []byte) ([]byte, error) {
	return []byte("too-short"), nil
}

func opErr(t *testing.T, err error, op string) {
	t.Helper()
	var oe *OperationError
	require.True(t, errors.As(err, &oe), "want *OperationError, got %v", err)
	assert.Equal(t, op, oe.Op)
}

func TestSealedStore_WrapperPlumbing(t *testing.T) {
	mem := seal.NewMemoryBackend()
	ss := &sealedStore{inner: mem}
	assert.Same(t, mem, unsealedStore(ss))
	assert.Same(t, mem, unsealedStore(mem))
	assert.Equal(t, kvstore.HasGuardedBatch(mem), ss.HasGuardedBatch())

	svc := &CredentialService{}
	assert.Nil(t, svc.sealStore(nil))
	assert.Same(t, ss, svc.sealStore(ss), "an already sealed store is not wrapped twice")
	wrapped, ok := svc.sealStore(mem).(*sealedStore)
	require.True(t, ok)
	assert.Same(t, mem, wrapped.inner)
}

func TestSealedStore_StoredKEKFaults(t *testing.T) {
	ctx := context.Background()
	key := credentialPrefix + "db"

	f := newKeyringFaultStore()
	f.failPIA[keyringKEKKey] = true
	err := (&sealedStore{inner: f}).Put(ctx, key, []byte("v"))
	opErr(t, err, "write key-wrap key")
	assert.ErrorIs(t, err, errKeyringFault)

	f = newKeyringFaultStore()
	f.failGet[keyringKEKKey] = true
	opErr(t, (&sealedStore{inner: f}).Put(ctx, key, []byte("v")), "read key-wrap key")

	// A stored KEK of the wrong size is refused, not used.
	f = newKeyringFaultStore()
	require.NoError(t, f.Store.Put(ctx, keyringKEKKey, []byte("short")))
	err = (&sealedStore{inner: f}).Put(ctx, key, []byte("v"))
	opErr(t, err, "read key-wrap key")
	assert.ErrorIs(t, err, ErrInvalidKeyWrapKey)
	_, getErr := f.Store.Get(ctx, key)
	assert.ErrorIs(t, getErr, seal.ErrSecretNotFound, "nothing written on a refused KEK")
}

func TestSealedStore_DataKeyFaults(t *testing.T) {
	ctx := context.Background()
	key := credentialPrefix + "db"
	w := newCountingWrapper(t)

	f := newKeyringFaultStore()
	f.failGet[keyringDataKey] = true
	opErr(t, (&sealedStore{inner: f, wrapper: w}).Put(ctx, key, []byte("v")), "read data key")

	f = newKeyringFaultStore()
	f.failPIA[keyringDataKey] = true
	opErr(t, (&sealedStore{inner: f, wrapper: w}).Put(ctx, key, []byte("v")), "write data key")

	// A data key that never lands is reported as contention after the retries.
	f = newKeyringFaultStore()
	f.dropPIA[keyringDataKey] = true
	err := (&sealedStore{inner: f, wrapper: w}).Put(ctx, key, []byte("v"))
	opErr(t, err, "load data key")
	assert.ErrorIs(t, err, ErrRotationMetaContended)

	// An undecodable keyring record is refused.
	f = newKeyringFaultStore()
	require.NoError(t, f.Store.Put(ctx, keyringDataKey, []byte("{not json")))
	opErr(t, (&sealedStore{inner: f, wrapper: w}).Put(ctx, key, []byte("v")), "decode data key")

	// An unwrapped key no cipher accepts is refused.
	f = newKeyringFaultStore()
	opErr(t, (&sealedStore{inner: f, wrapper: shortKeyWrapper{}}).Put(ctx, key, []byte("v")), "unwrap data key")
	_, err = f.Store.Get(ctx, key)
	assert.ErrorIs(t, err, seal.ErrSecretNotFound, "nothing written without a usable data key")

	// A wrapper that cannot unwrap is refused.
	f = newKeyringFaultStore()
	require.NoError(t, (&sealedStore{inner: f, wrapper: w}).Put(ctx, key, []byte("v")))
	rec, err := f.Store.Get(ctx, keyringDataKey)
	require.NoError(t, err)
	require.NoError(t, f.Store.Put(ctx, keyringDataKey, bytes.Replace(rec, []byte("test-hsm"), []byte("failing"), 1)))
	_, err = (&sealedStore{inner: f, wrapper: failingWrapper{}}).Get(ctx, key)
	opErr(t, err, "unwrap data key")
	assert.ErrorIs(t, err, errWrapFailed)
}

func TestSealedStore_TruncatedSealedValueIsCorrupt(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	ss := &sealedStore{inner: mem}
	require.NoError(t, ss.Put(ctx, credentialPrefix+"a", []byte("va")))
	require.NoError(t, mem.Put(ctx, credentialPrefix+"b", []byte(sealedMagic+"x")))
	_, err := ss.Get(ctx, credentialPrefix+"b")
	assert.ErrorIs(t, err, ErrSealedValueCorrupt)
}

func TestSealedStore_UnsealedKeysPassThrough(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	ss := &sealedStore{inner: mem, wrapper: failingWrapper{}}
	// Keys outside the credential records are never sealed, so a broken
	// wrapper does not touch them.
	require.NoError(t, ss.Put(ctx, "other/k", []byte("plain")))
	ok, err := ss.PutIfAbsent(ctx, "other/j", []byte("plain"))
	require.NoError(t, err)
	assert.True(t, ok)
	raw, err := mem.Get(ctx, "other/k")
	require.NoError(t, err)
	assert.Equal(t, "plain", string(raw))
	got, err := ss.Get(ctx, "other/k")
	require.NoError(t, err)
	assert.Equal(t, "plain", string(got))
	keys, err := ss.List(ctx, "other/")
	require.NoError(t, err)
	assert.Len(t, keys, 2)
	require.NoError(t, ss.Delete(ctx, "other/k"))
	_, err = mem.Get(ctx, "other/k")
	assert.ErrorIs(t, err, seal.ErrSecretNotFound)
}

func TestSealedStore_SealFailuresWriteNothing(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	ss := &sealedStore{inner: mem, wrapper: failingWrapper{}}
	key := credentialPrefix + "db"

	assert.ErrorIs(t, ss.Put(ctx, key, []byte("v")), errWrapFailed)
	_, err := ss.PutIfAbsent(ctx, key, []byte("v"))
	assert.ErrorIs(t, err, errWrapFailed)
	_, err = ss.CompareAndSwap(ctx, key, nil, []byte("v"))
	assert.ErrorIs(t, err, errWrapFailed)
	_, err = ss.PutAllIfAllUnchanged(ctx, nil, []kvstore.KV{{Key: key, Value: []byte("v")}})
	assert.ErrorIs(t, err, errWrapFailed)

	_, err = mem.Get(ctx, key)
	assert.ErrorIs(t, err, seal.ErrSecretNotFound)
}

func TestSealedStore_CompareAndSwapGuards(t *testing.T) {
	ctx := context.Background()
	key := credentialPrefix + "db"

	f := newKeyringFaultStore()
	ss := &sealedStore{inner: f}
	require.NoError(t, ss.Put(ctx, key, []byte("v1")))

	// The plaintext expected value matches the sealed record.
	ok, err := ss.CompareAndSwap(ctx, key, []byte("v1"), []byte("v2"))
	require.NoError(t, err)
	assert.True(t, ok)
	got, err := ss.Get(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, "v2", string(got))

	// A stale expected value does not swap.
	ok, err = ss.CompareAndSwap(ctx, key, []byte("v1"), []byte("v3"))
	require.NoError(t, err)
	assert.False(t, ok)

	// An expected value on an absent key does not swap.
	ok, err = ss.CompareAndSwap(ctx, credentialPrefix+"absent", []byte("x"), []byte("y"))
	require.NoError(t, err)
	assert.False(t, ok)

	// An unsealed legacy record is compared as stored.
	require.NoError(t, f.Store.Put(ctx, credentialPrefix+"legacy", []byte("old")))
	ok, err = ss.CompareAndSwap(ctx, credentialPrefix+"legacy", []byte("old"), []byte("new"))
	require.NoError(t, err)
	assert.True(t, ok)
	raw, err := f.Store.Get(ctx, credentialPrefix+"legacy")
	require.NoError(t, err)
	assert.True(t, isSealed(raw))

	// A tampered record refuses the swap.
	raw, err = f.Store.Get(ctx, key)
	require.NoError(t, err)
	raw[len(raw)-1] ^= 1
	require.NoError(t, f.Store.Put(ctx, key, raw))
	_, err = ss.CompareAndSwap(ctx, key, []byte("v2"), []byte("v3"))
	assert.ErrorIs(t, err, ErrSealedValueCorrupt)

	// A read failure on the guarded key is returned.
	f.failGet[key] = true
	_, err = ss.CompareAndSwap(ctx, key, []byte("v2"), []byte("v3"))
	assert.ErrorIs(t, err, errKeyringFault)
	_, err = ss.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: key, Value: []byte("v2")}}, nil)
	assert.ErrorIs(t, err, errKeyringFault)
}

func TestSealedStore_PutAllSealsWritesAndKeepsDeletes(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	ss := &sealedStore{inner: mem}
	a, b := credentialPrefix+"a", credentialPrefix+"b"
	require.NoError(t, ss.Put(ctx, a, []byte("va")))
	require.NoError(t, ss.Put(ctx, b, []byte("vb")))

	ok, err := ss.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: a, Value: []byte("va")}, {Key: "other/x"}},
		[]kvstore.KV{{Key: a, Value: []byte("va2")}, {Key: b, Delete: true}, {Key: "other/x", Value: []byte("plain")}})
	require.NoError(t, err)
	require.True(t, ok)

	got, err := ss.Get(ctx, a)
	require.NoError(t, err)
	assert.Equal(t, "va2", string(got))
	raw, err := mem.Get(ctx, a)
	require.NoError(t, err)
	assert.True(t, isSealed(raw))
	_, err = mem.Get(ctx, b)
	assert.ErrorIs(t, err, seal.ErrSecretNotFound)
	raw, err = mem.Get(ctx, "other/x")
	require.NoError(t, err)
	assert.Equal(t, "plain", string(raw))

	// A stale guard writes nothing.
	ok, err = ss.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: a, Value: []byte("va")}},
		[]kvstore.KV{{Key: a, Value: []byte("va3")}})
	require.NoError(t, err)
	assert.False(t, ok)
	got, err = ss.Get(ctx, a)
	require.NoError(t, err)
	assert.Equal(t, "va2", string(got))
}
