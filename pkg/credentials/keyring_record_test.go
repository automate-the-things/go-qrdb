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
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// namedWrapper is a software wrapper under a name of its own, standing for
// one member's hardware strategy.
func namedWrapper(t *testing.T, name string, fill byte) KeyWrapper {
	t.Helper()
	w, err := newSoftwareKeyWrapper(name, bytes.Repeat([]byte{fill}, dataKeySize))
	require.NoError(t, err)
	return w
}

// readRecord decodes the keyring record st holds.
func readRecord(t *testing.T, st Store) *keyringRecord {
	t.Helper()
	raw, err := st.Get(context.Background(), keyringDataKey)
	require.NoError(t, err)
	var rec keyringRecord
	require.NoError(t, json.Unmarshal(raw, &rec))
	return &rec
}

func TestKeyring_OneWrappingPerReplica(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	key := credentialPrefix + "db"
	w1, w2 := namedWrapper(t, "tpm-1", 1), namedWrapper(t, "tpm-2", 2)

	first := &sealedStore{inner: mem, wrapper: w1, replica: 1}
	require.NoError(t, first.Put(ctx, key, []byte("v1")))
	dk, err := first.dataKey(ctx, false)
	require.NoError(t, err)

	// A second member, given the data key, keeps a wrapping of its own.
	second := &sealedStore{inner: mem, wrapper: w2, replica: 2, deliver: func(context.Context) ([]byte, error) {
		return bytes.Clone(dk), nil
	}}
	require.NoError(t, second.Put(ctx, credentialPrefix+"api", []byte("v2")))

	rec := readRecord(t, mem)
	require.Len(t, rec.Wrappings, 2)
	for i, name := range []string{"tpm-1", "tpm-2"} {
		assert.Equal(t, uint64(i+1), rec.Wrappings[i].Replica)
		assert.Equal(t, name, rec.Wrappings[i].Wrapper)
		assert.False(t, rec.Wrappings[i].CreatedAt.IsZero())
	}
	assert.NotEqual(t, rec.Wrappings[0].Wrapped, rec.Wrappings[1].Wrapped)

	// Each member restarts with its wrapper alone and reads both values.
	for replica, w := range map[uint64]KeyWrapper{1: w1, 2: w2} {
		again := &sealedStore{inner: mem, wrapper: w, replica: replica}
		got, err := again.Get(ctx, key)
		require.NoError(t, err)
		assert.Equal(t, "v1", string(got))
		got, err = again.Get(ctx, credentialPrefix+"api")
		require.NoError(t, err)
		assert.Equal(t, "v2", string(got))
	}
}

// Members of the default strategy share the key-wrap key kept in the store,
// so one that joins opens another's wrapping: its reads write nothing and
// its first write adds its own.
func TestKeyring_SharedKeyWrapKeyNeedsNoDelivery(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	key := credentialPrefix + "db"
	require.NoError(t, (&sealedStore{inner: mem, replica: 1}).Put(ctx, key, []byte("v1")))

	second := &sealedStore{inner: mem, replica: 2}
	got, err := second.Get(ctx, key)
	require.NoError(t, err)
	assert.Equal(t, "v1", string(got))
	require.Len(t, readRecord(t, mem).Wrappings, 1, "a read adds no wrapping")

	require.NoError(t, second.Put(ctx, key, []byte("v2")))
	require.Len(t, readRecord(t, mem).Wrappings, 2)
}

func TestKeyring_SecondDataKeyIsNeverMade(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	key := credentialPrefix + "db"
	require.NoError(t, (&sealedStore{inner: mem, wrapper: namedWrapper(t, "tpm-1", 1), replica: 1}).Put(ctx, key, []byte("v1")))
	before, err := mem.Get(ctx, keyringDataKey)
	require.NoError(t, err)

	other := &sealedStore{inner: mem, wrapper: namedWrapper(t, "tpm-2", 2), replica: 2}
	require.ErrorIs(t, other.Put(ctx, credentialPrefix+"api", []byte("v2")), ErrDataKeyUnavailable)
	after, err := mem.Get(ctx, keyringDataKey)
	require.NoError(t, err)
	assert.Equal(t, before, after)
	_, err = mem.Get(ctx, credentialPrefix+"api")
	require.ErrorIs(t, err, seal.ErrSecretNotFound)

	// A record that names no member is still the record of a data key.
	require.NoError(t, mem.Put(ctx, keyringDataKey, []byte(`{"wrappings":[]}`)))
	require.ErrorIs(t, other.Put(ctx, key, []byte("v2")), ErrDataKeyUnavailable)
	assert.Empty(t, readRecord(t, mem).Wrappings)
}

func TestKeyring_NoDelivererIsATypedError(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	key := credentialPrefix + "db"
	require.NoError(t, (&sealedStore{inner: mem, wrapper: namedWrapper(t, "tpm", 1), replica: 1}).Put(ctx, key, []byte("v1")))

	// Same wrapper name, another key: the other member's wrapping is of no use.
	other := &sealedStore{inner: mem, wrapper: namedWrapper(t, "tpm", 2), replica: 2}
	_, err := other.Get(ctx, key)
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	require.ErrorIs(t, err, errNoWrapping)
	require.ErrorIs(t, other.Put(ctx, key, []byte("v2")), ErrDataKeyUnavailable)

	// Its own wrapping under another wrapper name says so as well.
	renamed := &sealedStore{inner: mem, wrapper: namedWrapper(t, "hsm", 1), replica: 1}
	_, err = renamed.Get(ctx, key)
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	require.ErrorIs(t, err, ErrKeyWrapStrategyMismatch)

	// A delivery that fails is named in the error.
	refused := errors.New("refused")
	other.deliver = func(context.Context) ([]byte, error) { return nil, refused }
	_, err = other.Get(ctx, key)
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	require.ErrorIs(t, err, refused)
}

func TestKeyWrapper_NoPlaintextWriteBeforeActivation(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, mem, testLogger(), WithKeyWrapper(namedWrapper(t, "tpm", 1)))
	require.NoError(t, err)
	active := false
	svc.SetSealedFormatGate(func() bool { return active })

	require.ErrorIs(t, svc.StoreCredential(ctx, "db", []byte("secret")), ErrLifecycleInactive)
	keys, err := mem.List(ctx, credentialPrefix)
	require.NoError(t, err)
	assert.Empty(t, keys)

	active = true
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("secret")))
	raw, err := mem.Get(ctx, credentialPrefix+"db")
	require.NoError(t, err)
	assert.True(t, isSealed(raw))
}
