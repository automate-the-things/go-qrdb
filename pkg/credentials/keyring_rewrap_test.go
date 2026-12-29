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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// casFaultStore fails or loses the guarded writes of the keyring record.
type casFaultStore struct {
	Store
	fail bool
	lose int
}

func (c *casFaultStore) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(c.Store) }

func (c *casFaultStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if key == keyringDataKey {
		if c.fail {
			return false, errKeyringFault
		}
		if c.lose > 0 {
			c.lose--
			return false, nil
		}
	}
	return c.Store.CompareAndSwap(ctx, key, expected, next)
}

// brokenWrapper wraps to bytes that open to another key, or fails.
type brokenWrapper struct {
	KeyWrapper
	wrapErr error
}

func (b brokenWrapper) WrapKey(ctx context.Context, _ []byte) ([]byte, error) {
	if b.wrapErr != nil {
		return nil, b.wrapErr
	}
	return b.KeyWrapper.WrapKey(ctx, bytes.Repeat([]byte{9}, dataKeySize))
}

func keyringService(t *testing.T, st Store, replica uint64, opts ...Option) *CredentialService {
	t.Helper()
	svc, err := NewCredentialService(&Config{Strategy: StrategyBarrier}, st, testLogger(),
		append([]Option{WithReplicaID(replica)}, opts...)...)
	require.NoError(t, err)
	return svc
}

func requireCredential(t *testing.T, svc *CredentialService, name, want string) {
	t.Helper()
	buf, err := svc.RetrieveCredentialBuffer(context.Background(), name)
	require.NoError(t, err)
	defer buf.Destroy()
	got, err := secure.CopyOut(buf)
	require.NoError(t, err)
	assert.Equal(t, want, string(got))
}

func TestRewrapCredentialKey_ReplacesThisReplicaAlone(t *testing.T) {
	ctx := auditCtx()
	mem := seal.NewMemoryBackend()
	log := &fakeAuditLogger{}
	one := keyringService(t, mem, 1, WithAuditLogger(log))
	require.NoError(t, one.RewrapCredentialKey(ctx), "a store with no data key has nothing to replace")
	_, err := mem.Get(ctx, keyringDataKey)
	require.ErrorIs(t, err, seal.ErrSecretNotFound)

	require.NoError(t, one.StoreCredential(ctx, "db", []byte("v1")))
	two := keyringService(t, mem, 2)
	require.NoError(t, two.StoreCredential(ctx, "api", []byte("v2")))
	before := readRecord(t, mem)
	require.Len(t, before.Wrappings, 2)

	require.NoError(t, one.RewrapCredentialKey(ctx))
	after := readRecord(t, mem)
	require.Len(t, after.Wrappings, 2)
	assert.NotEqual(t, before.Wrappings[0].Wrapped, after.Wrappings[0].Wrapped)
	assert.False(t, after.Wrappings[0].CreatedAt.Before(before.Wrappings[0].CreatedAt))
	assert.Equal(t, before.Wrappings[1], after.Wrappings[1])
	requireCredential(t, keyringService(t, mem, 1), "api", "v2")

	ev, ok := log.findByAction("rewrap_key")
	require.True(t, ok)
	assert.Equal(t, "admin@system", ev.Actor)
}

func TestRewrapCredentialKey_InterruptedLeavesTheStoreReadable(t *testing.T) {
	ctx := context.Background()
	w := namedWrapper(t, "tpm", 1)
	wrapFault := errors.New("device gone")
	for name, tc := range map[string]struct {
		wrapper KeyWrapper
		fail    bool
		lose    int
		want    error
	}{
		"wrap fails":         {wrapper: brokenWrapper{KeyWrapper: w, wrapErr: wrapFault}, want: wrapFault},
		"wraps another key":  {wrapper: brokenWrapper{KeyWrapper: w}, want: errWrappingDiffers},
		"write fails":        {wrapper: w, fail: true, want: errKeyringFault},
		"write always loses": {wrapper: w, lose: 100, want: ErrRotationMetaContended},
	} {
		t.Run(name, func(t *testing.T) {
			mem := seal.NewMemoryBackend()
			require.NoError(t, keyringService(t, mem, 1, WithKeyWrapper(w)).StoreCredential(ctx, "db", []byte("v1")))
			before := readRecord(t, mem)

			svc := keyringService(t, &casFaultStore{Store: mem, fail: tc.fail, lose: tc.lose}, 1, WithKeyWrapper(tc.wrapper))
			require.ErrorIs(t, svc.RewrapCredentialKey(ctx), tc.want)
			assert.Equal(t, before, readRecord(t, mem))
			requireCredential(t, svc, "db", "v1")
			requireCredential(t, keyringService(t, mem, 1, WithKeyWrapper(w)), "db", "v1")
		})
	}

	// A write another member overtook is tried again.
	mem := seal.NewMemoryBackend()
	svc := keyringService(t, &casFaultStore{Store: mem, lose: 1}, 1, WithKeyWrapper(w))
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	before := readRecord(t, mem)
	require.NoError(t, svc.RewrapCredentialKey(ctx))
	assert.NotEqual(t, before, readRecord(t, mem))
}

func TestRewrapCredentialKey_PreviousWrapperAtStart(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	older, newer := namedWrapper(t, "tpm", 1), namedWrapper(t, "hsm", 2)
	require.NoError(t, keyringService(t, mem, 1, WithKeyWrapper(older)).StoreCredential(ctx, "db", []byte("v1")))

	start := func(st Store, opts ...Option) *CredentialService {
		svc := keyringService(t, nil, 1, opts...)
		require.NoError(t, svc.BindStore(ctx, st))
		return svc
	}
	// Without the previous wrapper the node refuses and changes nothing.
	svc := start(mem, WithKeyWrapper(newer))
	_, err := svc.RetrieveCredentialBuffer(ctx, "db")
	require.ErrorIs(t, err, ErrKeyWrapStrategyMismatch)
	assert.Equal(t, "tpm", readRecord(t, mem).Wrappings[0].Wrapper)

	// A start whose write fails still reads, and leaves the old wrapping.
	svc = start(&casFaultStore{Store: mem, fail: true}, WithKeyWrapper(newer), WithPreviousKeyWrapper(older))
	requireCredential(t, svc, "db", "v1")
	assert.Equal(t, "tpm", readRecord(t, mem).Wrappings[0].Wrapper)

	// Binding the store replaces it, before any credential is read.
	start(mem, WithKeyWrapper(newer), WithPreviousKeyWrapper(older))
	rec := readRecord(t, mem)
	require.Len(t, rec.Wrappings, 1)
	assert.Equal(t, "hsm", rec.Wrappings[0].Wrapper)

	// From then on the node needs the new wrapper alone.
	requireCredential(t, start(mem, WithKeyWrapper(newer)), "db", "v1")
}

func TestCredentialKeyStatus_NoKeyMaterial(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	svc := keyringService(t, mem, 7, WithKeyWrapper(namedWrapper(t, "tpm", 1)))
	got, err := svc.CredentialKeyStatus(ctx)
	require.NoError(t, err)
	assert.Empty(t, got)

	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	rec := readRecord(t, mem)
	got, err = svc.CredentialKeyStatus(ctx)
	require.NoError(t, err)
	assert.Equal(t, []CredentialKeyWrapping{{
		ReplicaID: 7, TenantID: "system", Wrapper: "tpm", CreatedAt: rec.Wrappings[0].CreatedAt,
	}}, got)

	// The answer is those four fields; none holds the key or its wrapping.
	b, err := json.Marshal(got[0])
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(b, &fields))
	assert.Len(t, fields, 4)
	wrapped, err := json.Marshal(rec.Wrappings[0].Wrapped)
	require.NoError(t, err)
	assert.NotContains(t, string(b), string(bytes.Trim(wrapped, `"`)))
}

func TestCredentialKey_ManualStrategyAndUnboundStore(t *testing.T) {
	ctx := context.Background()
	manual, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)
	require.ErrorIs(t, manual.RewrapCredentialKey(ctx), ErrStrategyNotSupported)
	_, err = manual.CredentialKeyStatus(ctx)
	require.ErrorIs(t, err, ErrStrategyNotSupported)

	unbound := keyringService(t, nil, 1)
	require.ErrorIs(t, unbound.RewrapCredentialKey(ctx), ErrStoreUnavailable)
	_, err = unbound.CredentialKeyStatus(ctx)
	require.ErrorIs(t, err, ErrStoreUnavailable)

	f := newKeyringFaultStore()
	f.failGet[keyringDataKey] = true
	faulty := keyringService(t, f, 1)
	require.ErrorIs(t, faulty.RewrapCredentialKey(ctx), errKeyringFault)
	_, err = faulty.CredentialKeyStatus(ctx)
	require.ErrorIs(t, err, errKeyringFault)
}
