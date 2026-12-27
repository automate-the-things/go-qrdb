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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// twoWrappings is a store whose data key members 1 and 2 have wrapped.
func twoWrappings(t *testing.T) (mem Store, one, two *CredentialService) {
	t.Helper()
	mem = seal.NewMemoryBackend()
	one = keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "tpm-1", 1)))
	require.NoError(t, one.StoreCredential(context.Background(), "db", []byte("v1")))
	two = keyringService(t, mem, 2, WithKeyWrapper(namedWrapper(t, "tpm-2", 2)))
	deliverFrom(two, one)
	requireCredential(t, two, "db", "v1")
	return mem, one, two
}

func TestRemoveKeyWrapping_RemovesThatMemberAlone(t *testing.T) {
	ctx := auditCtx()
	mem, _, _ := twoWrappings(t)
	before := readRecord(t, mem)
	log := &fakeAuditLogger{}
	one := keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "tpm-1", 1)), WithAuditLogger(log))

	removed, err := one.RemoveKeyWrapping(ctx, 3)
	require.NoError(t, err)
	assert.False(t, removed, "member 3 has none")
	_, ok := log.findByAction("remove_key_wrapping")
	assert.False(t, ok)

	removed, err = one.RemoveKeyWrapping(ctx, 2)
	require.NoError(t, err)
	assert.True(t, removed)
	rec := readRecord(t, mem)
	assert.Equal(t, before.Wrappings[:1], rec.Wrappings, "the other wrapping is kept as it was")
	_, ok = log.findByAction("remove_key_wrapping")
	assert.True(t, ok)
	requireCredential(t, one, "db", "v1")

	// The member that left no longer opens the store by itself.
	gone := keyringService(t, mem, 2, WithKeyWrapper(namedWrapper(t, "tpm-2", 2)))
	_, err = gone.RetrieveCredentialBuffer(ctx, "db")
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
}

func TestRemoveKeyWrapping_TheOnlyOneStays(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	one := keyringService(t, mem, 1)
	removed, err := one.RemoveKeyWrapping(ctx, 1)
	require.NoError(t, err, "a store with no data key has nothing to remove")
	assert.False(t, removed)

	require.NoError(t, one.StoreCredential(ctx, "db", []byte("v1")))
	before := readRecord(t, mem)
	removed, err = one.RemoveKeyWrapping(ctx, 1)
	require.ErrorIs(t, err, ErrOnlyKeyWrapping)
	assert.False(t, removed)
	assert.Equal(t, before, readRecord(t, mem))
	requireCredential(t, one, "db", "v1")
}

func TestRemoveKeyWrapping_Faults(t *testing.T) {
	ctx := context.Background()
	mem, _, _ := twoWrappings(t)
	before := readRecord(t, mem)

	_, err := keyringService(t, &casFaultStore{Store: mem, fail: true}, 1).RemoveKeyWrapping(ctx, 2)
	require.ErrorIs(t, err, errKeyringFault)
	_, err = keyringService(t, &casFaultStore{Store: mem, lose: rotationMetaRetries}, 1).RemoveKeyWrapping(ctx, 2)
	require.ErrorIs(t, err, ErrRotationMetaContended)
	assert.Equal(t, before, readRecord(t, mem))

	f := newKeyringFaultStore()
	f.failGet[keyringDataKey] = true
	_, err = keyringService(t, f, 1).RemoveKeyWrapping(ctx, 2)
	require.ErrorIs(t, err, errKeyringFault)
	_, err = keyringService(t, nil, 1).RemoveKeyWrapping(ctx, 2)
	require.ErrorIs(t, err, ErrStoreUnavailable)
	manual, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)
	_, err = manual.RemoveKeyWrapping(ctx, 2)
	require.ErrorIs(t, err, ErrStrategyNotSupported)

	// A guarded write lost to another member is tried again.
	removed, err := keyringService(t, &casFaultStore{Store: mem, lose: 1}, 1).RemoveKeyWrapping(ctx, 2)
	require.NoError(t, err)
	assert.True(t, removed)
	assert.Len(t, readRecord(t, mem).Wrappings, 1)
}
