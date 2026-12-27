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

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// deliverFrom makes to ask from for the data key, and returns what was sent.
func deliverFrom(to, from *CredentialService) *[][]byte {
	sent := &[][]byte{}
	to.SetDataKeyDeliverer(func(ctx context.Context, tenantID string) ([]byte, error) {
		if tenantID != "system" {
			return nil, errors.New("asked for the store of " + tenantID)
		}
		key, err := from.DataKeyForMember(ctx, "node-2")
		if err == nil {
			*sent = append(*sent, bytes.Clone(key))
		}
		return key, err
	})
	return sent
}

func TestKeyring_MemberWithNoWrappingAsksADeliverer(t *testing.T) {
	ctx := auditCtx()
	mem := seal.NewMemoryBackend()
	log := &fakeAuditLogger{}
	w1, w2 := namedWrapper(t, "tpm-1", 1), namedWrapper(t, "tpm-2", 2)
	one := keyringService(t, mem, 1, WithKeyWrapper(w1), WithAuditLogger(log))
	require.NoError(t, one.StoreCredential(ctx, "db", []byte("v1")))
	before := readRecord(t, mem)
	dataKey, err := unwrapDataKey(ctx, w1, &before.Wrappings[0])
	require.NoError(t, err)

	// A read is enough for the member to get the key and keep its wrapping.
	two := keyringService(t, mem, 2, WithKeyWrapper(w2))
	sent := deliverFrom(two, one)
	requireCredential(t, two, "db", "v1")
	require.Len(t, readRecord(t, mem).Wrappings, 2)
	require.NoError(t, two.StoreCredential(ctx, "api", []byte("v2")))
	require.Len(t, *sent, 1, "the key is asked for once")

	// What was sent is the store's one data key and no wrapped form of it,
	// and the other member's wrapping is untouched.
	rec := readRecord(t, mem)
	require.Len(t, rec.Wrappings, 2)
	assert.Equal(t, before.Wrappings[0], rec.Wrappings[0])
	assert.Equal(t, "tpm-2", rec.Wrappings[1].Wrapper)
	assert.Equal(t, dataKey, (*sent)[0])
	for _, w := range rec.Wrappings {
		assert.NotEqual(t, w.Wrapped, (*sent)[0], "a wrapped key was sent")
	}
	kept, err := unwrapDataKey(ctx, w2, &rec.Wrappings[1])
	require.NoError(t, err)
	assert.Equal(t, dataKey, kept, "a second data key was made")

	// From then on it needs no other member.
	requireCredential(t, keyringService(t, mem, 2, WithKeyWrapper(w2)), "db", "v1")
	requireCredential(t, one, "api", "v2")

	_, ok := log.findByAction("deliver_key")
	require.True(t, ok)
}

// A member on the default strategy, in a store whose members so far have
// wrappers of their own, keeps its wrapping from its first read on.
func TestKeyring_DefaultWrapperKeepsADeliveredKey(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	one := keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "tpm-1", 1)))
	require.NoError(t, one.StoreCredential(ctx, "db", []byte("v1")))

	two := keyringService(t, mem, 2)
	deliverFrom(two, one)
	requireCredential(t, two, "db", "v1")
	rec := readRecord(t, mem)
	require.Len(t, rec.Wrappings, 2)
	assert.Equal(t, strategyStoredKEK, rec.Wrappings[1].Wrapper)

	// It opens with no other member to ask.
	requireCredential(t, keyringService(t, mem, 2), "db", "v1")
}

// A member whose wrapper no longer opens its own wrapping asks as well, and
// its wrapping is replaced.
func TestKeyring_MemberWhoseWrappingDoesNotOpenAsksADeliverer(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	one := keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "tpm-1", 1)))
	require.NoError(t, one.StoreCredential(ctx, "db", []byte("v1")))
	old := keyringService(t, mem, 2, WithKeyWrapper(namedWrapper(t, "tpm-2", 2)))
	deliverFrom(old, one)
	requireCredential(t, old, "db", "v1")

	two := keyringService(t, mem, 2, WithKeyWrapper(namedWrapper(t, "hsm-2", 3)))
	sent := deliverFrom(two, one)
	requireCredential(t, two, "db", "v1")
	assert.Len(t, *sent, 1)
	rec := readRecord(t, mem)
	require.Len(t, rec.Wrappings, 2)
	assert.Equal(t, "hsm-2", rec.Wrappings[1].Wrapper)
}

func TestKeyring_RefusedMemberGetsNoKey(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	one := keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "tpm-1", 1)))
	require.NoError(t, one.StoreCredential(ctx, "db", []byte("v1")))
	before := readRecord(t, mem)

	refused := errors.New("not admitted")
	two := keyringService(t, mem, 2, WithKeyWrapper(namedWrapper(t, "tpm-2", 2)))
	two.SetDataKeyDeliverer(func(context.Context, string) ([]byte, error) { return nil, refused })
	_, err := two.RetrieveCredentialBuffer(ctx, "db")
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	require.ErrorIs(t, err, refused)
	require.ErrorIs(t, two.StoreCredential(ctx, "api", []byte("v2")), ErrDataKeyUnavailable)
	require.ErrorIs(t, two.RewrapCredentialKey(ctx), ErrDataKeyUnavailable)
	assert.Equal(t, before, readRecord(t, mem), "neither a wrapping nor a second key")

	// A key of the wrong length is refused too.
	two.SetDataKeyDeliverer(func(context.Context, string) ([]byte, error) { return []byte("short"), nil })
	_, err = two.RetrieveCredentialBuffer(ctx, "db")
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	assert.Equal(t, before, readRecord(t, mem))

	// With no deliverer the answer is the same.
	two.SetDataKeyDeliverer(nil)
	_, err = two.RetrieveCredentialBuffer(ctx, "db")
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	require.ErrorIs(t, err, errNoDeliverer)
}

// A member delivers only a key it opens itself: it asks nobody for it, makes
// none, and changes nothing in the store.
func TestDataKeyForMember_OnlyAKeyThisMemberOpens(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	two := keyringService(t, mem, 2, WithKeyWrapper(namedWrapper(t, "tpm-2", 2)))
	two.SetDataKeyDeliverer(func(context.Context, string) ([]byte, error) {
		t.Error("a deliverer asked onward")
		return nil, errNoDeliverer
	})
	_, err := two.DataKeyForMember(ctx, "node-3")
	require.ErrorIs(t, err, ErrDataKeyMissing)
	_, err = mem.Get(ctx, keyringDataKey)
	require.ErrorIs(t, err, seal.ErrSecretNotFound)

	one := keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "tpm-1", 1)))
	require.NoError(t, one.StoreCredential(ctx, "db", []byte("v1")))
	before := readRecord(t, mem)
	key, err := two.DataKeyForMember(ctx, "node-3")
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	assert.Nil(t, key)
	assert.Equal(t, before, readRecord(t, mem))

	manual, err := NewCredentialService(nil, nil, testLogger())
	require.NoError(t, err)
	_, err = manual.DataKeyForMember(ctx, "node-3")
	require.ErrorIs(t, err, ErrStrategyNotSupported)
	_, err = keyringService(t, nil, 1).DataKeyForMember(ctx, "node-3")
	require.ErrorIs(t, err, ErrStoreUnavailable)
}

// A member answers while it is itself asking, so two that ask each other do
// not wait in a circle.
func TestDataKeyForMember_AnswersWhileItAsks(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	require.NoError(t, keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "tpm-1", 1))).StoreCredential(ctx, "db", []byte("v1")))
	two := keyringService(t, mem, 2, WithKeyWrapper(namedWrapper(t, "tpm-2", 2)))
	asked := false
	two.SetDataKeyDeliverer(func(ctx context.Context, _ string) ([]byte, error) {
		asked = true
		return two.DataKeyForMember(ctx, "node-3")
	})
	_, err := two.RetrieveCredentialBuffer(ctx, "db")
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	assert.True(t, asked)
}
