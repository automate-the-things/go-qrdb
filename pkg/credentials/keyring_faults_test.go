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

// A store whose value-format record cannot be written gets no data key, so
// no value is sealed without the record that tells it from plaintext.
func TestKeyring_FormatRecordFaultsMakeNoDataKey(t *testing.T) {
	ctx := context.Background()
	key, older := credentialPrefix+"db", credentialPrefix+"older"
	for op, fault := range map[string]func(f *keyringFaultStore){
		"read value format":  func(f *keyringFaultStore) { f.failGet[keyringFormatKey] = true },
		"write value format": func(f *keyringFaultStore) { f.failPIA[keyringFormatKey] = true },
		"scan value format":  func(f *keyringFaultStore) { f.failGet[older] = true },
	} {
		t.Run(op, func(t *testing.T) {
			f := newKeyringFaultStore()
			require.NoError(t, f.Store.Put(ctx, older, []byte("plain")))
			fault(f)
			err := (&sealedStore{inner: f}).Put(ctx, key, []byte("v"))
			opErr(t, err, op)
			assert.ErrorIs(t, err, errKeyringFault)
			_, err = f.Store.Get(ctx, keyringDataKey)
			assert.ErrorIs(t, err, seal.ErrSecretNotFound)
		})
	}
	f := newKeyringFaultStore()
	opErr(t, (&sealedStore{inner: listFailStore{f}}).Put(ctx, key, []byte("v")), "scan value format")
}

// A value that does not open is plaintext only when the format record says
// so: with the record unreadable the read fails.
func TestKeyring_UnreadableFormatRecordFailsTheRead(t *testing.T) {
	ctx := context.Background()
	f := newKeyringFaultStore()
	require.NoError(t, (&sealedStore{inner: f}).Put(ctx, credentialPrefix+"db", []byte("v")))
	odd := credentialPrefix + "odd"
	require.NoError(t, f.Store.Put(ctx, odd, []byte(sealedMagic+"not a sealed value, though it begins like one")))

	f.failGet[keyringFormatKey] = true
	_, err := (&sealedStore{inner: f}).Get(ctx, odd)
	opErr(t, err, "read value format")

	f.failGet[keyringFormatKey] = false
	require.NoError(t, f.Store.Put(ctx, keyringFormatKey, []byte("{not json")))
	_, err = (&sealedStore{inner: f}).Get(ctx, odd)
	opErr(t, err, "decode value format")
}

// A deliverer that fails leaves the typed error and adds its cause.
func TestKeyring_FailedDeliveryIsATypedError(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	key := credentialPrefix + "db"
	require.NoError(t, (&sealedStore{inner: mem, wrapper: namedWrapper(t, "tpm", 1), replica: 1}).Put(ctx, key, []byte("v")))
	before := readRecord(t, mem)

	two := &sealedStore{
		inner: mem, wrapper: namedWrapper(t, "hsm", 2), replica: 2,
		deliver: func(context.Context) ([]byte, error) { return nil, errKeyringFault },
	}
	_, err := two.Get(ctx, key)
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	require.ErrorIs(t, err, errKeyringFault)
	require.ErrorIs(t, two.Put(ctx, key, []byte("w")), ErrDataKeyUnavailable)
	assert.Equal(t, before, readRecord(t, mem))
}

// The strategy that stands for a missing key-wrap key wraps nothing, and a
// service with no format gate writes the sealed format.
func TestKeyring_Defaults(t *testing.T) {
	_, err := absentKEK{}.WrapKey(context.Background(), []byte("k"))
	require.ErrorIs(t, err, ErrDataKeyMissing)
	assert.True(t, (&CredentialService{}).sealedFormatActive())
}

// A call that ends while the store is being migrated or bound changes no
// wrapping.
func TestRewrapCredentialKey_CancelledWhileTheStoreIsBusy(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	older := namedWrapper(t, "tpm", 1)
	require.NoError(t, keyringService(t, mem, 1, WithKeyWrapper(older)).StoreCredential(ctx, "db", []byte("v1")))
	before := readRecord(t, mem)

	svc := keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "hsm", 2)), WithPreviousKeyWrapper(older))
	svc.admitMu.Lock()
	defer svc.admitMu.Unlock()
	ended, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, svc.RewrapCredentialKey(ended), context.Canceled)
	_, err := svc.CredentialKeyStatus(ended)
	require.ErrorIs(t, err, context.Canceled)
	svc.replacePreviousWrapping(ended)
	assert.Equal(t, before, readRecord(t, mem))
}

// A member that reads no key-wrap key, or is asked by a call that has ended,
// delivers nothing and removes nothing.
func TestDataKeyForMember_FaultsDeliverNothing(t *testing.T) {
	ctx := context.Background()
	f := newKeyringFaultStore()
	svc := keyringService(t, f, 1)
	require.NoError(t, svc.StoreCredential(ctx, "db", []byte("v1")))
	before := readRecord(t, f)

	f.failGet[keyringKEKKey] = true
	key, err := svc.DataKeyForMember(ctx, "two")
	opErr(t, err, "read key-wrap key")
	assert.Nil(t, key)
	f.failGet[keyringKEKKey] = false

	svc.admitMu.Lock()
	defer svc.admitMu.Unlock()
	ended, cancel := context.WithCancel(ctx)
	cancel()
	key, err = svc.DataKeyForMember(ended, "two")
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, key)
	_, err = svc.RemoveKeyWrapping(ended, 1)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, before, readRecord(t, f))
}

// sealOnlyWrapper wraps, but opens nothing it wrapped.
type sealOnlyWrapper struct{ KeyWrapper }

func (sealOnlyWrapper) UnwrapKey(context.Context, []byte) ([]byte, error) {
	return nil, errKeyringFault
}

// A delivered key whose new wrapping does not open is not written, and the
// store stays readable for the member that holds it.
func TestKeyring_DeliveredKeyIsNotKeptUnderAWrappingThatDoesNotOpen(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	one := keyringService(t, mem, 1, WithKeyWrapper(namedWrapper(t, "tpm", 1)))
	require.NoError(t, one.StoreCredential(ctx, "db", []byte("v1")))
	before := readRecord(t, mem)

	two := keyringService(t, mem, 2, WithKeyWrapper(sealOnlyWrapper{namedWrapper(t, "hsm", 2)}))
	two.SetDataKeyDeliverer(func(ctx context.Context, _ string) ([]byte, error) {
		return one.DataKeyForMember(ctx, "two")
	})
	require.ErrorIs(t, two.StoreCredential(ctx, "api", []byte("v2")), errKeyringFault)
	assert.Equal(t, before, readRecord(t, mem))
	requireCredential(t, one, "db", "v1")
}

// When neither the current wrapper nor the previous one opens this member's
// wrapping, the error names both causes.
func TestKeyring_PreviousWrapperOpensNothingEither(t *testing.T) {
	ctx := context.Background()
	mem := seal.NewMemoryBackend()
	key := credentialPrefix + "db"
	require.NoError(t, (&sealedStore{inner: mem, wrapper: namedWrapper(t, "tpm", 1), replica: 1}).Put(ctx, key, []byte("v")))

	ss := &sealedStore{
		inner: mem, replica: 1,
		wrapper: namedWrapper(t, "hsm", 2), previous: sealOnlyWrapper{namedWrapper(t, "tpm", 1)},
	}
	_, err := ss.Get(ctx, key)
	require.ErrorIs(t, err, ErrDataKeyUnavailable)
	require.ErrorIs(t, err, ErrKeyWrapStrategyMismatch)
	require.ErrorIs(t, err, errKeyringFault)
}
