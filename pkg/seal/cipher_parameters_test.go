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

package seal_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

const cipherRootKeyPath = "cipher/root-key"

// ownEncryptor is a device strategy that encrypts the data itself, so the
// barrier's epoch cipher is not in use.
type ownEncryptor struct{ *sealtest.DeviceStrategy }

func (ownEncryptor) BarrierEncryptor(context.Context, []byte) (seal.SymmetricEncrypter, error) {
	return passThrough{}, nil
}

type passThrough struct{}

func (passThrough) Encrypt(p []byte) ([]byte, error) { return p, nil }
func (passThrough) Decrypt(c []byte) ([]byte, error) { return c, nil }

// heedfulBackend refuses a read whose context has ended, as a backend that
// reads from a device or the network does.
type heedfulBackend struct{ seal.StorageBackend }

func (h heedfulBackend) Get(ctx context.Context, path string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return h.StorageBackend.Get(ctx, path)
}

// TestStorageBarrier_CipherParameters: the barrier states the cipher it
// encrypts with, the one its persisted root-key record names, and its message
// limit, and states none when it encrypts with no cipher it can name.
func TestStorageBarrier_CipherParameters(t *testing.T) {
	creds := func(t *testing.T) seal.Credentials {
		return seal.MustCredentials(t.Context(), []byte("cipher-passphrase"))
	}
	open := func(t *testing.T, store seal.StorageBackend, limit int64, strategy seal.SealingStrategy) *seal.StorageBarrier {
		t.Helper()
		b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), store,
			seal.BarrierConfig{RootKeyPath: cipherRootKeyPath, DeploymentID: 1, InvocationLimit: limit}, strategy)
		require.NoError(t, err)
		return b
	}
	device := func(t *testing.T) *sealtest.DeviceStrategy {
		t.Helper()
		d, err := sealtest.NewDeviceStrategy("test-device")
		require.NoError(t, err)
		return d
	}
	// states requires b to name the algorithm the root-key record in store
	// was written with, and limit.
	states := func(t *testing.T, b *seal.StorageBarrier, store seal.StorageBackend, limit int64) {
		t.Helper()
		blob, err := store.Get(t.Context(), cipherRootKeyPath)
		require.NoError(t, err)
		var record seal.SealedRootKey
		require.NoError(t, json.Unmarshal(blob, &record))
		algorithm, messages, ok := b.CipherParameters(t.Context())
		require.True(t, ok)
		require.True(t, algorithm.Valid())
		require.EqualValues(t, record.Algorithm, algorithm)
		require.Equal(t, limit, messages)
	}
	statesNone := func(t *testing.T, b *seal.StorageBarrier) {
		t.Helper()
		algorithm, messages, ok := b.CipherParameters(t.Context())
		require.False(t, ok)
		require.Zero(t, algorithm)
		require.Zero(t, messages)
	}

	t.Run("passphrase, open, sealed and after a restart", func(t *testing.T) {
		store := seal.NewMemoryBackend()
		b := open(t, store, 0, seal.NewDeferredSoftwareStrategy())
		statesNone(t, b) // no key yet
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		states(t, b, store, 1<<32)
		require.NoError(t, b.Seal())
		states(t, b, store, 1<<32)
		states(t, open(t, store, 0, seal.NewDeferredSoftwareStrategy()), store, 1<<32)
	})
	t.Run("a store moved from a host with another cipher, and a damaged record", func(t *testing.T) {
		store := seal.NewMemoryBackend()
		require.NoError(t, open(t, store, 0, seal.NewDeferredSoftwareStrategy()).Initialize(t.Context(), creds(t)))
		blob, err := store.Get(t.Context(), cipherRootKeyPath)
		require.NoError(t, err)
		var record seal.SealedRootKey
		require.NoError(t, json.Unmarshal(blob, &record))
		for _, other := range []seal.SymmetricAlgorithm{quicraftseal.AlgAES256GCM, quicraftseal.AlgChaCha20Poly1305} {
			record.Algorithm = other
			moved, err := json.Marshal(record)
			require.NoError(t, err)
			require.NoError(t, store.Put(t.Context(), cipherRootKeyPath, moved))
			states(t, open(t, store, 0, seal.NewDeferredSoftwareStrategy()), store, 1<<32)
		}
		b := open(t, store, 0, seal.NewDeferredSoftwareStrategy())
		require.Equal(t, seal.StrategyPassphrase, b.Status().Strategy)
		for _, damaged := range []string{"{", `{"strategy":"passphrase","algorithm":99}`} {
			require.NoError(t, store.Put(t.Context(), cipherRootKeyPath, []byte(damaged)))
			statesNone(t, b)
		}
		// Well-formed records an import refuses, and no unseal could open.
		for name, damage := range map[string]func(*seal.SealedRootKey){
			"no epoch":          func(r *seal.SealedRootKey) { r.Epoch = 0 },
			"no salt":           func(r *seal.SealedRootKey) { r.Salt = nil },
			"a short salt":      func(r *seal.SealedRootKey) { r.Salt = r.Salt[:16] },
			"no known epochs":   func(r *seal.SealedRootKey) { r.KnownEpochs = nil },
			"the epoch unknown": func(r *seal.SealedRootKey) { r.KnownEpochs = []uint64{r.Epoch + 1} },
		} {
			t.Run(name, func(t *testing.T) {
				damaged := record
				damage(&damaged)
				blob, err := json.Marshal(damaged)
				require.NoError(t, err)
				require.NoError(t, store.Put(t.Context(), cipherRootKeyPath, blob))
				statesNone(t, b)
				require.ErrorIs(t, open(t, seal.NewMemoryBackend(), 0, seal.NewDeferredSoftwareStrategy()).
					ImportSealedBlob(t.Context(), blob), seal.ErrImportSealedBlobInvalid)
			})
		}
		require.NoError(t, store.Delete(t.Context(), cipherRootKeyPath))
		statesNone(t, b)
	})
	t.Run("sealed, read under the caller's context", func(t *testing.T) {
		store := heedfulBackend{seal.NewMemoryBackend()}
		b := open(t, store, 0, seal.NewDeferredSoftwareStrategy())
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		require.NoError(t, b.Seal())
		states(t, b, store, 1<<32)
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, ok := b.CipherParameters(ended)
		require.False(t, ok)
	})
	t.Run("a configured message limit", func(t *testing.T) {
		store := seal.NewMemoryBackend()
		b := open(t, store, 1<<20, seal.NewDeferredSoftwareStrategy())
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		states(t, b, store, 1<<20)
	})
	t.Run("messages not counted", func(t *testing.T) {
		store := seal.NewMemoryBackend()
		b := open(t, store, -1, seal.NewDeferredSoftwareStrategy())
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		states(t, b, store, -1)
	})
	t.Run("none encrypts nothing", func(t *testing.T) {
		b := open(t, seal.NewMemoryBackend(), 0, seal.NewNoneStrategy())
		require.NoError(t, b.Initialize(t.Context(), seal.Credentials{}))
		statesNone(t, b)
		require.NoError(t, b.Seal())
		statesNone(t, b)
	})
	t.Run("a device that only wraps the key", func(t *testing.T) {
		store := seal.NewMemoryBackend()
		b := open(t, store, 0, device(t))
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		states(t, b, store, 1<<32)
		require.NoError(t, b.Seal())
		statesNone(t, b) // which encryptor it brings is known once it opens
	})
	t.Run("a device that encrypts the data", func(t *testing.T) {
		b := open(t, seal.NewMemoryBackend(), 0, ownEncryptor{device(t)})
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		statesNone(t, b)
	})
}
