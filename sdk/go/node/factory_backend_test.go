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

package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

func memoryFactory(string, filesys.FS) (storage.Storage, error) { return memory.NewStorage(), nil }

// TestCreateNodeStorage_FactoryDelegatingToNewLocalStorage_Opens: a composer's
// factory that opens its store through lifecycle.NewLocalStorage boots; the
// factory path holds no data-directory lock the delegate would wait on.
func TestCreateNodeStorage_FactoryDelegatingToNewLocalStorage_Opens(t *testing.T) {
	dataDir := t.TempDir()
	factory := func(dir string, _ filesys.FS) (storage.Storage, error) {
		return lifecycle.NewLocalStorage(database.BackendPebble, dir, nil, qrdbconfig.StorageConfig{})
	}
	type result struct {
		stg storage.Storage
		err error
	}
	done := make(chan result, 1)
	go func() {
		stg, _, err := createNodeStorage(factory, database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
		done <- result{stg, err}
	}()
	select {
	case r := <-done:
		require.NoError(t, r.err)
		require.NoError(t, r.stg.Set([]byte("k"), []byte("v")))
		require.NoError(t, r.stg.Close())
	case <-time.After(30 * time.Second):
		t.Fatal("createNodeStorage did not return: a factory that opens through lifecycle.NewLocalStorage waits on the data-directory lock")
	}
}

// TestCreateNodeStorage_MemoryFactoryWithDurableBackend_Refused: a factory
// that returns a memory store while storage.backend names a durable backend
// (pebble by default) is refused, so the node never binds its credentials
// to a store that loses them at exit; the data directory is left empty.
func TestCreateNodeStorage_MemoryFactoryWithDurableBackend_Refused(t *testing.T) {
	for _, configured := range []database.BackendType{"", database.BackendPebble, database.BackendFile, database.BackendObjstore} {
		dataDir := t.TempDir()
		stg, _, err := createNodeStorage(memoryFactory, configured, dataDir, nil, qrdbconfig.StorageConfig{})
		require.Nil(t, stg)
		var fe *nodestore.FactoryBackendError
		require.True(t, errors.As(err, &fe), "backend %q: err = %v (%T), want *nodestore.FactoryBackendError", configured, err, err)
		require.Equal(t, database.BackendMemory, fe.Opened)
		require.Equal(t, effectiveNodeBackend(configured), fe.Configured)
		entries, err := os.ReadDir(dataDir)
		require.NoError(t, err)
		require.Empty(t, entries, "backend %q: the refused factory open left files in the data directory", configured)
	}

	// A memory factory under storage.backend "memory" opens.
	stg, _, err := createNodeStorage(memoryFactory, database.BackendMemory, t.TempDir(), nil, qrdbconfig.StorageConfig{})
	require.NoError(t, err)
	require.NoError(t, stg.Close())
}

// TestNewStandaloneNode_MemoryFactoryDefaultBackend_Refused: the same refusal
// on the SDK's direct boot, with storage.backend left to its pebble default:
// the boot fails before any service binds, with no client.
func TestNewStandaloneNode_MemoryFactoryDefaultBackend_Refused(t *testing.T) {
	dataDir := t.TempDir()
	n, err := NewStandaloneNode(context.Background(), unsealedStandaloneConfig(dataDir, ""), nil, WithStorageFactory(memoryFactory))
	if n != nil {
		_ = n.Close()
	}
	var fe *nodestore.FactoryBackendError
	require.True(t, errors.As(err, &fe), "err = %v (%T), want *nodestore.FactoryBackendError", err, err)
	require.Equal(t, database.BackendMemory, fe.Opened)
	require.Equal(t, database.BackendPebble, fe.Configured)
}

// opaqueStorage hides the concrete type of the store it wraps, as a
// composer's own storage does.
type opaqueStorage struct{ storage.Storage }

// TestCreateNodeStorage_FactoryWritingOtherRoot_RefusedAndRestored: a factory
// whose store type names no backend, but which wrote into another backend's
// root, is refused by the rescan after it ran; the root it created is
// removed, so the configured store still opens with its data.
func TestCreateNodeStorage_FactoryWritingOtherRoot_Refused(t *testing.T) {
	dataDir := t.TempDir()
	writePebbleNodeStore(t, dataDir)
	factory := func(dir string, _ filesys.FS) (storage.Storage, error) {
		if err := os.MkdirAll(filepath.Join(dir, "file"), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(dir, "file", "segment"), []byte("x"), 0o600); err != nil {
			return nil, err
		}
		return opaqueStorage{memory.NewStorage()}, nil
	}
	stg, _, err := createNodeStorage(factory, database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
	require.Nil(t, stg)
	var mm *lifecycle.StoreBackendMismatchError
	require.True(t, errors.As(err, &mm), "err = %v (%T), want *lifecycle.StoreBackendMismatchError", err, err)
	require.Equal(t, database.BackendFile, mm.Found)
	require.Equal(t, database.BackendPebble, mm.Configured)
	// The refusal removes nothing: the factory ran without the lock, so
	// what it wrote can as well be another opener's store.
	_, statErr := os.Stat(filepath.Join(dataDir, "file", "segment"))
	require.NoError(t, statErr, "the refusal removed a path under the data directory")
	_, statErr = os.Stat(filepath.Join(dataDir, "pebble"))
	require.NoError(t, statErr, "the refusal removed the pebble store")
}

// writePebbleNodeStore writes one key into a Pebble node store at dataDir.
// It has no build constraint, so every tag set compiles the tests using it.
func writePebbleNodeStore(t *testing.T, dataDir string) {
	t.Helper()
	stg, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
	require.NoError(t, err)
	require.NoError(t, stg.Set([]byte("s1-key"), []byte("s1-value")))
	require.NoError(t, stg.Close())
}

// A factory refused after it ran never deletes a store another opener
// created meanwhile: the factory runs without the data-directory lock, so
// a second opener can create and write the Pebble store while it is paused.
func TestCreateNodeStorage_FailedFactory_KeepsAnotherOpenersStore(t *testing.T) {
	dataDir := t.TempDir()
	started := make(chan struct{})
	release := make(chan struct{})
	boom := errors.New("factory failed")
	factory := func(string, filesys.FS) (storage.Storage, error) {
		close(started)
		<-release
		return nil, boom
	}
	done := make(chan error, 1)
	go func() {
		stg, _, err := createNodeStorage(factory, database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
		if stg != nil {
			_ = stg.Close()
		}
		done <- err
	}()
	<-started
	writePebbleNodeStore(t, dataDir)
	close(release)
	require.ErrorIs(t, <-done, boom)

	_, err := os.Stat(filepath.Join(dataDir, nodestore.LockName))
	require.NoError(t, err, "the failed factory removed the lock file another opener holds")
	reopened, err := lifecycle.NewLocalStorage(database.BackendPebble, dataDir, nil, qrdbconfig.StorageConfig{})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	got, err := reopened.Get([]byte("s1-key"))
	require.NoError(t, err, "the failed factory deleted another opener's write")
	require.Equal(t, []byte("s1-value"), got)
}

// TestUnseal_RefusedBoot_ResealsBarrier: an Unseal whose boot is refused
// seals the barrier it unsealed again, so the keys are not left in memory
// with no data plane, and a retry with wrong credentials is refused by the
// barrier instead of reaching the boot.
func TestUnseal_RefusedBoot_ResealsBarrier(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)
	cfg.Storage.Backend = string(database.BackendPebble)
	n1, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte("s1-passphrase")))
	require.NoError(t, err)
	require.NoError(t, n1.KVService().Put(ctx, "s1-key", []byte("s1-value")))
	require.NoError(t, n1.Close())

	cfg.Storage.Backend = string(database.BackendFile)
	n2, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	defer func() { _ = n2.Close() }()
	require.True(t, n2.IsSealed())

	err = n2.Unseal(ctx, seal.MustCredentials(ctx, []byte("s1-passphrase")))
	var mm *lifecycle.StoreBackendMismatchError
	require.True(t, errors.As(err, &mm), "Unseal err = %v (%T), want *lifecycle.StoreBackendMismatchError", err, err)
	require.True(t, n2.IsSealed(), "a refused boot left the barrier unsealed")
	require.Nil(t, n2.Client())

	err = n2.Unseal(ctx, seal.MustCredentials(ctx, []byte("wrong-passphrase")))
	var ue *UnsealError
	require.True(t, errors.As(err, &ue), "Unseal with wrong credentials err = %v (%T), want *UnsealError", err, err)
	require.False(t, errors.As(err, &mm), "Unseal with wrong credentials reached the boot")
	require.True(t, n2.IsSealed())
	require.Nil(t, n2.Client())
}

// A standalone boot that fails after its services were built leaves the node
// sealed and hands out the sealed-window services again, not the stopped ones.
func TestUnseal_LateBootFailure_RestoresSealedWindowServices(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)
	n1, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte("s1-passphrase")))
	require.NoError(t, err)
	require.NoError(t, n1.Close())

	// Parsed only when the client and server are wired, after the services
	// are built and stored.
	cfg.Auth.RevocationCacheTTL = "not-a-duration"
	n2, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	defer func() { _ = n2.Close() }()
	require.True(t, n2.IsSealed())
	sealedWindow := n2.Services()
	require.NotNil(t, sealedWindow)

	for range 2 {
		err = n2.Unseal(ctx, seal.MustCredentials(ctx, []byte("s1-passphrase")))
		var we *AuthMiddlewareWiringError
		require.True(t, errors.As(err, &we), "Unseal err = %v (%T), want *AuthMiddlewareWiringError", err, err)
		require.True(t, n2.IsSealed(), "a failed boot left the node unsealed")
		require.Same(t, sealedWindow, n2.Services(), "a failed boot left its stopped services published")
		require.Nil(t, n2.Client())
	}
}
