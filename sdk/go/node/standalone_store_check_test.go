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
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/nodestore"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

func dataDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// A seal-disabled boot over a data directory holding another backend's
// node store is refused before the backup destination is opened and before
// the run mode is claimed: the refused upgrade creates no backup repository
// and leaves the data directory as it was.
func TestNewStandaloneNode_BackendMismatch_TouchesNeitherBackupNorDataDir(t *testing.T) {
	dataDir := t.TempDir()
	writePebbleNodeStore(t, dataDir)
	before := dataDirNames(t, dataDir)

	cfg := unsealedStandaloneConfig(dataDir, string(database.BackendFile))
	destination := filepath.Join(t.TempDir(), "repo")
	cfg.Backup.Destination = localDestination(destination)

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	if n != nil {
		_ = n.Close()
	}
	var mm *lifecycle.StoreBackendMismatchError
	require.True(t, errors.As(err, &mm), "err = %v (%T), want *lifecycle.StoreBackendMismatchError", err, err)
	var sce *StorageCreateError
	require.True(t, errors.As(err, &sce), "err = %v (%T), want *StorageCreateError", err, err)
	require.Equal(t, database.BackendPebble, mm.Found)
	require.Equal(t, database.BackendFile, mm.Configured)

	_, statErr := os.Stat(destination)
	require.True(t, errors.Is(statErr, os.ErrNotExist), "backup destination after the refusal: stat = %v, want not exist", statErr)
	require.Equal(t, before, dataDirNames(t, dataDir), "the refused boot changed the data directory")
}

// With the backends matching, the same boot opens the backup destination
// and the store: the early check refuses only the mismatch.
func TestNewStandaloneNode_BackendMatch_BootsWithBackupDestination(t *testing.T) {
	dataDir := t.TempDir()
	writePebbleNodeStore(t, dataDir)
	cfg := unsealedStandaloneConfig(dataDir, string(database.BackendPebble))
	cfg.Backup.Destination = localDestination(filepath.Join(t.TempDir(), "repo"))

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.NoError(t, n.Close())
}

// A configuration error is still reported before any side effect.
func TestCheckStandaloneNodeStore_ConfigError(t *testing.T) {
	cfg := unsealedStandaloneConfig("", string(database.BackendPebble))
	var ce *ConfigError
	require.ErrorAs(t, checkStandaloneNodeStore(cfg), &ce)
	require.NoError(t, checkStandaloneNodeStore(unsealedStandaloneConfig("", string(database.BackendMemory))))
}

// P0 #2 at the node: a composer's storage factory that returns a wrapped
// store the node cannot name (here a memory store behind a wrapper, while
// storage.backend is pebble) proves no durability, so the booted node keeps
// its credential records under the seal barrier and never moves them onto
// that store. The control boot, a proven pebble store, puts them on the
// data plane, so the assertion tells the two apart.
func TestNewStandaloneNode_UnprovenFactoryStore_CredentialsStayUnderTheSealBarrier(t *testing.T) {
	const passphrase = "p0-2-passphrase"
	cases := []struct {
		name          string
		factory       bool
		wantInBarrier bool
	}{
		{name: "wrapped factory store, backend unknown", factory: true, wantInBarrier: true},
		{name: "proven pebble store", factory: false, wantInBarrier: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := sealedStandaloneConfig(t, t.TempDir())
			cfg.Storage.Backend = string(database.BackendPebble)
			opts := []NodeOption{WithSealPassphrase([]byte(passphrase))}
			var wrapped *opaqueStorage
			if tc.factory {
				opts = append(opts, WithStorageFactory(func(string, filesys.FS) (storage.Storage, error) {
					wrapped = &opaqueStorage{Storage: memory.NewStorage()}
					return wrapped, nil
				}))
			}
			n, err := NewStandaloneNode(ctx, cfg, nil, opts...)
			require.NoError(t, err)
			defer func() { _ = n.Close() }()
			require.False(t, n.IsSealed(), "the test needs an auto-unsealed node")
			if tc.factory {
				require.NotNil(t, wrapped, "the storage factory was not called")
			}
			barrier := n.barrier.Load()
			require.NotNil(t, barrier)
			require.NotNil(t, n.credCoreSvc)

			require.NoError(t, n.credCoreSvc.StoreCredential(ctx, "db-password", []byte("v1-secret")))

			keys, err := barrier.List(ctx, "")
			require.NoError(t, err)
			inBarrier := slices.ContainsFunc(keys, func(k string) bool { return strings.Contains(k, "db-password") })
			require.Equal(t, tc.wantInBarrier, inBarrier, "credential record in the seal barrier = %v; keys %v", inBarrier, keys)

			buf, err := n.credCoreSvc.RetrieveCredentialBuffer(ctx, "db-password")
			require.NoError(t, err)
			buf.Destroy()
		})
	}
}

// A factory's Pebble store that NewFromDB wraps over pebble's in-memory file
// system is Pebble by type only: a credential the node stores survives a
// restart, because it is never moved off the seal barrier into the volatile
// database (Codex P0 on #1980).
func TestNewStandaloneNode_InMemoryPebbleFactory_CredentialSurvivesRestart(t *testing.T) {
	const passphrase = "p0-mem-pebble-passphrase"
	ctx := context.Background()
	cfg := sealedStandaloneConfig(t, t.TempDir())
	cfg.Storage.Backend = string(database.BackendPebble)
	boot := func() *Node {
		t.Helper()
		n, err := NewStandaloneNode(ctx, cfg, nil,
			WithSealPassphrase([]byte(passphrase)),
			WithStorageFactory(func(string, filesys.FS) (storage.Storage, error) {
				db, err := pebble.Open("", &pebble.Options{FS: vfs.NewMem()})
				if err != nil {
					return nil, err
				}
				return pebbleStorage.NewFromDB(db, true), nil
			}))
		require.NoError(t, err)
		require.False(t, n.IsSealed(), "the test needs an auto-unsealed node")
		return n
	}

	n1 := boot()
	require.NoError(t, n1.credCoreSvc.StoreCredential(ctx, "db-password", []byte("v1-secret")))
	require.NoError(t, n1.Close())

	n2 := boot()
	defer func() { _ = n2.Close() }()
	buf, err := n2.credCoreSvc.RetrieveCredentialBuffer(ctx, "db-password")
	require.NoError(t, err, "the credential did not survive a restart over an in-memory Pebble factory store")
	buf.Destroy()
}

// A sealed node whose factory store held its credentials, and whose factory
// now wraps that same durable Pebble store in a type the node cannot name,
// keeps the data plane as its credential store: the credentials it holds stay
// visible and a new one lands beside them, not in the seal barrier (Codex P1
// #2 on #1980).
func TestNewStandaloneNode_UnprovenFactoryStoreHoldingCredentials_KeepsTheBinding(t *testing.T) {
	const passphrase = "p1-2-passphrase"
	ctx := context.Background()
	cfg := sealedStandaloneConfig(t, t.TempDir())
	cfg.Storage.Backend = string(database.BackendPebble)
	// The factory keeps its store outside the data directory, where the
	// node's root check cannot see it: an unproven store over the data
	// directory's own store is refused instead.
	storeDir := t.TempDir()
	boot := func(wrap bool) *Node {
		t.Helper()
		n, err := NewStandaloneNode(ctx, cfg, nil,
			WithSealPassphrase([]byte(passphrase)),
			WithStorageFactory(func(string, filesys.FS) (storage.Storage, error) {
				stg, err := lifecycle.NewLocalStorage(database.BackendPebble, storeDir, nil, qrdbconfig.StorageConfig{})
				if err != nil || !wrap {
					return stg, err
				}
				return &opaqueStorage{Storage: stg}, nil
			}))
		require.NoError(t, err)
		require.False(t, n.IsSealed(), "the test needs an auto-unsealed node")
		return n
	}
	inBarrier := func(n *Node, name string) bool {
		t.Helper()
		keys, err := n.barrier.Load().List(ctx, "")
		require.NoError(t, err)
		return slices.ContainsFunc(keys, func(k string) bool { return strings.Contains(k, name) })
	}

	n1 := boot(false)
	require.NoError(t, n1.credCoreSvc.StoreCredential(ctx, "db-password", []byte("v1-secret")))
	require.False(t, inBarrier(n1, "db-password"), "a proven Pebble factory store holds the credentials")
	require.NoError(t, n1.Close())

	n2 := boot(true)
	defer func() { _ = n2.Close() }()
	buf, err := n2.credCoreSvc.RetrieveCredentialBuffer(ctx, "db-password")
	require.NoError(t, err, "the credential the factory store holds is hidden once the factory wraps it")
	buf.Destroy()
	require.NoError(t, n2.credCoreSvc.StoreCredential(ctx, "api-token", []byte("v1-token")))
	require.False(t, inBarrier(n2, "api-token"), "a new credential went to the seal barrier, not the store holding the others")
}

// unwrapping is a factory store wrapper that names the store it wraps.
type unwrapping struct{ storage.Storage }

func (u unwrapping) Unwrap() storage.Storage { return u.Storage }

// A storage factory's store whose backend nothing proves is refused over a
// data directory that already holds a store of the configured backend; a
// wrapper that names the store it wraps is proven through it (Codex P1 #3 on
// #1980).
func TestNewStandaloneNode_UnprovenFactoryStoreOverExistingStore_Refused(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)
	cfg.Storage.Backend = string(database.BackendPebble)
	n1, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte("p1-3-passphrase")))
	require.NoError(t, err)
	require.NoError(t, n1.KVService().Put(ctx, "p1-3-key", []byte("p1-3-value")))
	require.NoError(t, n1.Close())

	t.Run("opaque wrapper is unproven", func(t *testing.T) {
		n, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte("p1-3-passphrase")),
			WithStorageFactory(func(string, filesys.FS) (storage.Storage, error) {
				return &opaqueStorage{Storage: memory.NewStorage()}, nil
			}))
		var ue *nodestore.UnprovenFactoryStoreError
		require.True(t, errors.As(err, &ue), "NewStandaloneNode = %v, %v (%T); want *nodestore.UnprovenFactoryStoreError", n, err, err)
		require.Equal(t, database.BackendPebble, ue.Configured)
		require.Nil(t, n)
	})
	t.Run("unwrapping wrapper is proven", func(t *testing.T) {
		n, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte("p1-3-passphrase")),
			WithStorageFactory(func(string, filesys.FS) (storage.Storage, error) {
				return unwrapping{memory.NewStorage()}, nil
			}))
		var fe *nodestore.FactoryBackendError
		require.True(t, errors.As(err, &fe), "NewStandaloneNode = %v, %v (%T); want *nodestore.FactoryBackendError", n, err, err)
		require.Equal(t, database.BackendMemory, fe.Opened)
		require.Nil(t, n)
	})
}
