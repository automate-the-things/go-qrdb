// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2/objstorage/remote"
	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// objstoreLSMValue is the distinctive value the round trips write under key
// i. The values differ per key and share no four-byte run with the keys, so
// the SSTable's Snappy compression stores the first one as a literal and the
// SSTable bytes on the shared store can be searched for it.
func objstoreLSMValue(i int) string { return fmt.Sprintf("PLAINTEXT_SENTINEL_VALUE#%03d", i) }

const objstoreLSMPassphrase = "objstore-lsm-at-rest-passphrase"

// newObjstoreLSMBarrier builds an initialized barrier over an in-memory
// backend, unsealed unless sealed is set (the local_test.go newUnsealedBarrier
// shape; that file is package lifecycle_test).
func newObjstoreLSMBarrier(t *testing.T, sealed bool) *seal.StorageBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(objstoreLSMPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	barrier, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)),
		seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "objstore-lsm-root-key", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(objstoreLSMPassphrase))
	if err := barrier.Initialize(ctx, creds); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	switch {
	case sealed && !barrier.IsSealed():
		if err := barrier.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
	case !sealed && barrier.IsSealed():
		if err := barrier.Unseal(ctx, creds); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
	}
	if barrier.IsSealed() != sealed {
		t.Fatalf("barrier sealed = %v, want %v", barrier.IsSealed(), sealed)
	}
	return barrier
}

func objstoreLSMKey(i int) []byte { return []byte(fmt.Sprintf("objstore-lsm-key-%03d", i)) }

// roundTripObjstoreLSM opens the LSM store, writes and flushes 50 keys, closes
// it, reopens it on the same data dir and reads every key back. It returns
// the concatenated bytes of every SSTable on the shared store.
func roundTripObjstoreLSM(t *testing.T, dataDir string, enc *atrest.Encryptor) (sharedTables, cacheFiles []byte) {
	t.Helper()
	const n = 50
	stg, err := newObjstoreLSMStorage(dataDir, enc, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("newObjstoreLSMStorage: %v", err)
	}
	for i := 0; i < n; i++ {
		if err := stg.Set(objstoreLSMKey(i), []byte(objstoreLSMValue(i))); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	if err := stg.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := newObjstoreLSMStorage(dataDir, enc, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for i := 0; i < n; i++ {
		got, err := reopened.Get(objstoreLSMKey(i))
		if err != nil {
			t.Fatalf("Get %d after reopen: %v", i, err)
		}
		if string(got) != objstoreLSMValue(i) {
			t.Fatalf("Get %d after reopen = %q, want %q", i, got, objstoreLSMValue(i))
		}
	}

	if _, err := os.Stat(filepath.Join(dataDir, objstoreLSMDir, "QRDB-CREATORID")); err != nil {
		t.Fatalf("QRDB-CREATORID in the local Pebble dir: %v", err)
	}
	var tables bytes.Buffer
	sharedDir := filepath.Join(dataDir, "objstore", objstoreLSMPrefix)
	root, err := os.OpenRoot(sharedDir)
	if err != nil {
		t.Fatalf("OpenRoot: %v", err)
	}
	defer func() { _ = root.Close() }()
	walkErr := fs.WalkDir(root.FS(), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".sst") {
			return nil
		}
		raw, err := root.ReadFile(path)
		if err != nil {
			return err
		}
		tables.Write(raw)
		tables.WriteByte(0)
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walk %s: %v", sharedDir, walkErr)
	}
	if tables.Len() == 0 {
		t.Fatalf("no .sst object under %s; the flush did not reach the shared store", sharedDir)
	}

	cacheDir := filepath.Join(dataDir, objstoreLSMCacheDir)
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		t.Fatalf("read the local object cache %s: %v", cacheDir, err)
	}
	var cached bytes.Buffer
	for _, e := range entries {
		raw, err := os.ReadFile(filepath.Join(cacheDir, e.Name()))
		if err != nil {
			t.Fatalf("read cache file %s: %v", e.Name(), err)
		}
		cached.Write(raw)
		cached.WriteByte(0)
	}
	if len(entries) == 0 {
		t.Fatalf("no file in the local object cache %s after the reopen read-back", cacheDir)
	}
	return tables.Bytes(), cached.Bytes()
}

func TestObjstoreLSM_PlaintextRoundTrip(t *testing.T) {
	tables, cached := roundTripObjstoreLSM(t, t.TempDir(), atrest.New(nil))
	if !bytes.Contains(tables, []byte(objstoreLSMValue(0))) {
		t.Fatal("plaintext SSTables on the shared store do not hold the written value")
	}
	if !bytes.Contains(cached, []byte(objstoreLSMValue(0))) {
		t.Fatal("plaintext SSTables in the local object cache do not hold the written value")
	}
}

func TestObjstoreLSM_EncryptedRoundTrip(t *testing.T) {
	enc := atrest.New(newObjstoreLSMBarrier(t, false))
	tables, cached := roundTripObjstoreLSM(t, t.TempDir(), enc)
	if bytes.Contains(tables, []byte(objstoreLSMValue(0))) {
		t.Fatal("SSTables on the shared store hold the plaintext value; the barrier did not encrypt them")
	}
	if bytes.Contains(cached, []byte(objstoreLSMValue(0))) {
		t.Fatal("the local object cache holds the plaintext value; it must hold only sealed objects")
	}
}

func TestObjstoreLSM_SealedBarrierRefused(t *testing.T) {
	dataDir := t.TempDir()
	enc := atrest.New(newObjstoreLSMBarrier(t, true))
	_, err := newObjstoreLSMStorage(dataDir, enc, qrdbconfig.StorageConfig{})
	var sealedErr *ObjstoreBarrierSealedError
	if !errors.As(err, &sealedErr) {
		t.Fatalf("err = %v; want *ObjstoreBarrierSealedError", err)
	}
	for _, dir := range []string{objstoreLSMDir, objstoreLSMCacheDir, "objstore"} {
		if _, err := os.Stat(filepath.Join(dataDir, dir)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s after a sealed refusal: stat err = %v; want it absent", dir, err)
		}
	}
}

func TestObjstoreLSM_FlatStoreRefused(t *testing.T) {
	dataDir := t.TempDir()
	if _, err := objstore.New("local", map[string]string{"path": filepath.Join(dataDir, "objstore")}); err != nil {
		t.Fatalf("flat New: %v", err)
	}
	_, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	var mismatch *objstore.FormatVersionMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("err = %v; want *objstore.FormatVersionMismatchError", err)
	}
	if mismatch.Found != "2" {
		t.Fatalf("Found = %q; want \"2\"", mismatch.Found)
	}
}

func TestObjstoreLSM_ArchiveTierRefused(t *testing.T) {
	cfg := qrdbconfig.StorageConfig{}
	cfg.Objstore.Provider = "glacier"
	_, err := newObjstoreLSMStorage(t.TempDir(), atrest.New(nil), cfg)
	var archive *objstore.ArchiveTierUnsupportedError
	if !errors.As(err, &archive) {
		t.Fatalf("err = %v; want *objstore.ArchiveTierUnsupportedError", err)
	}
}

// TestObjstoreLSM_CloseReleasesTheCache pins that the returned storage's
// Close closes the local object cache too: a second open over the same
// data dir takes the cache directory's lock only if the first released it.
func TestObjstoreLSM_CloseReleasesTheCache(t *testing.T) {
	dataDir := t.TempDir()
	stg, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	reopened, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened Close: %v", err)
	}
}

// TestObjstoreLSM_PebbleOpenFailureReleasesTheCache pins that a Pebble open
// failure after the cache is built closes the cache: its directory is left
// unlocked for the next open.
func TestObjstoreLSM_PebbleOpenFailureReleasesTheCache(t *testing.T) {
	dataDir := t.TempDir()
	// A regular file where Pebble's directory belongs fails pebble.New.
	if err := os.WriteFile(filepath.Join(dataDir, objstoreLSMDir), []byte("not a dir"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{}); err == nil {
		t.Fatal("open over a file at the Pebble dir succeeded; want an error")
	}
	// The inner storage is never called: only the directory lock is probed.
	cache, err := objstore.NewCachedRemote(struct{ remote.Storage }{}, filepath.Join(dataDir, objstoreLSMCacheDir))
	if err != nil {
		t.Fatalf("cache dir still locked after a failed open: %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("cache Close: %v", err)
	}
}

// TestObjstoreLSM_NodeStoreRefusesADatabaseOpen pins the node's owner claim
// on its segment-layout store: a database engine opened onto the node
// store's path is refused while the node holds it, and the claim is released
// on Close so the node store reopens.
func TestObjstoreLSM_NodeStoreRefusesADatabaseOpen(t *testing.T) {
	dataDir := t.TempDir()
	stg, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	provider, settings := resolveObjstoreSettings(qrdbconfig.StorageConfig{}.Objstore, dataDir)
	db, err := objstore.New(provider, settings, objstore.WithOwner("database"))
	var inUse *objstore.NamespaceInUseError
	if !errors.As(err, &inUse) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("database open on the node store = %v, want *objstore.NamespaceInUseError", err)
	}
	if inUse.Held != objstore.NodeStoreOwner {
		t.Fatalf("held by %q, want %q", inUse.Held, objstore.NodeStoreOwner)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened: %v", err)
	}
}

// closeCountingStore is a go-objstore store that counts its Close calls and
// passes each to the store it wraps.
type closeCountingStore struct {
	objcommon.Storage
	closes int
}

func (s *closeCountingStore) Close() error {
	s.closes++
	return objstore.CloseStore(s.Storage)
}

// TestObjstoreLSM_ClaimFailureClosesTheStore: a node open on a store in the
// LSM format whose owner marker names another owner fails on the namespace
// claim, and closes the store it opened, once.
func TestObjstoreLSM_ClaimFailureClosesTheStore(t *testing.T) {
	dataDir := t.TempDir()
	first, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close first: %v", err)
	}
	provider, settings := resolveObjstoreSettings(qrdbconfig.StorageConfig{}.Objstore, dataDir)
	raw, err := objstore.OpenStore(provider, settings)
	if err != nil {
		t.Fatalf("raw open: %v", err)
	}
	if err := raw.Put("qrdb-objstore-owner", strings.NewReader("database")); err != nil {
		t.Fatalf("write owner marker: %v", err)
	}
	if err := objstore.CloseStore(raw); err != nil {
		t.Fatalf("Close raw: %v", err)
	}
	var opened *closeCountingStore
	openStore := openObjstoreProvider
	openObjstoreProvider = func(provider string, settings map[string]string, opts ...objstore.Option) (objcommon.Storage, error) {
		store, err := openStore(provider, settings, opts...)
		if err != nil {
			return nil, err
		}
		opened = &closeCountingStore{Storage: store}
		return opened, nil
	}
	t.Cleanup(func() { openObjstoreProvider = openStore })

	second, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	var owned *objstore.NamespaceOwnedError
	if !errors.As(err, &owned) {
		if second != nil {
			_ = second.Close()
		}
		t.Fatalf("second open = %v, want *objstore.NamespaceOwnedError", err)
	}
	if opened == nil {
		t.Fatal("second open did not open a store")
	}
	if opened.closes != 1 {
		t.Fatalf("store closed %d times, want 1", opened.closes)
	}
}

// TestObjstoreLSM_CloseClosesTheStore: a store opened and closed releases
// the provider client it opened, once, even when closed twice, so each
// reopen of a tenant home does not leak one.
func TestObjstoreLSM_CloseClosesTheStore(t *testing.T) {
	dataDir := t.TempDir()
	var opened []*closeCountingStore
	openStore := openObjstoreProvider
	openObjstoreProvider = func(provider string, settings map[string]string, opts ...objstore.Option) (objcommon.Storage, error) {
		store, err := openStore(provider, settings, opts...)
		if err != nil {
			return nil, err
		}
		c := &closeCountingStore{Storage: store}
		opened = append(opened, c)
		return c, nil
	}
	t.Cleanup(func() { openObjstoreProvider = openStore })

	for range 2 {
		stg, err := openObjstoreLSM(objstoreLSMLayout{prefix: "tenant-homes/t1", localDir: dataDir, providerDir: dataDir}, atrest.New(nil), qrdbconfig.StorageConfig{})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		if err := stg.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := stg.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	}
	if len(opened) != 2 {
		t.Fatalf("opened %d stores, want 2", len(opened))
	}
	for i, c := range opened {
		if c.closes != 1 {
			t.Fatalf("store %d closed %d times, want 1", i, c.closes)
		}
	}
}

// TestObjstoreLSM_ConcurrentCloseReleasesOnce closes one node store from two
// goroutines: the namespace claim is released exactly once, without a race,
// and the namespace reopens afterwards.
func TestObjstoreLSM_ConcurrentCloseReleasesOnce(t *testing.T) {
	dataDir := t.TempDir()
	stg, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	start := make(chan struct{})
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			errs <- stg.Close()
		}()
	}
	close(start)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent Close: %v", err)
		}
	}
	reopened, err := newObjstoreLSMStorage(dataDir, atrest.New(nil), qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("reopen after concurrent Close: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened: %v", err)
	}
}
