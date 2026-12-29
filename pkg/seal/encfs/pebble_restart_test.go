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

package encfs_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/encfs"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// restartTestPassphrase is the shared passphrase used to auto-unseal the
// barrier across both simulated boots in TestPebble_SurvivesRestart.
var restartTestPassphrase = []byte("correct horse battery staple")

// bootBarrier constructs a *seal.StorageBarrier the same way
// buildNodeSealSubsystem does in production: a fresh *pebblestore.PebbleStorage
// rooted at sealDir backs the root-key blob, wrapped by
// seal.NewStorageAdapter, sealed with the deferred (credentials-at-unseal)
// passphrase strategy. The returned *pebblestore.PebbleStorage is the
// caller's to Close, mirroring the fact that the seal store outlives any
// single StorageBarrier value in the real boot sequence.
func bootBarrier(t *testing.T, sealDir string) (*seal.StorageBarrier, *pebblestore.PebbleStorage) {
	t.Helper()

	// SyncWrites mirrors the production fix in buildNodeSealSubsystem /
	// initSealSubsystem: the seal store is the sole persisted copy of the
	// root-key blob and is NOT protected by Raft's replicated WAL, so its
	// writes must be durable on their own.
	sealCfg := pebblestore.DefaultConfig(sealDir)
	sealCfg.SyncWrites = true
	sealStore, err := pebblestore.New(sealCfg)
	if err != nil {
		t.Fatalf("pebblestore.New(seal): %v", err)
	}

	sealBackend := seal.NewStorageAdapter(sealStore)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	barrier, err := seal.NewStorageBarrier(logger, sealBackend, seal.BarrierConfig{
		RootKeyPath: "root-key",
	}, seal.NewDeferredSoftwareStrategy())
	if err != nil {
		_ = sealStore.Close()
		t.Fatalf("NewStorageBarrier: %v", err)
	}

	ctx := context.Background()
	creds := seal.MustCredentials(context.Background(), bytes.Clone(restartTestPassphrase)) // MustCredentials wipes its argument

	// Mirror attemptAutoUnseal: try Initialize first (first boot), fall back
	// to Unseal when the root key is already persisted (every later boot).
	if err := barrier.Initialize(ctx, creds); err != nil {
		if err != seal.ErrAlreadyInitialized {
			_ = sealStore.Close()
			t.Fatalf("Initialize: %v", err)
		}
		if err := barrier.Unseal(ctx, creds); err != nil {
			_ = sealStore.Close()
			t.Fatalf("Unseal: %v", err)
		}
	}

	return barrier, sealStore
}

// TestPebble_SurvivesRestartWithPassphraseBarrier reproduces the
// production data-loss defect: a Pebble store opened through encfs on top
// of a passphrase-sealed StorageBarrier must remain readable across a
// process restart that reconstructs the barrier from its persisted root
// key, exactly as xkmsd does after a crash/restart of an embedded qrdb
// node. Before the fix this fails with quicraft/seal: decryption failed
// while Pebble opens its MANIFEST during the second boot.
func TestPebble_SurvivesRestartWithPassphraseBarrier(t *testing.T) {
	root := t.TempDir()
	sealDir := filepath.Join(root, "seal")
	dataDir := filepath.Join(root, "pebble")

	// --- Boot 1 -------------------------------------------------------
	barrier1, sealStore1 := bootBarrier(t, sealDir)

	fs1 := pebblestore.WrapVFS(vfs.Default, func(base filesys.FS) filesys.FS { return encfs.New(base, barrier1) })
	db, err := pebble.Open(dataDir, &pebble.Options{FS: fs1})
	if err != nil {
		t.Fatalf("boot 1: pebble.Open: %v", err)
	}
	if err := db.Set([]byte("alpha"), []byte("first boot value"), pebble.Sync); err != nil {
		t.Fatalf("boot 1: Set: %v", err)
	}
	if err := db.Flush(); err != nil {
		t.Fatalf("boot 1: Flush: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("boot 1: db.Close: %v", err)
	}
	if err := barrier1.Seal(); err != nil {
		t.Fatalf("boot 1: barrier.Seal: %v", err)
	}
	if err := sealStore1.Close(); err != nil {
		t.Fatalf("boot 1: sealStore.Close: %v", err)
	}

	// --- Boot 2 (simulated crash/restart: fresh barrier + fresh seal store
	//     rooted at the SAME persisted root-key blob) ---------------------
	barrier2, sealStore2 := bootBarrier(t, sealDir)
	defer func() { _ = sealStore2.Close() }()

	fs2 := pebblestore.WrapVFS(vfs.Default, func(base filesys.FS) filesys.FS { return encfs.New(base, barrier2) })
	db2, err := pebble.Open(dataDir, &pebble.Options{FS: fs2})
	if err != nil {
		t.Fatalf("boot 2: pebble.Open: %v", err)
	}
	defer func() { _ = db2.Close() }()

	got, closer, err := db2.Get([]byte("alpha"))
	if err != nil {
		t.Fatalf("boot 2: Get: %v", err)
	}
	defer func() { _ = closer.Close() }()
	if string(got) != "first boot value" {
		t.Errorf("boot 2: Get(alpha) = %q, want %q", got, "first boot value")
	}
}

// TestPebble_SurvivesRestartUnderNonDefaultAEAD: a store written under an AEAD
// that is not the default is read after a restart by a file system that writes
// with the default, from its tables and from its log alike. What that one
// adds stands beside it, and the mixed directory opens again. In FIPS mode the
// store is not created.
func TestPebble_SurvivesRestartUnderNonDefaultAEAD(t *testing.T) {
	root := t.TempDir()
	sealDir := filepath.Join(root, "seal")
	dataDir := filepath.Join(root, "pebble")
	// boot opens the store under a barrier rebuilt from sealDir, runs fn on it
	// and shuts both down.
	boot := func(name string, algorithms algparams.Selection, fn func(db *pebble.DB)) error {
		barrier, sealStore := bootBarrier(t, sealDir)
		defer func() {
			if err := errors.Join(barrier.Seal(), sealStore.Close()); err != nil {
				t.Errorf("%s: shut the barrier down: %v", name, err)
			}
		}()
		db, err := pebble.Open(dataDir, &pebble.Options{
			FS: pebblestore.WrapVFS(vfs.Default, func(base filesys.FS) filesys.FS {
				return encfs.NewSelecting(base, barrier, algorithms)
			}),
			DisableAutomaticCompactions: true,
		})
		if err != nil {
			return err
		}
		fn(db)
		return db.Close()
	}
	set := func(db *pebble.DB, key string) {
		t.Helper()
		if err := db.Set([]byte(key), []byte("value of "+key), pebble.Sync); err != nil {
			t.Fatalf("Set(%s): %v", key, err)
		}
	}
	flush := func(db *pebble.DB) {
		t.Helper()
		if err := db.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	check := func(db *pebble.DB, keys ...string) {
		t.Helper()
		for _, key := range keys {
			got, closer, err := db.Get([]byte(key))
			if err != nil {
				t.Fatalf("Get(%s): %v", key, err)
			}
			if string(got) != "value of "+key {
				t.Errorf("Get(%s) = %q", key, got)
			}
			_ = closer.Close()
		}
	}

	err := boot("first boot", algparams.Selection{AEAD: algparams.ChaCha20Poly1305}, func(db *pebble.DB) {
		set(db, "in a table")
		flush(db)
		set(db, "in the log")
	})
	if quicraftseal.FIPSEnabled() {
		var unsupported *algparams.UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) || !unsupported.FIPS {
			t.Fatalf("pebble.Open in FIPS mode: %v, want the FIPS refusal", err)
		}
		return
	}
	if err != nil {
		t.Fatalf("first boot: %v", err)
	}
	if got := storedAEADs(t, dataDir); got[".sst"][algparams.ChaCha20Poly1305] != 1 ||
		got[".log"][algparams.ChaCha20Poly1305] == 0 || got[".sst"][algparams.AES256GCM]+got[".log"][algparams.AES256GCM] != 0 {
		t.Fatalf("files by type and AEAD after the first boot = %v, want ChaCha20-Poly1305 alone", got)
	}

	if err := boot("second boot", algparams.Selection{}, func(db *pebble.DB) {
		check(db, "in a table", "in the log")
		set(db, "added later")
		flush(db)
	}); err != nil {
		t.Fatalf("second boot: %v", err)
	}
	if got := storedAEADs(t, dataDir)[".sst"]; got[algparams.ChaCha20Poly1305] != 1 || got[algparams.AES256GCM] == 0 {
		t.Fatalf("tables by AEAD after the second boot = %v, want the first one and new ones under the default", got)
	}
	if err := boot("third boot", algparams.Selection{}, func(db *pebble.DB) {
		check(db, "in a table", "in the log", "added later")
	}); err != nil {
		t.Fatalf("third boot: %v", err)
	}
}

// storedAEADs counts the encrypted files in dir by file name extension and by
// the AEAD their header names.
func storedAEADs(t *testing.T, dir string) map[string]map[string]int {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*"))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]map[string]int{}
	for _, path := range files {
		raw, err := os.ReadFile(path) // #nosec G304 -- test file under t.TempDir
		if err != nil {
			t.Fatal(err)
		}
		h, err := encfs.StoredAlgorithms(raw)
		if errors.Is(err, encfs.ErrInvalidHeader) {
			continue // not an encrypted file
		}
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		ext := filepath.Ext(path)
		if out[ext] == nil {
			out[ext] = map[string]int{}
		}
		out[ext][h.AEAD]++
	}
	return out
}
