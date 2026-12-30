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

package standalone

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// onDiskTestBackends are the backends whose store is files under the data
// directory, each encrypted at rest under the barrier the same way.
var onDiskTestBackends = []database.BackendType{database.BackendPebble, database.BackendFile}

// TestEmbeddedServerWithBarrier_OnDiskEncrypted asserts that each disk-backed
// embedded server boots with the encrypting FS attached, persists KV data
// through a restart cycle, and never leaks plaintext to disk.
func TestEmbeddedServerWithBarrier_OnDiskEncrypted(t *testing.T) {
	for _, backend := range onDiskTestBackends {
		t.Run(string(backend), func(t *testing.T) {
			ctx := context.Background()
			dataDir := t.TempDir()
			passphrase := barrierPassphrase(t, "encfs-embedded-test-passphrase")

			const (
				key       = "ribosome-key"
				plaintext = "RIBOSOME-PLAINTEXT-MUST-NEVER-LEAK"
			)

			// First boot: initialize barrier + write a value.
			srv, err := NewServer(ctx, &ServerConfig{
				Backend: backend,
				DataDir: dataDir,
				Barrier: &BarrierConfig{
					Strategy:   seal.StrategyPassphrase,
					AutoUnseal: true,
					Passphrase: passphrase,
				},
			})
			if err != nil {
				t.Fatalf("NewServer (first boot): %v", err)
			}
			if err := srv.Client().KV().Put(ctx, key, []byte(plaintext)); err != nil {
				_ = srv.Shutdown(ctx)
				t.Fatalf("Put: %v", err)
			}
			got, err := srv.Client().KV().Get(ctx, key)
			if err != nil {
				_ = srv.Shutdown(ctx)
				t.Fatalf("Get: %v", err)
			}
			if string(got) != plaintext {
				_ = srv.Shutdown(ctx)
				t.Fatalf("Get: got %q, want %q", got, plaintext)
			}
			if err := srv.Shutdown(ctx); err != nil {
				t.Fatalf("Shutdown (first boot): %v", err)
			}

			// Confirm no plaintext leaks anywhere in the store; the seal
			// sub-store beside it is intentionally plaintext.
			storeDir := filepath.Join(dataDir, string(backend))
			scanForPlaintext(t, storeDir, []byte(plaintext))
			scanForPlaintext(t, storeDir, []byte(key))

			// Second boot: same passphrase; AutoUnseal takes the
			// already-initialized branch and the value must read back intact.
			srv2, err := NewServer(ctx, &ServerConfig{
				Backend: backend,
				DataDir: dataDir,
				Barrier: &BarrierConfig{
					Strategy:   seal.StrategyPassphrase,
					AutoUnseal: true,
					Passphrase: passphrase,
				},
			})
			if err != nil {
				t.Fatalf("NewServer (second boot): %v", err)
			}
			defer func() {
				if err := srv2.Shutdown(ctx); err != nil {
					t.Fatalf("Shutdown (second boot): %v", err)
				}
			}()

			got, err = srv2.Client().KV().Get(ctx, key)
			if err != nil {
				t.Fatalf("Get (after restart): %v", err)
			}
			if string(got) != plaintext {
				t.Fatalf("Get (after restart): got %q, want %q", got, plaintext)
			}
		})
	}
}

// TestEmbeddedServerWithBarrier_OnDiskSealedRejected asserts that
// configuring a disk-backed server with a barrier but without AutoUnseal
// returns BarrierSealedError, so its store is never opened against a sealed
// barrier.
func TestEmbeddedServerWithBarrier_OnDiskSealedRejected(t *testing.T) {
	for _, backend := range onDiskTestBackends {
		t.Run(string(backend), func(t *testing.T) {
			_, err := NewServer(context.Background(), &ServerConfig{
				Backend: backend,
				DataDir: t.TempDir(),
				Barrier: &BarrierConfig{
					Strategy: seal.StrategyPassphrase,
				},
			})
			if err == nil {
				t.Fatal("expected BarrierSealedError, got nil")
			}
			var sealedErr *embedded.BarrierSealedError
			if !errors.As(err, &sealedErr) {
				t.Fatalf("expected *embedded.BarrierSealedError, got %T: %v", err, err)
			}
			if !errors.Is(err, seal.ErrSealed) {
				t.Fatalf("expected wrapped seal.ErrSealed, got %v", err)
			}
		})
	}
}

// TestEmbeddedServerWithBarrier_FileResealedReadsFailSealed seals the
// barrier under a running file-backed server: the file engine reads every
// record through the encrypting file system, so each record read of its store
// fails with seal.ErrSealed until the barrier is unsealed again, and the data
// reads back after. Exists is not a record read: it answers from the hashed
// file name alone and touches no record bytes.
func TestEmbeddedServerWithBarrier_FileResealedReadsFailSealed(t *testing.T) {
	ctx := context.Background()
	const passphrase = "reseal-embedded-test-passphrase"
	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendFile,
		DataDir: t.TempDir(),
		Barrier: &BarrierConfig{
			Strategy:   seal.StrategyPassphrase,
			AutoUnseal: true,
			Passphrase: barrierPassphrase(t, passphrase),
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() { _ = srv.Shutdown(ctx) }()
	if err := srv.Client().KV().Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// The engine stores "k" under its own record key; read that one, so a
	// sealed read is a real record read and not a not-found lookup.
	stored, err := srv.stg.List(nil)
	if err != nil || len(stored) == 0 {
		t.Fatalf("List before seal = %d keys, %v; want records", len(stored), err)
	}
	record := stored[0]
	if err := srv.barrier.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}

	reads := map[string]func() error{
		"Get": func() error {
			_, err := srv.stg.Get(record)
			return err
		},
		"List": func() error {
			_, err := srv.stg.List(nil)
			return err
		},
	}
	for name, read := range reads {
		if err := read(); !errors.Is(err, seal.ErrSealed) {
			t.Errorf("%s while sealed = %v, want seal.ErrSealed", name, err)
		}
	}

	if err := srv.barrier.Unseal(ctx, seal.MustCredentials(ctx, []byte(passphrase))); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	got, err := srv.Client().KV().Get(ctx, "k")
	if err != nil || string(got) != "v" {
		t.Fatalf("Get after unseal = %q, %v; want %q", got, err, "v")
	}
}

// TestEmbeddedServerWithBarrier_AutoUnsealWrongPassphrase confirms a
// second boot with the wrong passphrase fails with BarrierUnsealError
// and ErrInvalidCredentials, leaving disk state intact.
// TestEmbeddedServerWithBarrier_MemoryAutoUnsealNoFSWrap asserts that
// the memory backend takes the AutoUnseal path without attempting to
// wrap any FS, because there is nothing on disk to encrypt. The
// barrier ends up unsealed and KV operations succeed.
func TestEmbeddedServerWithBarrier_MemoryAutoUnsealNoFSWrap(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendMemory,
		DataDir: t.TempDir(),
		Barrier: &BarrierConfig{
			Strategy:   seal.StrategyPassphrase,
			AutoUnseal: true,
			Passphrase: barrierPassphrase(t, "memory-pass"),
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() {
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	status, err := srv.Client().Barrier().BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus: %v", err)
	}
	if status.Sealed {
		t.Fatal("expected barrier to be unsealed after AutoUnseal")
	}

	if err := srv.Client().KV().Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := srv.Client().KV().Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "v" {
		t.Fatalf("Get: got %q, want %q", got, "v")
	}
}

// TestEmbeddedServerWithBarrier_FormatSentinelWritten asserts that the
// format-version sentinel lands in the seal sub-store on first boot
// so a future build reading the same dir can validate compatibility.
func TestEmbeddedServerWithBarrier_FormatSentinelWritten(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendPebble,
		DataDir: dataDir,
		Barrier: &BarrierConfig{
			Strategy:   seal.StrategyPassphrase,
			AutoUnseal: true,
			Passphrase: barrierPassphrase(t, "sentinel-test"),
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Walk the seal sub-store and assert at least one sstable exists
	// (the sentinel write created data) and that the sentinel marker
	// string appears somewhere on disk. The sentinel key itself is
	// stored plaintext in the seal sub-store; only the data plane is
	// encrypted.
	sealDir := filepath.Join(dataDir, "seal")
	found := false
	err = filepath.Walk(sealDir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() {
			return nil
		}
		// #nosec G122 -- the tree being walked is a t.TempDir() this test created and no other process can reach, so there is no window between the walk and the read for a path to be substituted.
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(body, []byte(seal.SentinelKey)) {
			found = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk seal dir: %v", err)
	}
	if !found {
		t.Fatalf("expected sentinel key %q in %s", seal.SentinelKey, sealDir)
	}
}

// scanForPlaintext walks dir and fails the test if any file contains
// the supplied needle. The Pebble LOCK file is skipped because Pebble
// writes it through the base FS via Lock() and it intentionally is
// not encrypted.
func scanForPlaintext(t *testing.T, dir string, needle []byte) {
	t.Helper()
	count := 0
	err := filepath.Walk(dir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() {
			return nil
		}
		if strings.HasSuffix(path, "LOCK") {
			return nil
		}
		// #nosec G122 -- the tree being walked is a t.TempDir() this test created and no other process can reach, so there is no window between the walk and the read for a path to be substituted.
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(body, needle) {
			t.Errorf("plaintext %q found in %s", needle, path)
		}
		count++
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	if count == 0 {
		t.Errorf("walk %s scanned zero files", dir)
	}
}
