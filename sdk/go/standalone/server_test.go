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
	"context"
	"encoding/binary"
	"errors"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// Nil / missing config
// ---------------------------------------------------------------------------

func TestNewServer_NilConfig(t *testing.T) {
	ctx := context.Background()
	_, err := NewServer(ctx, nil)
	if err == nil {
		t.Fatal("expected error for nil config, got nil")
	}
	var cfgErr *ServerConfigError
	if !errors.As(err, &cfgErr) {
		t.Fatalf("expected *ServerConfigError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// Backend creation (happy paths)
// ---------------------------------------------------------------------------

func TestNewServer_PebbleBackend(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendPebble,
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewServer(pebble): %v", err)
	}
	defer func() {
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	kv := srv.Client().KV()
	if err := kv.Put(ctx, "pk", []byte("pv")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := kv.Get(ctx, "pk")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "pv" {
		t.Fatalf("Get: got %q, want %q", got, "pv")
	}
}

func TestNewServer_FileBackend(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendFile,
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewServer(file): %v", err)
	}
	defer func() {
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	kv := srv.Client().KV()
	if err := kv.Put(ctx, "fk", []byte("fv")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := kv.Get(ctx, "fk")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "fv" {
		t.Fatalf("Get: got %q, want %q", got, "fv")
	}
}

func TestNewServer_DefaultBackend(t *testing.T) {
	ctx := context.Background()
	// Zero-value Backend should default to BackendPebble, which needs DataDir.
	srv, err := NewServer(ctx, &ServerConfig{
		DataDir: t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewServer(default backend): %v", err)
	}
	defer func() {
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	kv := srv.Client().KV()
	if err := kv.Put(ctx, "dk", []byte("dv")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := kv.Get(ctx, "dk")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "dv" {
		t.Fatalf("Get: got %q, want %q", got, "dv")
	}
}

// ---------------------------------------------------------------------------
// Validation error paths (table-driven)
// ---------------------------------------------------------------------------

func TestNewServer_ValidationErrors(t *testing.T) {
	tests := []struct {
		name   string
		config *ServerConfig
		field  string
	}{
		{
			name: "MissingDataDir_Pebble",
			config: &ServerConfig{
				Backend: database.BackendPebble,
			},
			field: "DataDir",
		},
		{
			name: "MissingDataDir_File",
			config: &ServerConfig{
				Backend: database.BackendFile,
			},
			field: "DataDir",
		},
		{
			name: "InvalidBackend",
			config: &ServerConfig{
				Backend: database.BackendType("badbackend"),
				DataDir: t.TempDir(),
			},
			field: "Backend",
		},
		{
			name: "Barrier_ShamirMissingConfig",
			config: &ServerConfig{
				Backend: database.BackendPebble,
				DataDir: t.TempDir(),
				Barrier: &BarrierConfig{
					Strategy: seal.StrategyShamir,
				},
			},
			field: "Barrier.Shamir",
		},
		{
			name: "Barrier_ShamirThresholdTooLow",
			config: &ServerConfig{
				Backend: database.BackendPebble,
				DataDir: t.TempDir(),
				Barrier: &BarrierConfig{
					Strategy: seal.StrategyShamir,
					Shamir:   &ShamirConfig{Threshold: 1, Total: 3},
				},
			},
			field: "Barrier.Shamir.Threshold",
		},
		{
			name: "Barrier_ShamirTotalLessThanThreshold",
			config: &ServerConfig{
				Backend: database.BackendPebble,
				DataDir: t.TempDir(),
				Barrier: &BarrierConfig{
					Strategy: seal.StrategyShamir,
					Shamir:   &ShamirConfig{Threshold: 3, Total: 2},
				},
			},
			field: "Barrier.Shamir.Total",
		},
		{
			name: "Barrier_RequiresDataDir",
			config: &ServerConfig{
				Backend: database.BackendMemory,
				Barrier: &BarrierConfig{
					Strategy: seal.StrategyPassphrase,
				},
			},
			field: "DataDir",
		},
	}

	ctx := context.Background()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewServer(ctx, tt.config)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			var cfgErr *ServerConfigError
			if !errors.As(err, &cfgErr) {
				t.Fatalf("expected *ServerConfigError, got %T: %v", err, err)
			}
			if cfgErr.Field != tt.field {
				t.Fatalf("expected Field=%q, got %q", tt.field, cfgErr.Field)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Barrier (shamir strategy)
// ---------------------------------------------------------------------------

func TestNewServer_WithBarrier_Shamir(t *testing.T) {
	ctx := context.Background()
	// Memory backend: covers the deferred SDK init path. Disk-backed
	// pebble + shamir + AutoUnseal is exercised in server_encfs_test.go.
	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendMemory,
		DataDir: t.TempDir(),
		Barrier: &BarrierConfig{
			Strategy: seal.StrategyShamir,
			Shamir:   &ShamirConfig{Threshold: 2, Total: 3},
		},
	})
	if err != nil {
		t.Fatalf("NewServer(barrier/shamir): %v", err)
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
	if !status.Sealed {
		t.Fatal("expected barrier to be sealed before initialization")
	}
}

// ---------------------------------------------------------------------------
// Shutdown idempotency
// ---------------------------------------------------------------------------

func TestNewServer_Shutdown_Idempotent(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendMemory,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("first Shutdown: %v", err)
	}
	// Second call must not panic or return an error.
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

// ---------------------------------------------------------------------------
// KV operations (Put, Get, Delete)
// ---------------------------------------------------------------------------

func TestNewServer_KVOperations(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendMemory,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() {
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	kv := srv.Client().KV()

	// Put + Get
	if err := kv.Put(ctx, "key1", []byte("val1")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := kv.Get(ctx, "key1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got) != "val1" {
		t.Fatalf("Get: got %q, want %q", got, "val1")
	}

	// Overwrite
	if err := kv.Put(ctx, "key1", []byte("val2")); err != nil {
		t.Fatalf("Put overwrite: %v", err)
	}
	got, err = kv.Get(ctx, "key1")
	if err != nil {
		t.Fatalf("Get after overwrite: %v", err)
	}
	if string(got) != "val2" {
		t.Fatalf("Get after overwrite: got %q, want %q", got, "val2")
	}

	// Delete
	if err := kv.Delete(ctx, "key1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	_, err = kv.Get(ctx, "key1")
	if err == nil {
		t.Fatal("expected error after Delete, got nil")
	}
	var knf *transport.KeyNotFoundError
	if !errors.As(err, &knf) {
		t.Fatalf("expected *transport.KeyNotFoundError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// Barrier initialize and unseal lifecycle
// ---------------------------------------------------------------------------

func TestNewServer_BarrierInitializeAndUnseal(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	// Memory backend keeps the deferred SDK init/unseal API surface
	// exercisable. Disk-backed pebble requires AutoUnseal so that the
	// encrypting FS opens behind an unsealed barrier; see
	// server_encfs_test.go for that flow.
	srv, err := NewServer(ctx, &ServerConfig{
		Backend: database.BackendMemory,
		DataDir: dataDir,
		Barrier: &BarrierConfig{
			Strategy: seal.StrategyPassphrase,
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

	barrierClient := srv.Client().Barrier()

	// Verify initial state: sealed, not initialized.
	status, err := barrierClient.BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus (initial): %v", err)
	}
	if !status.Sealed {
		t.Fatal("expected barrier sealed before init")
	}
	if status.InitializedAt != "" {
		t.Fatal("expected barrier not initialized before init")
	}

	// Build the bootstrap passphrase (matches deriveBootstrapPassphrase(0)).
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, 0)
	passphrase := make([]byte, 0, 32)
	passphrase = append(passphrase, []byte("qrdb-seal-bootstrap:")...)
	passphrase = append(passphrase, buf...)

	// Initialize the barrier.
	err = barrierClient.BarrierInitialize(ctx, &transport.BarrierInitializeRequest{
		Secret: passphrase,
	})
	if err != nil {
		t.Fatalf("BarrierInitialize: %v", err)
	}

	// After initialization the barrier should be unsealed.
	status, err = barrierClient.BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus (after init): %v", err)
	}
	if status.Sealed {
		t.Fatal("expected barrier to be unsealed after initialization")
	}
	if status.Strategy == "" {
		t.Fatal("expected Strategy to be set after initialization")
	}
	if status.InitializedAt == "" {
		t.Fatal("expected InitializedAt to be populated after initialization")
	}

	// KV operations should work while unsealed.
	kv := srv.Client().KV()
	if err := kv.Put(ctx, "sealed-key", []byte("sealed-val")); err != nil {
		t.Fatalf("Put (unsealed): %v", err)
	}
	got, err := kv.Get(ctx, "sealed-key")
	if err != nil {
		t.Fatalf("Get (unsealed): %v", err)
	}
	if string(got) != "sealed-val" {
		t.Fatalf("Get (unsealed): got %q, want %q", got, "sealed-val")
	}

	// Seal the barrier.
	if err := barrierClient.BarrierSeal(ctx); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}

	// Verify sealed.
	status, err = barrierClient.BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus (after seal): %v", err)
	}
	if !status.Sealed {
		t.Fatal("expected barrier to be sealed after BarrierSeal")
	}
}

// ---------------------------------------------------------------------------
// Import session config wiring
// ---------------------------------------------------------------------------

// TestNewServer_ImportSessionConfigWired proves ServerConfig.ImportSession
// actually reaches the constructed batch service (go-qrdb#576: previously
// nothing called service.WithImportSessionLimits in production, so
// config.ImportSessionConfig did nothing on the embedded transport either).
// A tenant limited to one concurrent session is refused a second
// ImportBegin only when that limit was actually threaded through NewServer.
func TestNewServer_ImportSessionConfigWired(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ctx, &ServerConfig{
		Backend:       database.BackendMemory,
		ImportSession: qrdbconfig.ImportSessionConfig{MaxSessionsPerTenant: 1},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	defer func() {
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}()

	batch := srv.Client().Batch()
	opts := transport.ImportOptions{Format: "csv", KeyField: "id", ValueMode: "row"}

	if _, err := batch.ImportBegin(ctx, opts); err != nil {
		t.Fatalf("first ImportBegin: %v", err)
	}
	if _, err := batch.ImportBegin(ctx, opts); err == nil {
		t.Fatal("second ImportBegin succeeded; MaxSessionsPerTenant was not applied")
	}
}
