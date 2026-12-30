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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// Server cleanup path coverage: closeAll releases every resource it owns.

// sealedPebbleConfig is a pebble server over dataDir behind an auto-unsealed
// passphrase barrier, so every resource closeAll owns is open.
func sealedPebbleConfig(t *testing.T, dataDir string) *ServerConfig {
	t.Helper()
	return &ServerConfig{
		Backend: database.BackendPebble,
		DataDir: dataDir,
		Barrier: &BarrierConfig{
			Strategy:   seal.StrategyPassphrase,
			AutoUnseal: true,
			Passphrase: barrierPassphrase(t, "a-passphrase-for-the-cleanup-path"),
		},
	}
}

// TestCloseAll_ReleasesTheDataDirectory proves the failed-initialisation
// cleanup releases what it opened: a second server can take the same data
// directory, which pebble refuses while the first one still holds it.
func TestCloseAll_ReleasesTheDataDirectory(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	srv, err := NewServer(ctx, sealedPebbleConfig(t, dataDir))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.closeAll()
	_ = srv.client.Close()

	if srv.stg != nil || srv.localBackend != nil ||
		srv.sealStore != nil || srv.barrier != nil || srv.stopExpiry != nil {
		t.Fatal("closeAll left a resource handle set")
	}

	again, err := NewServer(ctx, sealedPebbleConfig(t, dataDir))
	if err != nil {
		t.Fatalf("NewServer over the released data directory: %v", err)
	}
	if err := again.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// TestCloseAll_IsIdempotent proves a second cleanup, and one over a server
// that never opened anything, is a no-op rather than a double close.
func TestCloseAll_IsIdempotent(t *testing.T) {
	ctx := context.Background()
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv.closeAll()
	srv.closeAll()
	_ = srv.client.Close()

	empty := &Server{}
	empty.closeAll()
	if empty.stg != nil || empty.localBackend != nil {
		t.Fatal("closeAll over an empty server set a handle")
	}
}
