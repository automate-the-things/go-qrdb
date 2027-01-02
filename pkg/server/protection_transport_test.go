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

package server

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/protectiontest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// TestProtectionReport_OnEveryTransport: the reporter given to the server is
// the one every network transport answers from, for a tenant's store and for a
// volume pool, to an SDK client.
func TestProtectionReport_OnEveryTransport(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	strategy, err := seal.NewSoftwareStrategy(t.Context(), []byte("protection-transport"))
	if err != nil {
		t.Fatal(err)
	}
	barrier, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "root-key"}, strategy)
	if err != nil {
		t.Fatal(err)
	}
	// A pool's REST routes exist only on a node that serves volume pools. The
	// report reads the reporter's own sources, so the catalog is never asked.
	registry, err := seal.NewBarrierRegistry(logger, barrier, seal.WithVolumeAllocator(&volume.Catalog{}))
	if err != nil {
		t.Fatal(err)
	}
	reporter, _ := protectiontest.NewReporter(t)

	cfg := testConfigFull(t, protocolFlags{rest: true, grpc: true, quic: true, unix: true, mcp: true},
		filepath.Join(t.TempDir(), "qrdb.sock"))
	srv := New(cfg, newMockKVService(), &mockAdminService{},
		WithCeremonyCA(testServerCA),
		WithDatabaseServiceRegistry(newLockedKVRegistry()),
		WithBarrierRegistry(registry),
		WithProtectionReporter(reporter),
	)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	for name, tr := range dialTransports(t, srv) {
		t.Run(name, func(t *testing.T) {
			c, ok := tr.(protectiontest.Client)
			if !ok {
				t.Fatalf("%T reads no protection reports", tr)
			}
			if err := protectiontest.CheckClient(t.Context(), c); err != nil {
				t.Fatal(err)
			}
		})
	}
}
