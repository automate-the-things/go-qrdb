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

package servicetest

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The barrier mode and the key reference of a keyed database.
const (
	KeyedMode = "test-kms"
	KeyedRef  = "kms://owner-key"
)

// KeyedDatabases is the database service of a node whose key provider is
// Provider, over stores that outlive its restarts.
type KeyedDatabases struct {
	// Service is the real database service; Restart replaces it.
	Service service.DatabaseServicer
	// Provider decides whether the node is given a database's key.
	Provider *sealtest.KeyProvider

	manager *database.Manager
	system  *seal.StorageBarrier
	dataDir string
}

// NewKeyedDatabases returns a database service that holds no database.
func NewKeyedDatabases(t testing.TB) *KeyedDatabases {
	t.Helper()
	system, err := seal.NewStorageBarrier(discard(), seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatal(err)
	}
	if err := system.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	d := &KeyedDatabases{Provider: sealtest.NewKeyProvider(), system: system, dataDir: t.TempDir()}
	d.start(t)
	t.Cleanup(func() { _ = d.manager.Close() })
	return d
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func (d *KeyedDatabases) start(t testing.TB) {
	t.Helper()
	bm, err := database.NewDatabaseBarrierManager(discard(), d.system, database.WithBarrierKeyProvider(d.Provider, "node-1"))
	if err != nil {
		t.Fatal(err)
	}
	d.manager = databasetest.NewManager(discard(), d.dataDir, database.WithBarrierManager(bm))
	d.Service = service.NewDatabaseService(d.manager, service.WithBarrierManager(bm))
}

// Create makes tenantID's database name ("" is the system tenant) on a
// store of its own, under a barrier whose key Provider releases for KeyedRef.
func (d *KeyedDatabases) Create(t testing.TB, tenantID, name string) {
	t.Helper()
	cfg := database.DatabaseConfig{
		TenantID: tenantID, Name: name, Backend: database.BackendFile, DataDir: t.TempDir(),
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: KeyedMode, KeyRef: KeyedRef},
	}
	if _, err := d.manager.CreateWithCredentials(context.Background(), cfg, seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
}

// Restart closes every database and opens it again, sealed, as a node's start
// does before its first unattended unseal.
func (d *KeyedDatabases) Restart(t testing.TB) {
	t.Helper()
	if err := d.manager.Close(); err != nil {
		t.Fatal(err)
	}
	d.start(t)
	if err := d.manager.OpenAll(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Poll runs one unattended unseal, as the node does at its start and on every
// poll.
func (d *KeyedDatabases) Poll() { d.manager.UnsealUnattended(context.Background()) }
