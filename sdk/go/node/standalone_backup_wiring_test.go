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
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// standaloneConstructors are the two standalone boots: the barrier one
// (completeStandaloneBoot, a none-strategy system barrier) and the one with
// the seal disabled. Each wires the backup units on its own.
func standaloneConstructors() map[string]func(t *testing.T) *qrdbconfig.Config {
	return map[string]func(t *testing.T) *qrdbconfig.Config{
		"barrier": newTenantIsolationConfig,
		"seal disabled": func(t *testing.T) *qrdbconfig.Config {
			cfg := newTenantIsolationConfig(t)
			cfg.Seal.Enabled = false
			cfg.Storage.VolumePools = nil
			return cfg
		},
	}
}

func wiringBackupOptions(destination string) service.BackupOptions {
	return service.BackupOptions{
		Destination: destination,
		Compression: service.CompressionNone,
		KeyRef:      standaloneBackupKeyRef,
	}
}

// A standalone node whose compliance trail is the file under its data
// directory (audit.DefaultTrailFile, where qrdbd keeps it) captures the
// trail with a whole-node backup, and a full restore's audit part writes it
// back onto a fresh node byte for byte (go-qrdb#1777).
func TestStandaloneNode_BackupCarriesTheAuditTrailFile(t *testing.T) {
	for name, config := range standaloneConstructors() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			destination := filepath.Join(t.TempDir(), "repo")
			keyOpts := standaloneBackupKey(t)

			cfg := config(t)
			cfg.Backup.Destination = localDestination(destination)
			trail, err := audit.OpenTrailIn(cfg.Raft.DataDir, audit.DefaultTrailFile)
			require.NoError(t, err)
			t.Cleanup(func() { _ = trail.Close() })
			src, err := NewStandaloneNode(ctx, cfg, append(append([]server.ServerOption(nil), keyOpts...), server.WithAuditLogger(trail)))
			require.NoError(t, err)
			t.Cleanup(func() { _ = src.Close() })
			require.NoError(t, trail.Emit(ctx, audit.AuditEvent{Actor: "wiring", Resource: "trail", Action: "captured", Outcome: audit.OutcomeSuccess}))

			info, err := src.Services().Backup.CreateBackup(ctx, wiringBackupOptions("audit-trail"))
			require.NoError(t, err)
			require.NoError(t, src.Close())
			srcTrail, err := os.ReadFile(filepath.Join(cfg.Raft.DataDir, audit.DefaultTrailFile))
			require.NoError(t, err)

			cfg2 := config(t)
			cfg2.Backup.Destination = localDestination(destination)
			dst, err := NewStandaloneNode(ctx, cfg2, keyOpts)
			require.NoError(t, err)
			t.Cleanup(func() { _ = dst.Close() })
			_, err = dst.Services().Backup.RestoreBackup(ctx, service.RestoreOptions{BackupID: info.ID, Part: service.RestorePartAudit})
			require.NoError(t, err, "the audit part of a full restore")

			restored, err := os.ReadFile(filepath.Join(cfg2.Raft.DataDir, audit.DefaultTrailFile))
			require.NoError(t, err, "the restore wrote no trail file")
			require.NotEmpty(t, restored)
			require.True(t, bytes.HasPrefix(srcTrail, restored), "the restored trail is not the source trail's prefix")
			require.Contains(t, string(restored), `"captured"`, "the restored trail lacks the event written before the capture")
		})
	}
}

// catalogOnlyDatabase is a database catalog that also records one database
// on a dedicated local store whose data directory cannot be created, so it
// is in the durable catalog and never open.
type catalogOnlyDatabase struct {
	database.Catalog
	meta database.DatabaseMeta
}

func (c catalogOnlyDatabase) ListTenant(ctx context.Context, tenantID string) ([]database.DatabaseMeta, error) {
	metas, err := c.Catalog.ListTenant(ctx, tenantID)
	if err != nil || tenantID != c.meta.TenantID {
		return metas, err
	}
	return append(metas, c.meta), nil
}

func (c catalogOnlyDatabase) List(ctx context.Context) ([]database.DatabaseMeta, error) {
	metas, err := c.Catalog.List(ctx)
	if err != nil {
		return nil, err
	}
	return append(metas, c.meta), nil
}

func (c catalogOnlyDatabase) Get(ctx context.Context, tenantID, name string) (database.DatabaseMeta, error) {
	if tenantID == c.meta.TenantID && name == c.meta.Name {
		return c.meta, nil
	}
	return c.Catalog.Get(ctx, tenantID, name)
}

// A database on a dedicated local store present only in the durable catalog
// (it does not open, so the database service does not list it) is listed
// by both standalone constructors, as qrdbd lists it
// (server.CatalogDedicatedDatabaseLister): a backup covering it is refused
// by name rather than taken without it.
func TestStandaloneNode_CatalogDedicatedDatabaseIsCaptured(t *testing.T) {
	for name, config := range standaloneConstructors() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cfg := config(t)
			cfg.Backup.Destination = localDestination(filepath.Join(t.TempDir(), "repo"))
			n, err := NewStandaloneNode(ctx, cfg, standaloneBackupKey(t))
			require.NoError(t, err)
			t.Cleanup(func() { _ = n.Close() })
			require.NotNil(t, n.dbManager)

			blocker := filepath.Join(t.TempDir(), "file")
			require.NoError(t, os.WriteFile(blocker, []byte("x"), 0o600))
			n.dbManager.SetCatalog(catalogOnlyDatabase{
				Catalog: databasetest.Catalog(t.TempDir()),
				meta: database.DatabaseMeta{
					TenantID: tenantid.System,
					Name:     "vault",
					Backend:  database.BackendPebble,
					DataDir:  filepath.Join(blocker, "vault"),
					Barrier:  &database.DatabaseBarrierConfig{Enabled: true},
				},
			})
			infos, err := n.Services().Database.ListForTenant(tenant.WithTenantID(ctx, tenantid.System))
			require.NoError(t, err)
			for _, info := range infos {
				require.NotEqual(t, "vault", info.Name, "the database service lists vault; the test's premise is gone")
			}

			_, err = n.Services().Backup.CreateBackup(ctx, wiringBackupOptions("catalog-dedicated"))
			var dedicated *service.BackupDedicatedStoreError
			require.True(t, errors.As(err, &dedicated), "CreateBackup = %v; want *BackupDedicatedStoreError", err)
			require.Equal(t, "vault", dedicated.Database)
		})
	}
}

// A node with a barrier registry and no tenant hosts (no
// WithTenantIsolation) enumerates its catalog tenants as qrdbd does: a
// prefix tenant is a unit of its own, which a backup captures and a fresh
// node restores into its catalog.
func TestStandaloneNode_CatalogTenantsWithoutTenantHosts(t *testing.T) {
	ctx := context.Background()
	destination := filepath.Join(t.TempDir(), "repo")
	keyOpts := standaloneBackupKey(t)

	cfg := newTenantIsolationConfig(t)
	cfg.Backup.Destination = localDestination(destination)
	src, err := NewStandaloneNode(ctx, cfg, keyOpts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = src.Close() })
	require.Nil(t, src.tenantHosts, "precondition: the node has no tenant hosts")
	_, err = src.Services().Tenant.CreateTenant(ctx, "acme", "Acme Corp", tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)

	all, err := src.Services().Backup.CreateBackup(ctx, wiringBackupOptions("catalog-tenants"))
	require.NoError(t, err)
	require.Equal(t, 2, all.ShardCount, "a whole-node backup captures the system unit and the prefix tenant's unit")

	selected := wiringBackupOptions("catalog-tenants")
	selected.Tenants = []string{"acme"}
	one, err := src.Services().Backup.CreateBackup(ctx, selected)
	require.NoError(t, err, "a selection of the catalog tenant")
	require.Equal(t, 1, one.ShardCount)
	require.NoError(t, src.Close())

	cfg2 := newTenantIsolationConfig(t)
	cfg2.Backup.Destination = localDestination(destination)
	dst, err := NewStandaloneNode(ctx, cfg2, keyOpts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dst.Close() })
	res, err := dst.Services().Backup.RestoreBackup(ctx, service.RestoreOptions{BackupID: one.ID, Tenants: []string{"acme"}})
	require.NoError(t, err, "a tenant restore onto a node without tenant hosts")
	require.Empty(t, res.Errors)
	info, err := dst.Services().Tenant.GetTenant(ctx, "acme")
	require.NoError(t, err, "the restored tenant is unknown to the target's catalog")
	require.Equal(t, "Acme Corp", info.Name)
}
