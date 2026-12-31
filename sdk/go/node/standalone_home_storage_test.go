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

package node

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// TestStandaloneNode_ObjstoreHomeUsesNodeProvider: on an embedded objstore
// node whose bucket is configured away from the data directory, an isolated
// tenant's standalone home opens on that bucket, the node store's provider,
// not on a local provider defaulted under the data directory.
func TestStandaloneNode_ObjstoreHomeUsesNodeProvider(t *testing.T) {
	ctx := context.Background()
	bucket := t.TempDir()
	cfg := newTenantIsolationConfig(t)
	// A FIPS build applies a strict cluster floor, and a node with
	// authentication disabled refuses a tenant that inherits it.
	authEnabled := true
	cfg.Auth.Enabled = &authEnabled
	cfg.Storage.Backend = string(database.BackendObjstore)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendObjstore)}}
	cfg.Storage.Objstore = qrdbconfig.ObjstoreConfig{Provider: "local", Settings: map[string]string{"path": bucket}}

	n, err := NewStandaloneNode(ctx, cfg, nil,
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(volumeEntitlements()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	createDefaultPool(t, n)
	_, err = n.Services().Tenant.CreateTenant(ctx, "acme", "Acme Corp",
		tenant.IsolationVolume, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
	require.NoError(t, err)
	require.NoError(t, n.Close())

	// The home opened: its local state is under the tenant's data root.
	homeDir := tenant.LocalHomeDir(filepath.Join(cfg.Storage.VolumePools[0].Path, "acme"))
	fi, err := os.Stat(homeDir)
	require.NoError(t, err, "the tenant's home was never opened")
	require.True(t, fi.IsDir())
	// It opened on the node's bucket, whose format marker it found there: a
	// local provider defaulted under the data directory would have been
	// formatted for it, marker and all.
	var stray []string
	_ = filepath.WalkDir(cfg.Raft.DataDir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && d.Name() == "qrdb-objstore-format" {
			stray = append(stray, path)
		}
		return nil
	})
	require.Empty(t, stray, "the tenant's home opened a local provider under the data directory, not the node's bucket")
	_, err = os.Stat(filepath.Join(bucket, "qrdb-objstore-format"))
	require.NoError(t, err, "the node's bucket is not formatted")
}
