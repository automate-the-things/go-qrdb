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

package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore/objstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// newRaftBackupNode starts a single-member raft node with tenant isolation
// and the backup destination dest.
func newRaftBackupNode(t *testing.T, dest *qrdbconfig.ObjstoreConfig) *Node {
	t.Helper()
	cfg := newRaftIsolationConfig(t)
	cfg.Backup.Destination = dest
	n, err := NewClusteredNode(context.Background(), cfg, raftMembers(), nil,
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(raftEntitlements()),
		WithNoSyncWrites(),
	)
	require.NoError(t, err)
	return n
}

// unopenableDestinations are backup.destination sections the node cannot
// open, each with the key the load-time refusal names and its typed refusal.
func unopenableDestinations(t *testing.T) []struct {
	name  string
	dest  *qrdbconfig.ObjstoreConfig
	field string
	is    func(error) bool
} {
	t.Helper()
	return []struct {
		name  string
		dest  *qrdbconfig.ObjstoreConfig
		field string
		is    func(error) bool
	}{
		{"unknown", &qrdbconfig.ObjstoreConfig{Provider: "qrdb-no-such-provider"}, "backup.destination.provider", func(err error) bool {
			var e *objstore.UnsupportedProviderError
			return errors.As(err, &e)
		}},
		{"archive", &qrdbconfig.ObjstoreConfig{Provider: "glacier"}, "backup.destination.provider", func(err error) bool {
			var e *objstore.ArchiveTierUnsupportedError
			return errors.As(err, &e)
		}},
		{"ignored_reference", &qrdbconfig.ObjstoreConfig{
			Provider:    "local",
			Settings:    map[string]string{"path": filepath.Join(t.TempDir(), "repo")},
			Credentials: qrdbconfig.ObjstoreCredentialsConfig{SecretFile: filepath.Join(t.TempDir(), "absent")},
		}, "backup.destination.credentials.secret_file", func(err error) bool {
			var e *objstore.CredentialIgnoredError
			return errors.As(err, &e)
		}},
	}
}

// requireRefusedAtLoad asserts err is the load-time refusal and the data
// directory holds no store: nothing was opened or written.
func requireRefusedAtLoad(t *testing.T, err error, field string, is func(error) bool, dataDir string) {
	t.Helper()
	var ve *qrdbconfig.ValidationError
	require.True(t, errors.As(err, &ve), "want *config.ValidationError, got %v", err)
	require.Equal(t, field, ve.Field)
	require.True(t, is(err), "typed refusal not reachable: %v", err)
	entries, rerr := os.ReadDir(dataDir)
	if rerr != nil {
		require.True(t, errors.Is(rerr, os.ErrNotExist), "ReadDir(%s): %v", dataDir, rerr)
		return
	}
	require.Empty(t, entries, "the refused node left %v in its data directory", entries)
}

func TestBackupDestination_ProviderRefused_Standalone(t *testing.T) {
	for _, tc := range unopenableDestinations(t) {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newTenantIsolationConfig(t)
			cfg.Backup.Destination = tc.dest
			n, err := NewStandaloneNode(context.Background(), cfg, nil)
			if n != nil {
				_ = n.Close()
			}
			require.Nil(t, n)
			requireRefusedAtLoad(t, err, tc.field, tc.is, cfg.Raft.DataDir)
		})
	}
}

func TestBackupDestination_ProviderRefused_Raft(t *testing.T) {
	for _, tc := range unopenableDestinations(t) {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newRaftIsolationConfig(t)
			cfg.Backup.Destination = tc.dest
			n, err := NewClusteredNode(context.Background(), cfg, raftMembers(), nil,
				WithTenantIsolation(),
				WithDefaultTenantEntitlements(raftEntitlements()),
				WithNoSyncWrites(),
			)
			if n != nil {
				_ = n.Close()
			}
			require.Nil(t, n)
			requireRefusedAtLoad(t, err, tc.field, tc.is, cfg.Raft.DataDir)
		})
	}
}

// TestBackupDestination_StorageProviderRefused_Standalone: a standalone
// objstore node whose storage.objstore names a provider it cannot open is
// refused at load, on storage.objstore.provider, with no store written.
func TestBackupDestination_StorageProviderRefused_Standalone(t *testing.T) {
	cfg := newTenantIsolationConfig(t)
	cfg.Storage.Backend = string(database.BackendObjstore)
	cfg.Storage.Objstore = qrdbconfig.ObjstoreConfig{Provider: "glacier"}
	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	if n != nil {
		_ = n.Close()
	}
	require.Nil(t, n)
	requireRefusedAtLoad(t, err, "storage.objstore.provider", func(err error) bool {
		var e *objstore.ArchiveTierUnsupportedError
		return errors.As(err, &e)
	}, cfg.Raft.DataDir)
}

func TestBackupDestination_RegisteredProvider_Standalone(t *testing.T) {
	ctx := context.Background()
	provider := objstoretest.NewProvider(t)
	cfg := newTenantIsolationConfig(t)
	cfg.Backup.Destination = &qrdbconfig.ObjstoreConfig{Provider: provider.Name()}
	n, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.Len(t, provider.Deliveries(), 1, "the node opens its backup destination once")

	info, err := n.Services().Backup.CreateBackup(ctx, service.BackupOptions{
		Destination: "backup-destination-registered",
		Compression: service.CompressionNone,
		Encryption:  service.EncryptionNone,
	})
	require.NoError(t, err)
	verified, err := n.Services().Backup.VerifyBackup(ctx, info.ID)
	require.NoError(t, err)
	require.True(t, verified.Valid, "%v", verified.Errors)
}

func TestBackupDestination_RegisteredProvider_Raft(t *testing.T) {
	// A platform backup of a tenant's database is taken only for a
	// non-strict tenant (DS-11434), which a FIPS-140 build's strict floor
	// never leaves.
	withoutFIPSFloor(t)
	ctx := context.Background()
	acme := tenant.WithTenantID(ctx, "acme")
	provider := objstoretest.NewProvider(t)
	n := newRaftBackupNode(t, &qrdbconfig.ObjstoreConfig{Provider: provider.Name()})
	t.Cleanup(func() { _ = n.Close() })
	require.Len(t, provider.Deliveries(), 1, "the node opens its backup destination once")

	createDefaultPool(t, n)
	createRaftTenant(t, n, "acme", "Acme Corp")
	db, err := n.Services().Database.CreateForTenant(acme, database.DatabaseConfig{Name: "orders"})
	require.NoError(t, err)
	svc, err := n.raftBackend.Services(ctx, "acme", "orders")
	require.NoError(t, err)
	require.NoError(t, svc.KV.Put(ctx, "backup/key", []byte("value")))

	info, err := n.Services().Backup.CreateBackup(ctx, service.BackupOptions{
		Destination: "backup-destination-registered-raft",
		ShardIDs:    []uint64{db.ShardID},
		Compression: service.CompressionNone,
		Encryption:  service.EncryptionNone,
	})
	require.NoError(t, err)
	verified, err := n.Services().Backup.VerifyBackup(ctx, info.ID)
	require.NoError(t, err)
	require.True(t, verified.Valid, "%v", verified.Errors)
}
