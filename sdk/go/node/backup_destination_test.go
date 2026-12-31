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
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// localDestination is a backup.destination on the go-objstore local
// provider, rooted in a directory outside every node's data dir.
func localDestination(path string) *qrdbconfig.ObjstoreConfig {
	return &qrdbconfig.ObjstoreConfig{
		Provider: "local",
		Settings: map[string]string{"path": path},
	}
}

// TestBackupDestination_NodeWritesAndSecondNodeReads pins the config-driven
// SDK route: a node opened over cfg.Backup.Destination writes its backups
// to that repository, and a fresh node (new data dir) over the same
// destination lists, reads and verifies them.
// standaloneBackupKeyRef names the key file standaloneBackupKey writes.
const standaloneBackupKeyRef = "backup.key"

// standaloneBackupKey writes the software key-wrap provider's key file
// standaloneBackupKeyRef into a fresh key directory and returns the server
// options that point a node at it. A standalone backup is always encrypted,
// so every standalone CreateBackup in these tests names that key.
func standaloneBackupKey(t *testing.T) []server.ServerOption {
	t.Helper()
	keyDir := t.TempDir()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 7)
	}
	require.NoError(t, os.WriteFile(filepath.Join(keyDir, standaloneBackupKeyRef), key, 0o600))
	return []server.ServerOption{server.WithKeyDir(keyDir)}
}

func TestBackupDestination_NodeWritesAndSecondNodeReads(t *testing.T) {
	ctx := context.Background()
	destination := filepath.Join(t.TempDir(), "repo")

	// A standalone backup is always encrypted: the software key-wrap
	// provider's key file, shared by both nodes.
	serverOpts := standaloneBackupKey(t)

	cfg := newTenantIsolationConfig(t)
	cfg.Backup.Destination = localDestination(destination)
	first, err := NewStandaloneNode(ctx, cfg, serverOpts)
	require.NoError(t, err)
	info, err := first.Services().Backup.CreateBackup(ctx, service.BackupOptions{
		Destination: "backup-destination-sdk",
		Compression: service.CompressionNone,
		KeyRef:      "backup.key",
	})
	if err != nil {
		_ = first.Close()
		t.Fatalf("CreateBackup over backup.destination: %v", err)
	}
	require.NoError(t, first.Close())

	cfg2 := newTenantIsolationConfig(t)
	cfg2.Backup.Destination = localDestination(destination)
	second, err := NewStandaloneNode(ctx, cfg2, serverOpts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = second.Close() })

	listed, err := second.Services().Backup.ListBackups(ctx)
	require.NoError(t, err)
	ids := make([]string, 0, len(listed))
	for _, b := range listed {
		ids = append(ids, b.ID)
	}
	require.Contains(t, ids, info.ID)

	got, err := second.Services().Backup.GetBackup(ctx, info.ID)
	require.NoError(t, err)
	require.Equal(t, info.ID, got.ID)

	verified, err := second.Services().Backup.VerifyBackup(ctx, info.ID)
	require.NoError(t, err)
	require.True(t, verified.Valid, "%v", verified.Errors)
}

// TestBackupDestination_ConflictWithWithBackupSink pins that a composer's
// WithBackupSink and a configured backup.destination are exclusive: the
// constructor refuses rather than silently picking one.
func TestBackupDestination_ConflictWithWithBackupSink(t *testing.T) {
	sinks := []struct {
		name string
		opt  NodeOption
	}{
		{"sink", WithBackupSink(listingSink{})},
		{"nil sink", WithBackupSink(nil)},
	}
	for _, s := range sinks {
		t.Run("standalone "+s.name, func(t *testing.T) {
			cfg := newTenantIsolationConfig(t)
			cfg.Backup.Destination = localDestination(filepath.Join(t.TempDir(), "repo"))
			n, err := NewStandaloneNode(context.Background(), cfg, nil, s.opt)
			if n != nil {
				_ = n.Close()
			}
			var conflict *BackupDestinationConflictError
			require.True(t, errors.As(err, &conflict), "want *BackupDestinationConflictError, got %v", err)
			require.Nil(t, n)
		})
		t.Run("clustered "+s.name, func(t *testing.T) {
			cfg := &qrdbconfig.Config{}
			cfg.Backup.Destination = localDestination(filepath.Join(t.TempDir(), "repo"))
			n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: "127.0.0.1:1"}, nil, s.opt)
			if n != nil {
				_ = n.Close()
			}
			var conflict *BackupDestinationConflictError
			require.True(t, errors.As(err, &conflict), "want *BackupDestinationConflictError, got %v", err)
			require.Nil(t, n)
		})
	}
}

func TestBackupDestination_ConflictWithServerWithBackupSink(t *testing.T) {
	sinks := []struct {
		name string
		opt  server.ServerOption
	}{
		{"sink", server.WithBackupSink(listingSink{})},
		{"nil sink", server.WithBackupSink(nil)},
	}
	for _, s := range sinks {
		t.Run("standalone "+s.name, func(t *testing.T) {
			cfg := newTenantIsolationConfig(t)
			cfg.Backup.Destination = localDestination(filepath.Join(t.TempDir(), "repo"))
			n, err := NewStandaloneNode(context.Background(), cfg, []server.ServerOption{s.opt})
			if n != nil {
				_ = n.Close()
			}
			var conflict *BackupDestinationConflictError
			require.True(t, errors.As(err, &conflict), "want *BackupDestinationConflictError, got %v", err)
			require.Nil(t, n)
		})
		t.Run("clustered "+s.name, func(t *testing.T) {
			cfg := &qrdbconfig.Config{}
			cfg.Backup.Destination = localDestination(filepath.Join(t.TempDir(), "repo"))
			n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: "127.0.0.1:1"}, []server.ServerOption{s.opt})
			if n != nil {
				_ = n.Close()
			}
			var conflict *BackupDestinationConflictError
			require.True(t, errors.As(err, &conflict), "want *BackupDestinationConflictError, got %v", err)
			require.Nil(t, n)
		})
	}
}

// TestBackupDestination_UnknownProvider pins that a destination naming no
// registered go-objstore provider fails the standalone boot with a
// *config.ValidationError on backup.destination.provider that wraps
// *objstore.UnsupportedProviderError.
func TestBackupDestination_UnknownProvider(t *testing.T) {
	cfg := newTenantIsolationConfig(t)
	cfg.Backup.Destination = &qrdbconfig.ObjstoreConfig{
		Provider: "no-such-provider",
		Settings: map[string]string{"path": t.TempDir()},
	}
	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	if n != nil {
		_ = n.Close()
	}
	// Refused while the configuration loads, on the provider key, with the
	// typed refusal the open would give under it.
	var verr *qrdbconfig.ValidationError
	require.True(t, errors.As(err, &verr), "want *config.ValidationError, got %v", err)
	require.Equal(t, "backup.destination.provider", verr.Field)
	var unsupported *objstore.UnsupportedProviderError
	require.True(t, errors.As(err, &unsupported), "want *objstore.UnsupportedProviderError under it, got %v", err)
	require.Nil(t, n)
}

// TestBackupDestination_UnknownProviderClustered pins that NewClusteredNode
// refuses a destination naming no registered go-objstore provider the same
// way NewStandaloneNode does: a *config.ValidationError on
// backup.destination.provider that wraps *objstore.UnsupportedProviderError,
// and no node.
func TestBackupDestination_UnknownProviderClustered(t *testing.T) {
	cfg := &qrdbconfig.Config{}
	cfg.Backup.Destination = &qrdbconfig.ObjstoreConfig{
		Provider: "no-such-provider",
		Settings: map[string]string{"path": t.TempDir()},
	}
	n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: "127.0.0.1:1"}, nil)
	if n != nil {
		_ = n.Close()
	}
	var verr *qrdbconfig.ValidationError
	require.True(t, errors.As(err, &verr), "want *config.ValidationError, got %v", err)
	require.Equal(t, "backup.destination.provider", verr.Field)
	var unsupported *objstore.UnsupportedProviderError
	require.True(t, errors.As(err, &unsupported), "want *objstore.UnsupportedProviderError under it, got %v", err)
	require.Nil(t, n)
}

// TestBackupDestination_AbsentKeepsWithBackupSink guards the nil,nil path:
// with no backup.destination the composer's sink still reaches the Backup
// service.
func TestBackupDestination_AbsentKeepsWithBackupSink(t *testing.T) {
	cfg := newTenantIsolationConfig(t)
	require.Nil(t, cfg.Backup.Destination)
	n, err := NewStandaloneNode(context.Background(), cfg, nil, WithBackupSink(listingSink{}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	got, err := n.Services().Backup.ListBackups(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "from-the-composers-sink", got[0].ID)
}
