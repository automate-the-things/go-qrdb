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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

func TestBackupKeyDir_NodeReadsTheConfiguration(t *testing.T) {
	cfg := &qrdbconfig.Config{Backup: qrdbconfig.BackupConfig{KeyDir: "/etc/qrdb/backup-keys"}}
	infra, err := withCryptoInfra(lifecycle.Infra{}, cfg, nil)
	require.NoError(t, err)
	require.Equal(t, "/etc/qrdb/backup-keys", infra.KeyDir)

	infra, err = withCryptoInfra(lifecycle.Infra{}, &qrdbconfig.Config{}, []server.ServerOption{server.WithKeyDir("/srv/keys")})
	require.NoError(t, err)
	require.Equal(t, "/srv/keys", infra.KeyDir)
}

// A backup setting the node cannot honor is refused before either
// constructor opens anything.
func TestBackupSettings_NodeRefusesBeforeItOpens(t *testing.T) {
	schedule := func(expr string) qrdbconfig.BackupConfig {
		return qrdbconfig.BackupConfig{
			Destination: localDestination(filepath.Join(t.TempDir(), "repo")),
			Schedules:   []qrdbconfig.BackupScheduleConfig{{Name: "nightly", Schedule: expr, KeyRef: "k"}},
		}
	}
	tests := []struct {
		name   string
		backup qrdbconfig.BackupConfig
		opts   []server.ServerOption
		field  string
	}{
		{name: "two key directories", backup: qrdbconfig.BackupConfig{KeyDir: "/etc/qrdb/keys"}, opts: []server.ServerOption{server.WithKeyDir("/srv/keys")}, field: "backup.key_dir"},
		{name: "schedule", backup: schedule("30 2 * * *"), field: "backup.schedules"},
		{name: "wrong schedule", backup: schedule("30 2 * *"), field: "backup.schedules[0].schedule"},
	}
	for _, tt := range tests {
		check := func(t *testing.T, dataDir string, n *Node, err error) {
			t.Helper()
			if n != nil {
				_ = n.Close()
			}
			var ve *qrdbconfig.ValidationError
			require.ErrorAs(t, err, &ve)
			require.Equal(t, tt.field, ve.Field)
			require.Nil(t, n)
			entries, err := os.ReadDir(dataDir)
			require.NoError(t, err)
			require.Empty(t, entries)
		}
		t.Run("standalone "+tt.name, func(t *testing.T) {
			cfg := newTenantIsolationConfig(t)
			cfg.Raft.DataDir = t.TempDir()
			cfg.Backup = tt.backup
			n, err := NewStandaloneNode(context.Background(), cfg, tt.opts)
			check(t, cfg.Raft.DataDir, n, err)
		})
		t.Run("clustered "+tt.name, func(t *testing.T) {
			cfg := &qrdbconfig.Config{Backup: tt.backup}
			cfg.Raft.DataDir = t.TempDir()
			n, err := NewClusteredNode(context.Background(), cfg, map[uint64]string{1: "127.0.0.1:1"}, tt.opts)
			check(t, cfg.Raft.DataDir, n, err)
		})
	}
}

func TestBackupKeyDir_NodeAcceptsTheSameDirectoryTwice(t *testing.T) {
	cfg := &qrdbconfig.Config{Backup: qrdbconfig.BackupConfig{KeyDir: "/etc/qrdb/keys"}}
	require.NoError(t, checkNodeBackupConfig(cfg, false, []server.ServerOption{server.WithKeyDir("/etc/qrdb/keys/")}))
}
