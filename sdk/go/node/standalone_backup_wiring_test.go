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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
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

// TestStandaloneNode_BackupCarriesTheAuditTrailFile: a standalone node whose
// compliance trail is the file under its data directory
// (audit.DefaultTrailFile, where qrdbd keeps it) captures the trail with a
// backup, and a restore of the audit part writes the captured bytes onto a
// fresh node (go-qrdb#1777). The restore is refused through the node's own
// service, because the node serves, and writes nothing.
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
			src, err := NewStandaloneNode(ctx, cfg, append(slices.Clone(keyOpts), server.WithAuditLogger(trail)))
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
			dstTrail := filepath.Join(cfg2.Raft.DataDir, audit.DefaultTrailFile)
			restore := service.RestoreOptions{BackupID: info.ID, Part: service.RestorePartAudit}

			var online *service.BackupFullRestoreOnlineError
			_, err = dst.Services().Backup.RestoreBackup(ctx, restore)
			require.ErrorAs(t, err, &online, "a restore into a serving node")
			_, err = os.Stat(dstTrail)
			require.ErrorIs(t, err, os.ErrNotExist, "the refused restore wrote the trail")

			// The service underneath, as a restore before the node serves
			// reaches it.
			serving, ok := dst.Services().Backup.(servingBackup)
			require.True(t, ok)
			_, err = serving.BackupServicer.RestoreBackup(ctx, restore)
			require.NoError(t, err, "the audit part of a full restore")

			restored, err := os.ReadFile(dstTrail)
			require.NoError(t, err, "the restore wrote no trail file")
			require.True(t, bytes.HasPrefix(srcTrail, restored), "the restored trail is not the source trail's prefix")
			require.Contains(t, string(restored), `"captured"`, "the restored trail lacks the event written before the capture")
		})
	}
}

// TestStandaloneNode_BackupNeedsThePermission: on both standalone boots a
// caller of the node's own client who holds no backup permission is refused
// each backup operation, and nothing is written to the destination; the
// officer who holds them is served, and refused only a restore into the node
// that serves.
func TestStandaloneNode_BackupNeedsThePermission(t *testing.T) {
	for name, config := range standaloneConstructors() {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			destination := filepath.Join(t.TempDir(), "repo")
			cfg := config(t)
			cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
			cfg.Backup.Destination = localDestination(destination)
			n, err := NewStandaloneNode(ctx, cfg, standaloneBackupKey(t))
			require.NoError(t, err)
			t.Cleanup(func() { _ = n.Close() })

			as := func(name string, perms ...permission.Permission) context.Context {
				r, err := n.Services().Role.CreateRole(ctx, &role.CreateRoleRequest{Name: name, TenantID: tenantid.System, Permissions: perms})
				require.NoError(t, err)
				_, err = n.Services().User.CreateUser(ctx, &user.CreateUserRequest{
					WithoutEmailLoginKey: true, Username: name, TenantID: tenantid.System, RoleIDs: []string{r.ID},
				})
				require.NoError(t, err)
				return auth.WithIdentity(ctx, &auth.Identity{Subject: name, TenantID: tenantid.System, Roles: []string{r.ID}})
			}
			reader := as("wiring-reader", permission.AdminStatus)
			officer := as("wiring-officer", permission.BackupCreate, permission.BackupVerify, permission.BackupRestore)
			create := func(ctx context.Context) (*transport.BackupInfo, error) {
				return n.Client().Backup().CreateBackup(ctx, &transport.BackupRequest{Destination: "wiring", KeyRef: standaloneBackupKeyRef})
			}

			stored := func() []string {
				var files []string
				require.NoError(t, filepath.WalkDir(destination, func(path string, d os.DirEntry, err error) error {
					if err == nil && !d.IsDir() {
						files = append(files, path)
					}
					return err
				}))
				return files
			}
			before := stored()
			_, err = create(reader)
			require.ErrorIs(t, err, auth.ErrUnauthorized)
			_, err = create(ctx)
			require.ErrorIs(t, err, auth.ErrUnauthenticated)
			require.Equal(t, before, stored(), "a refused backup wrote to the destination")

			info, err := create(officer)
			require.NoError(t, err)
			require.NotEqual(t, before, stored(), "the backup wrote nothing to the destination")
			_, err = n.Client().Backup().VerifyBackup(reader, info.ID)
			require.ErrorIs(t, err, auth.ErrUnauthorized)
			verified, err := n.Client().Backup().VerifyBackup(officer, info.ID)
			require.NoError(t, err)
			require.True(t, verified.Valid, "%v", verified.Errors)

			restore := &transport.RestoreRequest{BackupID: info.ID}
			_, err = n.Client().Backup().RestoreBackup(reader, restore)
			require.ErrorIs(t, err, auth.ErrUnauthorized)
			var online *service.BackupFullRestoreOnlineError
			_, err = n.Client().Backup().RestoreBackup(officer, restore)
			require.ErrorAs(t, err, &online)
		})
	}
}
