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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// backupScopeAdmin is a node whose capabilities report backup_scope or not.
type backupScopeAdmin struct {
	mockAdminService
	scope  bool
	probes int
}

func (a *backupScopeAdmin) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	a.probes++
	return &capabilities.Capabilities{Backup: true, BackupScope: a.scope}, nil
}

// countingBackupService counts the backup requests that reach the service.
type countingBackupService struct {
	service.BackupServicer
	sent int
}

func (c *countingBackupService) CreateBackup(context.Context, service.BackupOptions) (*service.BackupInfo, error) {
	c.sent++
	return &service.BackupInfo{ID: "b1"}, nil
}

func (c *countingBackupService) RestoreBackup(context.Context, service.RestoreOptions) (*service.RestoreResult, error) {
	c.sent++
	return &service.RestoreResult{BackupID: "b1"}, nil
}

// TestTransportBackup_ScopeNeedsCapability: a scoped backup create or
// restore on a node whose capabilities do not report backup_scope is
// refused with *CapabilityUnsupportedError and never reaches the backup
// service; on one that does, it does. A whole-node request reaches it
// without a probe either way.
func TestTransportBackup_ScopeNeedsCapability(t *testing.T) {
	calls := []struct {
		name   string
		scoped bool
		call   func(context.Context, *Transport) error
	}{
		{"create tenants", true, func(ctx context.Context, tr *Transport) error {
			_, err := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "d", Tenants: []string{"acme"}})
			return err
		}},
		{"create databases", true, func(ctx context.Context, tr *Transport) error {
			_, err := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "d", Databases: []string{"orders"}})
			return err
		}},
		{"restore tenants", true, func(ctx context.Context, tr *Transport) error {
			_, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "b1", Tenants: []string{"acme"}})
			return err
		}},
		{"restore databases", true, func(ctx context.Context, tr *Transport) error {
			_, err := tr.RestoreBackup(ctx, &transport.RestoreRequest{BackupID: "b1", Databases: []string{"orders"}})
			return err
		}},
		{"create whole node", false, func(ctx context.Context, tr *Transport) error {
			_, err := tr.CreateBackup(ctx, &transport.BackupRequest{Destination: "d"})
			return err
		}},
	}
	for _, scope := range []bool{false, true} {
		for _, tc := range calls {
			admin := &backupScopeAdmin{scope: scope}
			backups := &countingBackupService{}
			tr, err := New(newMockKVService(), admin, WithBackupService(backups))
			if err != nil {
				t.Fatalf("New transport: %v", err)
			}
			err = tc.call(context.Background(), tr)
			var unsupported *transport.CapabilityUnsupportedError
			if tc.scoped && !scope {
				if !errors.As(err, &unsupported) || backups.sent != 0 {
					t.Fatalf("%s without backup_scope = %v, %d requests sent; want CapabilityUnsupportedError, none sent", tc.name, err, backups.sent)
				}
				continue
			}
			if err != nil || backups.sent != 1 {
				t.Fatalf("%s (backup_scope=%v) = %v, %d requests sent; want sent once", tc.name, scope, err, backups.sent)
			}
			if !tc.scoped && admin.probes != 0 {
				t.Fatalf("%s probed capabilities %d times; want none", tc.name, admin.probes)
			}
		}
	}
}
