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
