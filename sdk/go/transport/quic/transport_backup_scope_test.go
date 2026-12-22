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

package quic

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestE2E_Backup_ScopeNeedsCapability: a scoped backup create or restore
// against a server that does not report backup_scope (an older server
// drops the tenants and databases selection) is refused with
// *CapabilityUnsupportedError and never sent; against one that does, it is
// sent. A whole-node request is sent without a probe either way.
func TestE2E_Backup_ScopeNeedsCapability(t *testing.T) {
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
		srv, tr := startE2EServer(t)
		var probes, sent atomic.Int32
		srv.SetResponder("admin.Capabilities", func([]byte) (uint16, []byte) {
			probes.Add(1)
			b, _ := proto.Marshal(&pb.CapabilitiesResponse{Backup: true, BackupScope: scope})
			return wire.StatusOK, b
		})
		srv.SetResponder("backup.Create", func([]byte) (uint16, []byte) {
			sent.Add(1)
			b, _ := proto.Marshal(&pb.BackupInfo{Id: "b1"})
			return wire.StatusOK, b
		})
		srv.SetResponder("backup.Restore", func([]byte) (uint16, []byte) {
			sent.Add(1)
			b, _ := proto.Marshal(&pb.BackupRestoreResponse{BackupId: "b1"})
			return wire.StatusOK, b
		})
		for _, tc := range calls {
			probes.Store(0)
			sent.Store(0)
			err := tc.call(context.Background(), tr)
			var unsupported *transport.CapabilityUnsupportedError
			if tc.scoped && !scope {
				if !errors.As(err, &unsupported) || sent.Load() != 0 {
					t.Fatalf("%s without backup_scope = %v, %d requests sent; want CapabilityUnsupportedError, none sent", tc.name, err, sent.Load())
				}
				continue
			}
			if err != nil || sent.Load() != 1 {
				t.Fatalf("%s (backup_scope=%v) = %v, %d requests sent; want sent once", tc.name, scope, err, sent.Load())
			}
			if !tc.scoped && probes.Load() != 0 {
				t.Fatalf("%s probed capabilities %d times; want none", tc.name, probes.Load())
			}
		}
	}
}
