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

package mcp

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
	mcpserver "github.com/mark3labs/mcp-go/server"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTransport_Backup_ScopeNeedsCapability: a scoped backup create or
// restore against a server that does not report backupScope (an older
// server's backup tools drop the tenants and databases arguments) is
// refused with *CapabilityUnsupportedError and never sent; against one that
// does, it is sent. A whole-node request is sent without a probe either way.
func TestTransport_Backup_ScopeNeedsCapability(t *testing.T) {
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
		var probes, sent atomic.Int32
		srv := mcpserver.NewMCPServer("backup-scope", "0")
		srv.AddTool(mcp.NewTool("qrdb_capabilities"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			probes.Add(1)
			return mcp.NewToolResultText(`{"backup":true,"backupScope":` + strconv.FormatBool(scope) + `}`), nil
		})
		srv.AddTool(mcp.NewTool("qrdb_backup_create"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			sent.Add(1)
			return mcp.NewToolResultText(`{"ID":"b1"}`), nil
		})
		srv.AddTool(mcp.NewTool("qrdb_backup_restore"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			sent.Add(1)
			return mcp.NewToolResultText(`{"BackupID":"b1"}`), nil
		})
		tr, err := NewInProcess(srv)
		if err != nil {
			t.Fatalf("NewInProcess: %v", err)
		}
		if err := tr.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		t.Cleanup(func() { _ = tr.Close() })
		for _, tc := range calls {
			probes.Store(0)
			sent.Store(0)
			err := tc.call(context.Background(), tr)
			var unsupported *transport.CapabilityUnsupportedError
			if tc.scoped && !scope {
				if !errors.As(err, &unsupported) || sent.Load() != 0 {
					t.Fatalf("%s without backupScope = %v, %d requests sent; want CapabilityUnsupportedError, none sent", tc.name, err, sent.Load())
				}
				continue
			}
			if err != nil || sent.Load() != 1 {
				t.Fatalf("%s (backupScope=%v) = %v, %d requests sent; want sent once", tc.name, scope, err, sent.Load())
			}
			if !tc.scoped && probes.Load() != 0 {
				t.Fatalf("%s probed capabilities %d times; want none", tc.name, probes.Load())
			}
		}
	}
}
