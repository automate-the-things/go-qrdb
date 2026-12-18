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

package grpc

import (
	"context"
	"errors"
	"testing"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// backupScopeClient is a server double that reports backup_scope or not
// (an older server drops a backup's tenants and databases selection) and
// counts the backup requests that reach it.
type backupScopeClient struct {
	pb.QRDBServiceClient
	scope    bool
	probeErr error
	probes   int
	sent     int
}

func (c *backupScopeClient) Capabilities(context.Context, *pb.CapabilitiesRequest, ...googlegrpc.CallOption) (*pb.CapabilitiesResponse, error) {
	c.probes++
	if c.probeErr != nil {
		return nil, c.probeErr
	}
	return &pb.CapabilitiesResponse{Backup: true, BackupScope: c.scope}, nil
}

func (c *backupScopeClient) BackupCreate(context.Context, *pb.BackupCreateRequest, ...googlegrpc.CallOption) (*pb.BackupInfo, error) {
	c.sent++
	return &pb.BackupInfo{Id: "b1"}, nil
}

func (c *backupScopeClient) BackupRestore(context.Context, *pb.BackupRestoreRequest, ...googlegrpc.CallOption) (*pb.BackupRestoreResponse, error) {
	c.sent++
	return &pb.BackupRestoreResponse{BackupId: "b1"}, nil
}

// backupScopeCalls are the four scoped backup verbs and an unscoped one.
var backupScopeCalls = []struct {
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

// TestGRPCBackup_ScopeNeedsCapability: a scoped backup create or restore against a server that does
// not report backup_scope is refused with *CapabilityUnsupportedError and
// never sent; against one that does, it is sent. A whole-node request is
// sent without a probe either way.
func TestGRPCBackup_ScopeNeedsCapability(t *testing.T) {
	for _, scope := range []bool{false, true} {
		for _, tc := range backupScopeCalls {
			client := &backupScopeClient{scope: scope}
			tr := &Transport{config: &transport.Config{}, client: client}
			err := tc.call(context.Background(), tr)
			var unsupported *transport.CapabilityUnsupportedError
			if tc.scoped && !scope {
				if !errors.As(err, &unsupported) || client.sent != 0 {
					t.Fatalf("%s without backup_scope = %v, %d requests sent; want CapabilityUnsupportedError, none sent", tc.name, err, client.sent)
				}
				continue
			}
			if err != nil || client.sent != 1 {
				t.Fatalf("%s (backup_scope=%v) = %v, %d requests sent; want sent once", tc.name, scope, err, client.sent)
			}
			if !tc.scoped && client.probes != 0 {
				t.Fatalf("%s probed capabilities %d times; want none", tc.name, client.probes)
			}
		}
	}
}

// TestGRPCBackup_ScopeNeedsCapability_ProbeRefused: a capabilities probe the server refuses (no
// admin:capabilities grant, or admin routes off) fails closed: the scoped
// request is refused, never sent as a whole-node one.
func TestGRPCBackup_ScopeNeedsCapability_ProbeRefused(t *testing.T) {
	for _, tc := range backupScopeCalls[:4] {
		client := &backupScopeClient{probeErr: status.Error(codes.PermissionDenied, "admin:capabilities")}
		tr := &Transport{config: &transport.Config{}, client: client}
		err := tc.call(context.Background(), tr)
		var unsupported *transport.CapabilityUnsupportedError
		if !errors.As(err, &unsupported) || client.sent != 0 {
			t.Fatalf("%s with a refused probe = %v, %d requests sent; want CapabilityUnsupportedError, none sent", tc.name, err, client.sent)
		}
	}
}
