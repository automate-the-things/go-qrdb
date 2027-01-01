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

package grpc

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// stateHashAdmin is an admin double implementing service.ReplicaStateHasher,
// recording the shard IDs it was asked for.
type stateHashAdmin struct {
	*mockAdminService
	gotShards []uint64
	resp      *service.StateHashesResponse
	err       error
}

var _ service.ReplicaStateHasher = (*stateHashAdmin)(nil)

func (a *stateHashAdmin) StateHashes(_ context.Context, shardIDs []uint64) (*service.StateHashesResponse, error) {
	a.gotShards = shardIDs
	return a.resp, a.err
}

func TestStateHashes_SelectsAndConverts(t *testing.T) {
	admin := &stateHashAdmin{mockAdminService: newMockAdminService(), resp: &service.StateHashesResponse{
		NodeID: "node-a",
		Replicas: []service.ReplicaStateHash{
			{TenantID: "acme", ShardID: 3, ReplicaID: 2, AppliedIndex: 9, Records: 4, Hash: "ab"},
			{ShardID: 5, ReplicaID: 2, Error: "not started"},
		},
	}}
	tr, cleanup := connectTransport(t, newMockKVService(), admin)
	defer cleanup()
	ctx := context.Background()

	got, err := tr.StateHashes(ctx, []uint64{3, 5})
	if err != nil {
		t.Fatalf("StateHashes: %v", err)
	}
	if !slices.Equal(admin.gotShards, []uint64{3, 5}) {
		t.Fatalf("service asked for %v, want [3 5]", admin.gotShards)
	}
	want := []transport.ReplicaStateHash{
		{TenantID: "acme", ShardID: 3, ReplicaID: 2, AppliedIndex: 9, Records: 4, Hash: "ab"},
		{ShardID: 5, ReplicaID: 2, Error: "not started"},
	}
	if got.NodeID != "node-a" || !slices.Equal(got.Replicas, want) {
		t.Fatalf("StateHashes = %+v, want node-a %+v", got, want)
	}

	if _, err := tr.StateHashes(ctx, nil); err != nil || len(admin.gotShards) != 0 {
		t.Fatalf("StateHashes(nil) = %v (asked %v); want every shard", err, admin.gotShards)
	}
}

func TestStateHashes_Failures(t *testing.T) {
	ctx := context.Background()
	plain, cleanup := connectTransport(t, newMockKVService(), newMockAdminService())
	defer cleanup()
	var unsupported *transport.CapabilityUnsupportedError
	if _, err := plain.StateHashes(ctx, nil); !errors.As(err, &unsupported) {
		t.Fatalf("admin without the capability = %v, want *transport.CapabilityUnsupportedError", err)
	}

	denied, cleanup2 := connectTransport(t, newMockKVService(), &stateHashAdmin{mockAdminService: newMockAdminService(), err: &tenant.CrossTenantDeniedError{}})
	defer cleanup2()
	if _, err := denied.StateHashes(ctx, nil); err == nil {
		t.Fatal("a refused StateHashes succeeded")
	}

	_ = denied.Close()
	var closed *transport.ClosedError
	if _, err := denied.StateHashes(ctx, nil); !errors.As(err, &closed) {
		t.Fatalf("StateHashes on a closed transport = %v, want *transport.ClosedError", err)
	}
}
