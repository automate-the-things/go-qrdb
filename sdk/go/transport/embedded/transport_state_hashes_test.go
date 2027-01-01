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
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// stateHashAdmin is an admin double implementing service.ReplicaStateHasher,
// recording the shard IDs it was asked for.
type stateHashAdmin struct {
	mockAdminService
	gotShards []uint64
	resp      *service.StateHashesResponse
	err       error
}

var _ service.ReplicaStateHasher = (*stateHashAdmin)(nil)

func (a *stateHashAdmin) StateHashes(_ context.Context, shardIDs []uint64) (*service.StateHashesResponse, error) {
	a.gotShards = shardIDs
	return a.resp, a.err
}

func TestEmbedded_StateHashes_SelectsAndConverts(t *testing.T) {
	admin := &stateHashAdmin{resp: &service.StateHashesResponse{
		NodeID: "node-a",
		Replicas: []service.ReplicaStateHash{
			{TenantID: "acme", ShardID: 3, ReplicaID: 2, AppliedIndex: 9, Records: 4, Hash: "ab"},
			{ShardID: 5, ReplicaID: 2, Error: "not started"},
		},
	}}
	tr, err := New(newMockKVService(), admin)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	got, err := tr.StateHashes(context.Background(), []uint64{3, 5})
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
}

func TestFromServiceStateHashes_NilIsEmpty(t *testing.T) {
	got := fromServiceStateHashes(nil)
	if got == nil || got.NodeID != "" || got.Replicas == nil || len(got.Replicas) != 0 {
		t.Fatalf("fromServiceStateHashes(nil) = %+v, want an empty non-nil response", got)
	}
}

// An in-process caller scoped to a tenant is refused by the real admin
// service, exactly as a remote tenant caller is refused by the RBAC entry
// check, and the refusal keeps its type through the transport.
func TestEmbedded_StateHashes_RefusesATenantContext(t *testing.T) {
	tr, err := New(newMockKVService(), service.NewAdminService(nil))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var denied *tenant.CrossTenantDeniedError
	if _, err := tr.StateHashes(tenant.WithTenantID(context.Background(), "acme"), nil); !errors.As(err, &denied) {
		t.Fatalf("StateHashes as acme = %v; want *tenant.CrossTenantDeniedError", err)
	}
}

func TestEmbedded_StateHashes_Failures(t *testing.T) {
	ctx := context.Background()
	plain, err := New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var unsupported *transport.CapabilityUnsupportedError
	if _, err := plain.StateHashes(ctx, nil); !errors.As(err, &unsupported) {
		t.Fatalf("admin without the capability = %v, want *transport.CapabilityUnsupportedError", err)
	}

	tr, err := New(newMockKVService(), &stateHashAdmin{err: &service.StateDigestUnsupportedError{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := tr.StateHashes(ctx, nil); err == nil {
		t.Fatal("a failing StateHashes succeeded")
	}
	_ = tr.Close()
	var closed *transport.ClosedError
	if _, err := tr.StateHashes(ctx, nil); !errors.As(err, &closed) {
		t.Fatalf("StateHashes on a closed transport = %v, want *transport.ClosedError", err)
	}
}
